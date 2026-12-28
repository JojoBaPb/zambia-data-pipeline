"""
dbt tests: build the models on a small warehouse filled with real saved data, then check
the marts, and check that bad data stops the build.

These tests run dbt for real, so they take a few seconds each.
"""

from datetime import date
from decimal import Decimal

import httpx
import pytest

from pipeline import transform, warehouse
from pipeline.config import settings
from pipeline.fetching import PoliteClient
from pipeline.sources import cpi_bulletins, exchange_rates, world_bank
from tests.bulletin_maker import make_bulletin
from tests.test_cpi_bulletins import add_document
from tests.test_exchange_rates import FakeFrankfurter, load_fixture
from tests.test_world_bank import FakeData360

pytestmark = pytest.mark.dbt  # Every test in this file runs dbt


@pytest.fixture
def filled_warehouse(con, tmp_path, monkeypatch):
    """A warehouse with real November 2026 rates, real World Bank rows and one bulletin."""
    monkeypatch.setattr(settings, "rates_start_date", date(2026, 11, 2))  # Completeness test
    with PoliteClient(transport=httpx.MockTransport(FakeFrankfurter()), sleep=lambda s: None) as c:
        exchange_rates.ingest(con, c, start=date(2026, 11, 2), end=date(2026, 11, 13))
    with PoliteClient(transport=httpx.MockTransport(FakeData360()), sleep=lambda s: None) as c:
        world_bank.ingest(con, c)
    add_document(con, "https://x/october.pdf", make_bulletin(tmp_path / "o.pdf").read_bytes())
    cpi_bulletins.ingest(con)
    con.close()  # dbt opens the warehouse itself


def query(sql: str) -> list[tuple]:
    # Not read_only: dbt keeps the file open in this process, and DuckDB refuses a second
    # connection to the same file with different settings ("different configuration")
    with warehouse.connect() as con:
        return con.execute(sql).fetchall()


def test_build_creates_every_mart(filled_warehouse):
    transform.build()

    tables = {
        row[0]
        for row in query(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'marts'"
        )
    }
    assert tables == {
        "fct_kwacha_daily",
        "fct_kwacha_monthly",
        "fct_inflation_monthly",
        "mart_inflation_vs_kwacha",
        "fct_country_indicators",
    }


def test_daily_change_is_worked_out_per_currency(filled_warehouse):
    transform.build()

    first, second = query(
        "SELECT kwacha_per_unit, change_pct FROM marts.fct_kwacha_daily "
        "WHERE currency = 'USD' ORDER BY rate_date LIMIT 2"
    )
    assert first[1] is None  # Nothing to compare the first day with
    assert second[1] == round(100 * (second[0] / first[0] - 1), 3)  # An exact Decimal


def test_inflation_mart_has_names_and_the_headline_number(filled_warehouse):
    transform.build()

    assert query(
        "SELECT group_name, annual_rate_pct FROM marts.fct_inflation_monthly "
        "WHERE group_code = '00' AND month = DATE '2026-10-01'"
    ) == [("All items", Decimal("6.3"))]


def test_the_newest_bulletin_wins_when_numbers_are_revised(filled_warehouse, tmp_path):
    with warehouse.connect() as con:
        # An older bulletin (September) said something different about October 2025
        con.execute(
            "INSERT INTO raw.cpi_annual_inflation SELECT 'older_bulletin', DATE '2025-10-01', "
            "group_code, weight, month, annual_rate_pct + 1, parser_version, run_id "
            "FROM raw.cpi_annual_inflation WHERE month = DATE '2025-10-01'"
        )
    transform.build()

    assert query(
        "SELECT annual_rate_pct FROM marts.fct_inflation_monthly "
        "WHERE group_code = '00' AND month = DATE '2025-10-01'"
    ) == [(Decimal("11.9"),)]  # What the October 2026 bulletin says


def test_neighbours_get_their_names(filled_warehouse):
    transform.build()

    names = {
        row[0] for row in query("SELECT DISTINCT country_name FROM marts.fct_country_indicators")
    }
    assert names == {"Zambia", "Malawi"}  # The saved World Bank data has these two


def test_an_impossible_rate_fails_the_build(filled_warehouse):
    with warehouse.connect() as con:
        con.execute("UPDATE raw.exchange_rates SET rate = 5000 WHERE rate_date = DATE '2026-11-05'")

    with pytest.raises(transform.TransformError, match="accepted_range"):
        transform.build()


def test_a_failing_test_stops_the_models_after_it(filled_warehouse):
    with warehouse.connect() as con:
        con.execute("UPDATE raw.exchange_rates SET rate = 5000 WHERE rate_date = DATE '2026-11-05'")

    with pytest.raises(transform.TransformError):
        transform.build()

    # The staging test failed, so the marts that read from it were never built
    assert query(
        "SELECT count(*) FROM information_schema.tables WHERE table_name = 'fct_kwacha_daily'"
    ) == [(0,)]


# -------------------------------
# The 2013 rebasing (docs/incidents/0001-kwacha-rebasing.md)
# -------------------------------
@pytest.fixture
def rebasing_warehouse(con, monkeypatch):
    """Real BoZ USD rates from 24 Dec 2012 to 8 Jan 2013: ZMK, then ZMW."""
    monkeypatch.setattr(settings, "rates_start_date", date(2012, 12, 24))
    fake = FakeFrankfurter({"USD": load_fixture("frankfurter_usd_rebasing.json")})
    with PoliteClient(transport=httpx.MockTransport(fake), sleep=lambda s: None) as c:
        exchange_rates.ingest(con, c, start=date(2012, 12, 24), end=date(2013, 1, 8))
    with PoliteClient(transport=httpx.MockTransport(FakeData360()), sleep=lambda s: None) as c:
        world_bank.ingest(con, c)
    cpi_bulletins.ingest(con)  # No bulletins: just creates the (empty) CPI tables dbt reads
    con.close()


def test_old_kwacha_is_converted_to_new_kwacha(rebasing_warehouse):
    transform.build()

    rows = query(
        "SELECT rate_date, published_in, kwacha_per_unit, change_pct FROM marts.fct_kwacha_daily "
        "WHERE rate_date IN ('2012-12-28', '2013-01-02') ORDER BY rate_date"
    )
    assert [r[:3] for r in rows] == [
        (date(2012, 12, 28), "ZMK", Decimal("5.14661111111")),  # 5146.61111111 / 1000
        (date(2013, 1, 2), "ZMW", Decimal("5.2162962963")),
    ]
    assert rows[1][3] == Decimal("1.354")  # Across the rebasing: a normal 1.4% day, not -99.9%


def test_a_silent_gap_in_the_rates_fails_the_build(filled_warehouse, monkeypatch):
    # We promise rates from mid-August, but the source only gave us November: September and
    # October are missing, exactly like 2006-2012 went missing before the ZMK fix
    monkeypatch.setattr(settings, "rates_start_date", date(2026, 8, 15))

    with pytest.raises(transform.TransformError, match="assert_no_month_without_rates"):
        transform.build()


def test_disagreeing_with_the_world_bank_fails_the_build(filled_warehouse):
    with warehouse.connect() as con:
        # A whole year of USD rates 10% higher than the World Bank's yearly figure
        con.execute(
            "INSERT INTO raw.exchange_rates SELECT DATE '2024-01-01' + CAST(i AS INTEGER), "
            "'USD', 'ZMW', "
            "28.80, 'BOZ', now(), 'run_test' FROM range(0, 365) AS t(i)"
        )
        con.execute(
            "INSERT INTO raw.world_bank_indicators VALUES "
            "('WB_WDI_PA_NUS_FCRF', 'ZMB', 2024, 26.166418, 'XDC_USD', 'A', now(), 'run_test') "
            "ON CONFLICT DO NOTHING"
        )
    with pytest.raises(transform.TransformError, match="assert_usd_rate_matches_the_world_bank"):
        transform.build()
