import json
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from pipeline import clock
from pipeline.fetching import FetchError, PoliteClient
from pipeline.sources import exchange_rates

FIXTURES = Path(__file__).parent / "fixtures"


def load_fixture(name: str) -> list:
    return json.loads((FIXTURES / name).read_text())


class FakeFrankfurter:
    """Answers like api.frankfurter.dev, from real responses saved in tests/fixtures."""

    def __init__(self, answers: dict[str, list] | None = None):
        # Currency -> the list of rates to return for it (default: real November 2026 data)
        self.answers = answers or {
            "USD": load_fixture("frankfurter_usd_2026_11.json"),
            "ZAR": load_fixture("frankfurter_zar_2026_11.json"),
        }
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        self.requests.append(request)
        currency = request.url.params["base"]
        start, end = request.url.params["from"], request.url.params["to"]
        rates = [r for r in self.answers.get(currency, []) if start <= r["date"] <= end]
        return httpx.Response(200, json=rates)


@pytest.fixture
def frankfurter():
    return FakeFrankfurter()


@pytest.fixture
def client(frankfurter):
    with PoliteClient(transport=httpx.MockTransport(frankfurter), sleep=lambda s: None) as c:
        yield c


@pytest.fixture(autouse=True)
def frozen_today(monkeypatch):
    monkeypatch.setattr(clock, "utcnow", lambda: datetime(2026, 11, 13, 9, 0, tzinfo=UTC))


def all_rates(con):
    return con.execute(
        "SELECT rate_date, currency, rate FROM raw.exchange_rates ORDER BY currency, rate_date"
    ).fetchall()


# -------------------------------
# Fetching
# -------------------------------
def test_rates_arrive_as_exact_decimals(client):
    rows = exchange_rates.fetch_rates(client, "USD", date(2026, 11, 2), date(2026, 11, 2))

    assert rows == [
        {
            "rate_date": date(2026, 11, 2),
            "currency": "USD",
            "quote": "ZMW",
            "rate": Decimal("20.246897619"),
        }
    ]


def test_the_request_asks_bank_of_zambia_for_kwacha(client, frankfurter):
    exchange_rates.fetch_rates(client, "GBP", date(2026, 11, 2), date(2026, 11, 6))

    params = frankfurter.requests[0].url.params
    assert (params["base"], params["quotes"], params["providers"]) == ("GBP", "ZMW,ZMK", "BOZ")
    assert (params["from"], params["to"]) == ("2026-11-02", "2026-11-06")


def test_an_error_object_instead_of_rates_fails_loudly():
    def answer(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, json={"status": 422, "message": "invalid currency: XYZ"})

    with PoliteClient(transport=httpx.MockTransport(answer), sleep=lambda s: None) as client:
        with pytest.raises(FetchError, match="instead of a list"):
            exchange_rates.fetch_rates(client, "XYZ", date(2026, 11, 2), date(2026, 11, 6))


def test_a_zero_rate_is_refused():
    bad = [{"date": "2026-11-02", "base": "USD", "quote": "ZMW", "rate": 0}]
    fake = FakeFrankfurter({"USD": bad})
    with PoliteClient(transport=httpx.MockTransport(fake), sleep=lambda s: None) as client:
        with pytest.raises(FetchError, match="impossible rate"):
            exchange_rates.fetch_rates(client, "USD", date(2026, 11, 2), date(2026, 11, 2))


def test_year_chunks():
    assert exchange_rates.year_chunks(date(2024, 11, 1), date(2026, 2, 3)) == [
        (date(2024, 11, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 12, 31)),
        (date(2026, 1, 1), date(2026, 2, 3)),
    ]
    assert exchange_rates.year_chunks(date(2026, 5, 5), date(2026, 5, 5)) == [
        (date(2026, 5, 5), date(2026, 5, 5))
    ]


# -------------------------------
# Loading
# -------------------------------
def test_first_load_inserts_every_rate(con, client):
    counts = exchange_rates.ingest(con, client, start=date(2026, 11, 2))

    assert counts == {"inserted": 18, "updated": 0, "unchanged": 0}  # 9 days x USD and ZAR
    assert all_rates(con)[0] == (date(2026, 11, 2), "USD", Decimal("20.2468976190"))


def test_running_twice_changes_nothing(con, client):
    exchange_rates.ingest(con, client, start=date(2026, 11, 2))
    before = all_rates(con)

    counts = exchange_rates.ingest(con, client, start=date(2026, 11, 2))

    assert counts == {"inserted": 0, "updated": 0, "unchanged": 18}
    assert all_rates(con) == before


def test_a_corrected_rate_is_updated_not_duplicated(con, client, frankfurter):
    exchange_rates.ingest(con, client, start=date(2026, 11, 2))
    frankfurter.answers["USD"][0] = {
        **frankfurter.answers["USD"][0],
        "rate": 20.25,
    }  # BoZ corrected it

    counts = exchange_rates.ingest(con, client, start=date(2026, 11, 2))

    assert counts == {"inserted": 0, "updated": 1, "unchanged": 17}
    assert con.execute("SELECT count(*) FROM raw.exchange_rates").fetchone()[0] == 18
    assert all_rates(con)[0][2] == Decimal("20.25")


def test_incremental_run_starts_a_few_days_before_the_newest_rate(con, client, frankfurter):
    exchange_rates.ingest(con, client, start=date(2026, 11, 2))
    frankfurter.requests.clear()

    exchange_rates.ingest(con, client)  # No start date: work it out from the table

    # Newest rate is 12 Nov; 7 days of overlap -> 5 Nov
    assert {r.url.params["from"] for r in frankfurter.requests} == {"2026-11-05"}
    assert {r.url.params["to"] for r in frankfurter.requests} == {"2026-11-13"}


def test_an_empty_warehouse_starts_from_the_configured_date(con, client, frankfurter):
    exchange_rates.ingest(con, client)

    first = frankfurter.requests[0].url.params
    assert first["from"] == exchange_rates.settings.rates_start_date.isoformat()


def test_the_run_log_records_the_counts(con, client):
    exchange_rates.ingest(con, client, start=date(2026, 11, 2))

    assert con.execute("SELECT source, status, rows_inserted FROM meta.ingest_runs").fetchall() == [
        ("exchange_rates", "succeeded", 18)
    ]


def test_a_failure_halfway_keeps_what_was_loaded_and_logs_the_failure(con):
    fake = FakeFrankfurter()
    fake.answers["EUR"] = None  # Breaks the fake for EUR (the 2nd currency)

    def answer(request):
        if request.url.path != "/robots.txt" and request.url.params["base"] == "EUR":
            return httpx.Response(500)
        return fake(request)

    with PoliteClient(
        transport=httpx.MockTransport(answer), sleep=lambda s: None, max_attempts=2
    ) as c:
        with pytest.raises(FetchError):
            exchange_rates.ingest(con, c, start=date(2026, 11, 2))

    # USD was loaded before EUR failed; re-running later fills in the rest safely
    assert con.execute("SELECT DISTINCT currency FROM raw.exchange_rates").fetchall() == [("USD",)]
    assert con.execute("SELECT status FROM meta.ingest_runs").fetchone()[0] == "failed"


# -------------------------------
# The 2013 rebasing (docs/incidents/0001-kwacha-rebasing.md)
# -------------------------------
def test_old_kwacha_rates_are_stored_exactly_as_published(con):
    # Real BoZ data around 1 January 2013: ZMK until 28 Dec 2012, ZMW from 2 Jan 2013
    fake = FakeFrankfurter({"USD": load_fixture("frankfurter_usd_rebasing.json")})
    with PoliteClient(transport=httpx.MockTransport(fake), sleep=lambda s: None) as client:
        exchange_rates.ingest(con, client, start=date(2012, 12, 24), end=date(2013, 1, 8))

    rows = con.execute(
        "SELECT rate_date, quote, rate FROM raw.exchange_rates "
        "WHERE rate_date IN ('2012-12-28', '2013-01-02') ORDER BY rate_date"
    ).fetchall()
    assert rows == [
        (date(2012, 12, 28), "ZMK", Decimal("5146.6111111100")),
        (date(2013, 1, 2), "ZMW", Decimal("5.2162962963")),
    ]


def test_a_backfill_run_twice_leaves_an_identical_table(con, client):
    from pipeline.warehouse import fingerprint

    exchange_rates.ingest(con, client, start=date(2026, 11, 2))
    first = fingerprint(con, "raw.exchange_rates")

    exchange_rates.ingest(con, client, start=date(2026, 11, 2))

    assert fingerprint(con, "raw.exchange_rates") == first
    assert first[0] == 18
