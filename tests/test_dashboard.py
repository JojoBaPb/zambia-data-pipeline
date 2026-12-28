"""
Dashboard tests: the queries on a real dbt build, and the whole page run headless with
Streamlit's AppTest (no browser needed).
"""

import os
import subprocess
import sys
import time
from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from streamlit.testing.v1 import AppTest

from dashboard import queries
from pipeline import warehouse
from pipeline.config import settings
from pipeline.fetching import PoliteClient
from pipeline.sources import cpi_bulletins, exchange_rates, world_bank
from tests.bulletin_maker import make_bulletin
from tests.test_cpi_bulletins import add_document
from tests.test_exchange_rates import FakeFrankfurter
from tests.test_world_bank import FakeData360

pytestmark = pytest.mark.dbt  # The marts are built with dbt once for this file

APP = str(Path(__file__).resolve().parent.parent / "dashboard" / "app.py")


@pytest.fixture(scope="module")
def built(tmp_path_factory) -> Path:
    """A warehouse with real saved data and every mart built: made once, read by every test."""
    folder = tmp_path_factory.mktemp("dashboard")
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(settings, "data_dir", folder / "data")
        mp.setattr(settings, "warehouse_path", folder / "data" / "warehouse.duckdb")
        mp.setattr(settings, "rates_start_date", date(2026, 11, 2))
        with warehouse.connect() as con:
            warehouse.init_warehouse(con)
            fake_rates = httpx.MockTransport(FakeFrankfurter())
            with PoliteClient(transport=fake_rates, sleep=lambda s: None) as c:
                exchange_rates.ingest(con, c, start=date(2026, 11, 2), end=date(2026, 11, 13))
            with PoliteClient(
                transport=httpx.MockTransport(FakeData360()), sleep=lambda s: None
            ) as c:
                world_bank.ingest(con, c)
            add_document(con, "https://x/o.pdf", make_bulletin(folder / "o.pdf").read_bytes())
            cpi_bulletins.ingest(con)
        path = settings.warehouse_path
    # dbt runs in its own process, like a scheduled run: if it ran in this process, DuckDB
    # would keep the file open for writing here and the dashboard couldn't open it read-only
    env = {
        **os.environ,
        "DATA_DIR": str(folder / "data"),
        "WAREHOUSE_PATH": str(path),
        "RATES_START_DATE": "2026-11-02",
    }
    subprocess.run([sys.executable, "-m", "pipeline", "transform"], env=env, check=True)
    return path


@pytest.fixture
def use_built(built, monkeypatch):
    """Points the app (which reads settings) at the built warehouse."""
    monkeypatch.setattr(settings, "warehouse_path", built)
    return built


# -------------------------------
# Queries
# -------------------------------
def test_latest_rates_has_one_row_per_currency(built):
    rates = queries.latest_rates(built)

    assert sorted(rates.currency) == ["USD", "ZAR"]  # The currencies in the saved data
    usd = rates[rates.currency == "USD"].iloc[0]
    assert usd.rate_date.date() == date(2026, 11, 12)
    assert Decimal(str(usd.kwacha_per_unit)).quantize(Decimal("0.0001")) == Decimal("20.4248")


def test_inflation_history_has_headline_and_food(built):
    history = queries.inflation_history(built)

    october = history[history.month.dt.date == date(2026, 10, 1)].iloc[0]
    assert (float(october.all_items), float(october.food)) == (6.3, 5.7)
    assert len(history) == 13


def test_groups_come_biggest_share_first(built):
    groups = queries.inflation_by_group(built)

    assert groups.iloc[0]["Group"] == "Food and non-alcoholic beverages"
    assert len(groups) == 12  # Every group except "All items"


def test_neighbours_newest_year_per_country(built):
    neighbours = queries.neighbours("inflation_pct", built)

    assert set(neighbours.country) == {"Zambia", "Malawi"}
    assert neighbours.year.max() == 2025


def test_a_missing_warehouse_means_no_data_yet(tmp_path):
    with pytest.raises(queries.NoDataYet):
        queries.latest_rates(tmp_path / "nothing.duckdb")


def test_a_warehouse_being_written_is_busy_not_broken(tmp_path):
    # Another process holds the file open for writing, like the pipeline during a run
    path = tmp_path / "busy.duckdb"
    holder = subprocess.Popen(
        [
            sys.executable,
            "-c",
            f"import duckdb, time; c = duckdb.connect(r'{path}'); "
            "print('ready', flush=True); time.sleep(10)",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "ready"
        with pytest.raises(queries.WarehouseBusy):
            queries.latest_rates(path)
    finally:
        holder.kill()
        holder.wait()
        time.sleep(0.5)  # Windows lets go of the file a moment after the process ends


# -------------------------------
# The whole page
# -------------------------------
def test_the_page_shows_the_headline_numbers(use_built):
    page = AppTest.from_file(APP, default_timeout=60).run()

    assert not page.exception
    metrics = {m.label: m.value for m in page.metric}
    assert metrics["Kwacha per US dollar (12 Nov 2026)"] == "K20.42"
    assert metrics["Annual inflation (October 2026)"] == "6.3%"
    assert [h.value for h in page.header] == [
        "💱 The kwacha",
        "🛒 Inflation",
        "🔗 Inflation and the kwacha",
        "🌍 Zambia and its neighbours",
    ]


def test_the_page_explains_when_there_is_no_data(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, "warehouse_path", tmp_path / "empty" / "warehouse.duckdb")

    page = AppTest.from_file(APP, default_timeout=60).run()

    assert not page.exception
    assert "No data yet" in page.warning[0].value
