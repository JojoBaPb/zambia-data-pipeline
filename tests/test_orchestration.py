from datetime import UTC, date, datetime

import dagster as dg
import httpx
import pytest

from pipeline import clock, orchestration, warehouse
from pipeline.fetching import FetchError, PoliteClient
from pipeline.orchestration import defs
from tests.test_exchange_rates import FakeFrankfurter


@pytest.fixture
def fake_internet(monkeypatch):
    """Every asset gets a client that talks to the fake Frankfurter instead of the internet."""
    frankfurter = FakeFrankfurter()
    monkeypatch.setattr(
        orchestration,
        "make_client",
        lambda min_interval_seconds=None: PoliteClient(
            transport=httpx.MockTransport(frankfurter), sleep=lambda s: None
        ),
    )
    monkeypatch.setattr(clock, "utcnow", lambda: datetime(2026, 11, 13, 9, 0, tzinfo=UTC))
    monkeypatch.setattr(orchestration.settings, "rates_start_date", date(2026, 11, 2))
    return frankfurter


# -------------------------------
# The definitions themselves
# -------------------------------
def test_definitions_load():
    assets = {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}
    assert assets == {
        "raw/exchange_rates",
        "raw/world_bank_indicators",
        "raw/documents",
        "raw/cpi_annual_inflation",
        "dbt_models",
    }


def test_models_wait_for_every_raw_table():
    graph = defs.resolve_asset_graph()
    parents = {k.to_user_string() for k in graph.get(dg.AssetKey("dbt_models")).parent_keys}
    assert parents == {
        "raw/exchange_rates",
        "raw/world_bank_indicators",
        "raw/cpi_annual_inflation",
    }


def test_jobs_run_one_step_at_a_time():
    # DuckDB allows one writing process: parallel steps in separate processes would fail
    for name in ("daily_refresh", "weekly_world_bank"):
        assert defs.resolve_job_def(name).executor_def is dg.in_process_executor


def test_runs_started_from_the_ui_are_one_step_at_a_time_too():
    # "Materialize all" in the Dagster UI uses the default executor, not the jobs' own
    assert defs.resolve_implicit_global_asset_job_def().executor_def is dg.in_process_executor


def test_schedules_use_lusaka_time():
    schedules = {s.job_name: s for s in defs.schedules}
    assert schedules["daily_refresh"].cron_schedule == "30 18 * * 1-5"
    assert all(s.execution_timezone == "Africa/Lusaka" for s in schedules.values())


def test_schedules_start_switched_on():
    # In Docker the daemon runs them with nobody there to flip a switch in the UI
    assert all(s.default_status == dg.DefaultScheduleStatus.RUNNING for s in defs.schedules)


def test_internet_steps_are_retried():
    rates = defs.resolve_assets_def(dg.AssetKey(["raw", "exchange_rates"]))
    policy = rates.op.retry_policy
    assert policy.max_retries == 2 and policy.backoff == dg.Backoff.EXPONENTIAL


# -------------------------------
# Running assets
# -------------------------------
def test_materialising_rates_loads_them_and_reports_the_counts(fake_internet):
    result = dg.materialize([orchestration.exchange_rates_asset])

    assert result.success
    materialization = result.asset_materializations_for_node("raw__exchange_rates")[0]
    assert materialization.metadata["inserted"].value == 18
    with warehouse.connect() as con:
        assert con.execute("SELECT count(*) FROM raw.exchange_rates").fetchone()[0] == 18


def test_a_failing_source_fails_the_step(monkeypatch):
    def broken_client(min_interval_seconds=None):
        def answer(request):
            return httpx.Response(503) if request.url.path != "/robots.txt" else httpx.Response(404)

        return PoliteClient(
            transport=httpx.MockTransport(answer), sleep=lambda s: None, max_attempts=1
        )

    monkeypatch.setattr(orchestration, "make_client", broken_client)

    # Called directly (not through dg.materialize), because Dagster would really wait
    # 1 and then 2 minutes between its retries. The retry policy has its own test above.
    with pytest.raises(FetchError, match="gave up"):
        orchestration.exchange_rates_asset()


def test_the_freshness_check(fake_internet):
    result = dg.materialize([orchestration.exchange_rates_asset, orchestration.rates_are_fresh])

    check = result.get_asset_check_evaluations()[0]
    assert check.passed  # Newest rate 12 Nov, "today" 13 Nov
    assert check.metadata["days_old"].value == 1


def test_the_freshness_check_fails_when_rates_stop(fake_internet, monkeypatch):
    dg.materialize([orchestration.exchange_rates_asset])
    monkeypatch.setattr(clock, "utcnow", lambda: datetime(2026, 11, 30, 9, 0, tzinfo=UTC))
    fake_internet.answers = {}  # BoZ stopped publishing (the API returns nothing new)

    result = dg.materialize([orchestration.exchange_rates_asset, orchestration.rates_are_fresh])

    check = result.get_asset_check_evaluations()[0]
    assert not check.passed and check.metadata["days_old"].value == 18
