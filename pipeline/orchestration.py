"""
Dagster: runs the pipeline on a schedule and shows every run in a web page.

    dagster dev -m pipeline.orchestration      # then open http://localhost:3000

Each step is an "asset": a table in the warehouse that a function keeps up to date.
Dagster knows which asset needs which (the arrows in the UI), so it runs them in the right
order, retries the flaky ones, and records what each run changed.
"""

import dagster as dg

from pipeline import clock, transform, warehouse
from pipeline.config import settings
from pipeline.fetching import PoliteClient
from pipeline.sources import cpi_bulletins, exchange_rates, world_bank, zamstats

# Sources on the internet fail now and then: try again after 1, then 2 minutes
NETWORK_RETRIES = dg.RetryPolicy(max_retries=2, delay=60, backoff=dg.Backoff.EXPONENTIAL)


def make_client(min_interval_seconds: float | None = None) -> PoliteClient:
    """Builds the HTTP client in one place, so tests can swap in a fake website."""
    return PoliteClient(min_interval_seconds=min_interval_seconds)


def counts_metadata(counts: dict) -> dict:
    """Shows the run's counts on the asset page in the Dagster UI."""
    return {name: dg.MetadataValue.int(value) for name, value in counts.items()}


# -------------------------------
# 1. Raw data (Python loaders)
# -------------------------------
# name="exchange_rates": the function can't have that name, the module above already does
@dg.asset(name="exchange_rates", group_name="raw", key_prefix="raw", retry_policy=NETWORK_RETRIES)
def exchange_rates_asset() -> dg.MaterializeResult:
    """Loads the Bank of Zambia daily kwacha rates (Frankfurter API)."""
    with (
        warehouse.connect() as con,
        make_client(settings.frankfurter_min_interval_seconds) as client,
    ):
        warehouse.init_warehouse(con)
        counts = exchange_rates.ingest(con, client)
    return dg.MaterializeResult(metadata=counts_metadata(counts))


@dg.asset(group_name="raw", key_prefix="raw", retry_policy=NETWORK_RETRIES)
def world_bank_indicators() -> dg.MaterializeResult:
    """Loads World Bank indicators for Zambia and its neighbours (Data360 API)."""
    with warehouse.connect() as con, make_client() as client:
        warehouse.init_warehouse(con)
        counts = world_bank.ingest(con, client)
    return dg.MaterializeResult(metadata=counts_metadata(counts))


@dg.asset(group_name="raw", key_prefix="raw", retry_policy=NETWORK_RETRIES)
def documents() -> dg.MaterializeResult:
    """ZamStats monthly bulletin PDFs (crawled)."""
    with warehouse.connect() as con, make_client(settings.zamstats_min_interval_seconds) as client:
        warehouse.init_warehouse(con)
        counts = zamstats.ingest(con, client)
    return dg.MaterializeResult(metadata=counts_metadata(counts))


@dg.asset(group_name="raw", key_prefix="raw", deps=[documents])
def cpi_annual_inflation() -> dg.MaterializeResult:
    """Reads the inflation tables out of the bulletins (no network: no retries needed)."""
    with warehouse.connect() as con:
        warehouse.init_warehouse(con)
        counts = cpi_bulletins.ingest(con)
    return dg.MaterializeResult(metadata=counts_metadata(counts))


# -------------------------------
# 2. Models (dbt)
# -------------------------------
@dg.asset(
    group_name="models",
    deps=[exchange_rates_asset, world_bank_indicators, cpi_annual_inflation],
)
def dbt_models() -> None:
    """Builds and tests every dbt model. A failed data test fails this step."""
    transform.build()


# -------------------------------
# 3. Checks Dagster shows next to the assets
# -------------------------------
@dg.asset_check(asset=exchange_rates_asset, description="The newest rate is at most 5 days old")
def rates_are_fresh() -> dg.AssetCheckResult:
    """Checks the newest rate is at most 5 days old (BoZ publishes every working day)."""
    with warehouse.connect() as con:
        newest = con.execute("SELECT max(rate_date) FROM raw.exchange_rates").fetchone()[0]
    age = (clock.utcnow().date() - newest).days if newest else None
    return dg.AssetCheckResult(
        passed=age is not None and age <= 5,
        metadata={"newest_rate": str(newest), "days_old": age if age is not None else -1},
    )


# -------------------------------
# 4. Jobs and schedules
# -------------------------------
# DuckDB allows ONE writing process. Dagster's default executor runs steps in separate
# processes at the same time, so every job here runs its steps one by one, in one process.
daily_refresh = dg.define_asset_job(
    "daily_refresh",
    selection=dg.AssetSelection.assets(
        exchange_rates_asset, documents, cpi_annual_inflation, dbt_models
    ),
    executor_def=dg.in_process_executor,
)
weekly_world_bank = dg.define_asset_job(
    "weekly_world_bank",
    selection=dg.AssetSelection.assets(world_bank_indicators, dbt_models),
    executor_def=dg.in_process_executor,
)

LUSAKA = "Africa/Lusaka"  # The Bank of Zambia's day, not the server's
# Dagster starts schedules switched OFF unless told otherwise. In Docker nobody is there to
# switch them on, so they start RUNNING (you can still pause them in the UI).
ON = dg.DefaultScheduleStatus.RUNNING

schedules = [
    # Weekdays at 18:30 in Lusaka, after BoZ has published the day's average rate
    dg.ScheduleDefinition(
        job=daily_refresh,
        cron_schedule="30 18 * * 1-5",
        execution_timezone=LUSAKA,
        default_status=ON,
    ),
    # Mondays at 06:00: the World Bank changes slowly
    dg.ScheduleDefinition(
        job=weekly_world_bank,
        cron_schedule="0 6 * * 1",
        execution_timezone=LUSAKA,
        default_status=ON,
    ),
]

defs = dg.Definitions(
    assets=[
        exchange_rates_asset,
        world_bank_indicators,
        documents,
        cpi_annual_inflation,
        dbt_models,
    ],
    asset_checks=[rates_are_fresh],
    jobs=[daily_refresh, weekly_world_bank],
    schedules=schedules,
    # Also for runs started from the UI ("Materialize all"), not just the two jobs above
    executor=dg.in_process_executor,
)
