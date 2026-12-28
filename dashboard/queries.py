"""
Every question the dashboard asks the warehouse, as small functions that return DataFrames.

Kept apart from app.py so they can be tested without Streamlit. They only read the marts
(the tested end of the pipeline), never the raw tables.
"""

from pathlib import Path

import duckdb
import pandas as pd

from pipeline.config import settings


class WarehouseBusy(Exception):
    """The pipeline is writing to the warehouse right now (DuckDB allows one writer)."""


class NoDataYet(Exception):
    """The marts don't exist yet: the pipeline hasn't run."""


def read(sql: str, params: list | None = None, path: Path | None = None) -> pd.DataFrame:
    """
    Opens the warehouse read-only, runs one query, closes it again at once.
    Closing quickly matters: while the dashboard holds the file open, the pipeline can't write.
    """
    path = Path(path or settings.warehouse_path)
    if not path.exists():
        raise NoDataYet("no warehouse file yet")
    try:
        con = duckdb.connect(str(path), read_only=True)
    except (duckdb.IOException, duckdb.ConnectionException) as error:
        # IOException: another process is writing. ConnectionException: this process already
        # has the file open for writing (e.g. a test, or dbt running in the same process)
        raise WarehouseBusy(str(error)) from error
    try:
        return con.execute(sql, params or []).df()
    except duckdb.CatalogException as error:
        raise NoDataYet(str(error)) from error
    finally:
        con.close()


# -------------------------------
# The kwacha
# -------------------------------
def latest_rates(path: Path | None = None) -> pd.DataFrame:
    """Retrieves the newest rate for each currency, with the change against a year earlier."""
    return read(
        """
        SELECT d.currency, d.rate_date, d.kwacha_per_unit,
               m.change_vs_last_year_pct
        FROM marts.fct_kwacha_daily AS d
        JOIN marts.fct_kwacha_monthly AS m
          ON m.currency = d.currency AND m.month = date_trunc('month', d.rate_date)
        QUALIFY row_number() OVER (PARTITION BY d.currency ORDER BY d.rate_date DESC) = 1
        ORDER BY d.currency
        """,
        path=path,
    )


def kwacha_history(currency: str, since: str, path: Path | None = None) -> pd.DataFrame:
    """Retrieves the monthly average price of one currency (daily would be 5,000+ dots)."""
    return read(
        """
        SELECT month, average_rate AS kwacha_per_unit
        FROM marts.fct_kwacha_monthly
        WHERE currency = ? AND month >= CAST(? AS DATE)
        ORDER BY month
        """,
        [currency, since],
        path=path,
    )


# -------------------------------
# Inflation
# -------------------------------
def inflation_history(path: Path | None = None) -> pd.DataFrame:
    """Retrieves headline and food inflation by month (ZamStats)."""
    return read(
        """
        SELECT month,
               max(annual_rate_pct) FILTER (WHERE group_code = '00') AS all_items,
               max(annual_rate_pct) FILTER (WHERE group_code = '01') AS food
        FROM marts.fct_inflation_monthly
        GROUP BY month
        ORDER BY month
        """,
        path=path,
    )


def inflation_by_group(path: Path | None = None) -> pd.DataFrame:
    """Retrieves every CPI group in the newest month, biggest share of spending first."""
    return read(
        """
        SELECT group_name AS "Group", weight AS "Weight (of 1000)",
               annual_rate_pct AS "Annual inflation %", month
        FROM marts.fct_inflation_monthly
        WHERE month = (SELECT max(month) FROM marts.fct_inflation_monthly)
          AND group_code <> '00'
        ORDER BY weight DESC
        """,
        path=path,
    )


def inflation_vs_kwacha(path: Path | None = None) -> pd.DataFrame:
    """Retrieves inflation next to the kwacha's change against the dollar, by month."""
    return read(
        """
        SELECT month, inflation_pct AS "Inflation %",
               kwacha_vs_usd_change_pct AS "Kwacha vs USD, change in a year %"
        FROM marts.mart_inflation_vs_kwacha
        ORDER BY month
        """,
        path=path,
    )


# -------------------------------
# Neighbours and freshness
# -------------------------------
def neighbours(indicator: str, path: Path | None = None) -> pd.DataFrame:
    """Retrieves the newest year of one World Bank indicator for Zambia and its neighbours."""
    return read(
        """
        SELECT country_name AS country, year, value
        FROM marts.fct_country_indicators
        WHERE indicator = ?
        QUALIFY row_number() OVER (PARTITION BY iso3 ORDER BY year DESC) = 1
        ORDER BY value DESC
        """,
        [indicator],
        path=path,
    )


def last_runs(path: Path | None = None) -> pd.DataFrame:
    """Retrieves when each source last ran successfully (so readers know how fresh this is)."""
    return read(
        """
        SELECT source, max(finished_at) AS last_success
        FROM meta.ingest_runs
        WHERE status = 'succeeded'
        GROUP BY source
        ORDER BY source
        """,
        path=path,
    )
