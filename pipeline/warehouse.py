"""
The warehouse: one DuckDB file that holds everything the pipeline collects.

Schemas (like folders inside the database):
- raw:  data exactly as the sources gave it (only Python loaders write here)
- meta: bookkeeping about the pipeline itself, such as the run log
"""

from pathlib import Path

import duckdb

from pipeline.config import settings

# -------------------------------
# Tables
# -------------------------------
# Every statement is safe to run again ("IF NOT EXISTS"), so init_warehouse() can run
# at the start of every job without breaking anything.
SCHEMA = [
    "CREATE SCHEMA IF NOT EXISTS raw",
    "CREATE SCHEMA IF NOT EXISTS meta",
    """
    CREATE TABLE IF NOT EXISTS meta.ingest_runs (
        run_id          VARCHAR PRIMARY KEY,
        source          VARCHAR NOT NULL,
        started_at      TIMESTAMPTZ NOT NULL,
        finished_at     TIMESTAMPTZ,
        status          VARCHAR NOT NULL,  -- running, succeeded or failed
        rows_inserted   INTEGER NOT NULL DEFAULT 0,
        rows_updated    INTEGER NOT NULL DEFAULT 0,
        rows_unchanged  INTEGER NOT NULL DEFAULT 0,
        params          JSON,
        error           VARCHAR
    )
    """,
]


def connect(path: Path | None = None, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    """
    Opens the warehouse file (and creates its folder the first time).
    Only one process may write at a time; readers like the dashboard use read_only=True.
    """
    path = path or settings.warehouse_path
    if not read_only:
        path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(path), read_only=read_only)


def init_warehouse(con: duckdb.DuckDBPyConnection) -> None:
    """Creates any missing schemas and tables."""
    for statement in SCHEMA:
        con.execute(statement)
