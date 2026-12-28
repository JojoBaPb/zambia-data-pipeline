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


def fingerprint(
    con: duckdb.DuckDBPyConnection, table: str, ignore: tuple[str, ...] = ("loaded_at", "run_id")
) -> tuple[int, str]:
    """
    Returns (row count, MD5 of every row in a fixed order) for a table. Two equal fingerprints
    mean two equal tables, so "run it again and compare" proves a re-run changed nothing.
    Bookkeeping columns (when and by which run a row was loaded) are left out.
    """
    schema, name = table.split(".")
    columns = [
        row[0]
        for row in con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            [schema, name],
        ).fetchall()
        if row[0] not in ignore
    ]
    if not columns:
        raise ValueError(f"no table called {table}")
    row_text = " || '|' || ".join(f"coalesce(cast({c} as varchar), '<null>')" for c in columns)
    count, digest = con.execute(
        f"SELECT count(*), md5(coalesce(string_agg({row_text}, chr(10) ORDER BY {row_text}), '')) "
        f"FROM {table}"
    ).fetchone()
    return count, digest


def init_warehouse(con: duckdb.DuckDBPyConnection) -> None:
    """Creates any missing schemas and tables."""
    for statement in SCHEMA:
        con.execute(statement)
