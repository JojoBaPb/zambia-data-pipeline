"""
The run log: every job writes down when it ran, what it changed and how it ended.

    with track_run(con, "exchange_rates", {"from": "2026-01-01"}) as run:
        run.inserted += 10

If the block raises, the run is saved as "failed" with the error, and the error is
raised again so the scheduler knows the job failed.
"""

import json
import logging
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

import duckdb

from pipeline import clock

log = logging.getLogger("pipeline.runs")


@dataclass
class RunStats:
    """Counts for one run. Loaders add to these as they go."""

    run_id: str = field(default_factory=lambda: f"run_{uuid.uuid4().hex[:12]}")
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0


@contextmanager
def track_run(
    con: duckdb.DuckDBPyConnection, source: str, params: dict | None = None
) -> Iterator[RunStats]:
    """Records the start, the counts and the result of one run of `source`."""
    run = RunStats()

    # 1. Write down that we started (so a crashed run still leaves a trace)
    con.execute(
        "INSERT INTO meta.ingest_runs (run_id, source, started_at, status, params) "
        "VALUES (?, ?, ?, 'running', ?)",
        [run.run_id, source, clock.utcnow(), json.dumps(params or {}, default=str)],
    )
    log.info("%s started", source, extra={"run_id": run.run_id, "source": source})

    # 2. Let the loader do its work
    try:
        yield run
    except Exception as error:
        _finish(con, run, "failed", f"{type(error).__name__}: {error}")
        log.error("%s failed: %s", source, error, extra={"run_id": run.run_id, "source": source})
        raise

    # 3. Write down how it ended
    _finish(con, run, "succeeded", None)
    log.info(
        "%s succeeded: %d inserted, %d updated, %d unchanged",
        source,
        run.inserted,
        run.updated,
        run.unchanged,
        extra={"run_id": run.run_id, "source": source},
    )


def _finish(con: duckdb.DuckDBPyConnection, run: RunStats, status: str, error: str | None) -> None:
    con.execute(
        "UPDATE meta.ingest_runs SET finished_at = ?, status = ?, rows_inserted = ?, "
        "rows_updated = ?, rows_unchanged = ?, error = ? WHERE run_id = ?",
        [clock.utcnow(), status, run.inserted, run.updated, run.unchanged, error, run.run_id],
    )


def recent_runs(con: duckdb.DuckDBPyConnection, limit: int = 10) -> list[tuple]:
    """Retrieves the newest runs first, for the `runs` command."""
    return con.execute(
        "SELECT started_at, source, status, rows_inserted, rows_updated, rows_unchanged, error "
        "FROM meta.ingest_runs ORDER BY started_at DESC LIMIT ?",
        [limit],
    ).fetchall()
