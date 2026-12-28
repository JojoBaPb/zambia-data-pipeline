from datetime import UTC, datetime, timedelta

import pytest

from pipeline import clock, runs


def fetch_run(con, run_id):
    return con.execute(
        "SELECT source, status, rows_inserted, rows_updated, rows_unchanged, error, "
        "started_at, finished_at, params FROM meta.ingest_runs WHERE run_id = ?",
        [run_id],
    ).fetchone()


def test_a_successful_run_saves_its_counts(con):
    with runs.track_run(con, "exchange_rates", {"from": "2026-01-01"}) as run:
        run.inserted += 5
        run.updated += 2
        run.unchanged += 40

    source, status, inserted, updated, unchanged, error, started, finished, params = fetch_run(
        con, run.run_id
    )
    assert (source, status, error) == ("exchange_rates", "succeeded", None)
    assert (inserted, updated, unchanged) == (5, 2, 40)
    assert finished >= started
    assert '"from": "2026-01-01"' in params


def test_a_failed_run_is_saved_and_the_error_still_raised(con):
    with pytest.raises(ValueError, match="source said no"):
        with runs.track_run(con, "world_bank") as run:
            run.inserted += 1
            raise ValueError("source said no")

    _, status, inserted, _, _, error, _, finished, _ = fetch_run(con, run.run_id)
    assert status == "failed"
    assert error == "ValueError: source said no"
    assert inserted == 1  # What happened before the crash is still recorded
    assert finished is not None


def test_a_run_is_visible_while_it_is_still_running(con):
    with runs.track_run(con, "zamstats") as run:
        assert fetch_run(con, run.run_id)[1] == "running"


def test_runs_use_the_pipeline_clock(con, monkeypatch):
    frozen = datetime(2026, 11, 13, 8, 0, tzinfo=UTC)
    monkeypatch.setattr(clock, "utcnow", lambda: frozen)

    with runs.track_run(con, "exchange_rates") as run:
        pass

    started, finished = fetch_run(con, run.run_id)[6:8]
    assert started == frozen and finished - started == timedelta(0)


def test_every_run_gets_its_own_id(con):
    ids = set()
    for _ in range(5):
        with runs.track_run(con, "exchange_rates") as run:
            ids.add(run.run_id)
    assert len(ids) == 5
