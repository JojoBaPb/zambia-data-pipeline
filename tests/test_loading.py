import pytest

from pipeline.loading import upsert
from pipeline.runs import RunStats


@pytest.fixture
def table(con):
    con.execute(
        "CREATE TABLE raw.things (id INTEGER PRIMARY KEY, name VARCHAR, size INTEGER, note VARCHAR)"
    )
    return "raw.things"


def rows_in(con):
    return con.execute("SELECT id, name, size, note FROM raw.things ORDER BY id").fetchall()


def load(con, rows):
    run = RunStats()
    upsert(con, "raw.things", rows, key=("id",), compare=("name", "size"), run=run)
    return run.inserted, run.updated, run.unchanged


def test_new_rows_are_inserted(con, table):
    assert load(con, [{"id": 1, "name": "a", "size": 1, "note": "x"}]) == (1, 0, 0)
    assert rows_in(con) == [(1, "a", 1, "x")]


def test_the_same_rows_twice_change_nothing(con, table):
    rows = [
        {"id": 1, "name": "a", "size": 1, "note": "x"},
        {"id": 2, "name": "b", "size": 2, "note": "y"},
    ]
    load(con, rows)

    assert load(con, rows) == (0, 0, 2)
    assert len(rows_in(con)) == 2


def test_a_changed_value_is_updated(con, table):
    load(con, [{"id": 1, "name": "a", "size": 1, "note": "x"}])

    assert load(con, [{"id": 1, "name": "a", "size": 5, "note": "x"}]) == (0, 1, 0)
    assert rows_in(con) == [(1, "a", 5, "x")]


def test_only_compare_columns_count_as_a_change(con, table):
    load(con, [{"id": 1, "name": "a", "size": 1, "note": "first"}])

    # `note` isn't a compare column (like loaded_at or run_id): not a real change
    assert load(con, [{"id": 1, "name": "a", "size": 1, "note": "second"}]) == (0, 0, 1)
    assert rows_in(con) == [(1, "a", 1, "first")]


def test_null_to_value_is_a_change(con, table):
    load(con, [{"id": 1, "name": "a", "size": None, "note": "x"}])

    assert load(con, [{"id": 1, "name": "a", "size": 3, "note": "x"}]) == (0, 1, 0)


def test_duplicate_keys_in_one_batch_are_refused(con, table):
    rows = [
        {"id": 1, "name": "a", "size": 1, "note": "x"},
        {"id": 1, "name": "b", "size": 2, "note": "y"},
    ]

    with pytest.raises(ValueError, match="duplicate"):
        load(con, rows)
    assert rows_in(con) == []


def test_an_empty_batch_does_nothing(con, table):
    assert load(con, []) == (0, 0, 0)
