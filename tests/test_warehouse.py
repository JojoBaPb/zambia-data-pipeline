from pipeline import cli, runs, warehouse
from pipeline.config import settings


def test_init_creates_the_file_and_the_schemas():
    with warehouse.connect() as con:
        warehouse.init_warehouse(con)
        schemas = {
            row[0]
            for row in con.execute("SELECT schema_name FROM information_schema.schemata").fetchall()
        }

    assert settings.warehouse_path.exists()
    assert {"raw", "meta"} <= schemas


def test_init_is_safe_to_run_twice(con):
    con.execute(
        "INSERT INTO meta.ingest_runs (run_id, source, started_at, status) "
        "VALUES ('run_1', 'test', now(), 'succeeded')"
    )

    warehouse.init_warehouse(con)  # Running it again must not wipe anything

    assert con.execute("SELECT count(*) FROM meta.ingest_runs").fetchone()[0] == 1


def test_read_only_connection_cannot_write(con):
    con.close()
    with warehouse.connect(read_only=True) as reader:
        try:
            reader.execute("CREATE TABLE raw.should_fail (x INTEGER)")
        except Exception as error:  # DuckDB raises InvalidInputException
            assert "read-only" in str(error).lower()
        else:
            raise AssertionError("a read-only connection was allowed to write")


def test_cli_init_and_runs(capsys):
    assert cli.main(["init"]) == 0
    assert cli.main(["runs"]) == 0
    assert "No runs yet" in capsys.readouterr().out


def test_cli_runs_shows_the_newest_first(con, capsys):
    with runs.track_run(con, "first_source") as run:
        run.inserted = 3
    with runs.track_run(con, "second_source") as run:
        run.unchanged = 7
    con.close()

    cli.main(["runs"])
    output = capsys.readouterr().out

    assert output.index("second_source") < output.index("first_source")
