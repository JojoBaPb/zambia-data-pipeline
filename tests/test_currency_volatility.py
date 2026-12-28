"""
The currency volatility job. The DuckDB reference is checked against numbers worked out by
hand; the Spark job is then checked against the reference. The Spark tests need Java and
PySpark, so they're skipped where those aren't installed (CI installs both).
"""

import csv
import math
import shutil
from datetime import date

import httpx
import pytest

from pipeline.fetching import PoliteClient
from spark_jobs import currency_volatility as job

# Currency AAA moves +10%, -10% and 0% in 2026; BBB doesn't move at all.
# AAA's 31 Dec 2025 rate is the "previous" for its first 2026 move.
SMALL = [
    ("2025-12-31", "AAA", "100"),
    ("2026-01-02", "AAA", "110"),
    ("2026-01-05", "AAA", "99"),
    ("2026-01-06", "AAA", "99"),
    ("2026-01-02", "BBB", "10"),
    ("2026-01-05", "BBB", "10"),
    ("2026-01-06", "BBB", "10"),
]


@pytest.fixture
def small_csv(tmp_path):
    path = tmp_path / "rates.csv"
    with path.open("w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["rate_date", "currency", "units_per_usd"])
        writer.writerows(SMALL)
    return path


# -------------------------------
# The DuckDB reference, checked by hand
# -------------------------------
def test_reference_numbers_worked_out_by_hand(small_csv):
    rows = {(r[0], r[1]): r for r in job.reference_with_duckdb(small_csv)}

    _, _, days, volatility, biggest, change, rank = rows[("AAA", 2026)]
    # Moves: +10, -10, 0. Sample std dev = sqrt((100 + 100 + 0) / 2) = 10; x sqrt(252) = 158.75
    assert days == 3
    assert volatility == round(10 * math.sqrt(252), 2) == 158.75
    assert biggest == 10.0
    assert change == -1.0  # 99 at the end against 100 at the start of the year
    assert rank == 1

    assert rows[("BBB", 2026)][3:] == (0.0, 0.0, 0.0, 2)  # Never moved: least jumpy


def test_the_first_day_of_a_currency_has_no_move(small_csv):
    rows = job.reference_with_duckdb(small_csv)

    assert ("AAA", 2025) not in {(r[0], r[1]) for r in rows}  # 31 Dec 2025 only starts the series


# -------------------------------
# Download
# -------------------------------
def test_download_saves_one_csv_with_only_the_days_asked_for(monkeypatch, tmp_path):
    answers = [
        {"date": "2025-12-31", "base": "USD", "quote": "ZMW", "rate": 23.1},  # Stepped back
        {"date": "2026-01-02", "base": "USD", "quote": "ZMW", "rate": 22.95},
        {"date": "2026-01-02", "base": "USD", "quote": "ZAR", "rate": 18.2},
    ]

    def frankfurter(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        return httpx.Response(200, json=answers)

    with PoliteClient(transport=httpx.MockTransport(frankfurter), sleep=lambda s: None) as c:
        saved = job.download(c, start=date(2026, 1, 1), end=date(2026, 1, 5))

    assert saved == 2
    with job.input_csv().open() as file:
        assert list(csv.reader(file)) == [
            ["rate_date", "currency", "units_per_usd"],
            ["2026-01-02", "ZAR", "18.2"],
            ["2026-01-02", "ZMW", "22.95"],
        ]


# -------------------------------
# Spark (only where Java and PySpark are installed)
# -------------------------------
needs_spark = pytest.mark.skipif(
    shutil.which("java") is None, reason="Spark needs Java (CI installs it)"
)


@pytest.fixture(scope="module")
def spark():
    pytest.importorskip("pyspark", reason="pip install -r requirements-spark.txt")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[2]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "2")  # Tiny data: don't make 200 pieces
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@needs_spark
def test_spark_gives_the_same_answer_as_duckdb(spark, small_csv):
    spark_rows = sorted(
        tuple(row) for row in job.compute(spark, small_csv).select(
            "currency", "year", "days", "volatility_pct", "biggest_daily_move_pct",
            "change_in_year_pct", "rank_in_year",
        ).collect()
    )  # fmt: skip
    duckdb_rows = sorted(job.reference_with_duckdb(small_csv))

    assert spark_rows == duckdb_rows


@needs_spark
def test_spark_run_writes_one_parquet_folder_per_year(spark, small_csv, monkeypatch):
    monkeypatch.setattr(job, "input_csv", lambda: small_csv)

    assert job.run(spark) == 2
    assert sorted(p.name for p in job.output_dir().iterdir() if p.is_dir()) == ["year=2026"]

    assert job.run(spark) == 2  # Overwrite mode: running it again is safe
