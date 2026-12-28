"""
How jumpy is the kwacha compared with other African currencies? A PySpark job.

    pip install -r requirements-spark.txt      # PySpark (needs Java 17 or newer)
    python -m spark_jobs.currency_volatility download   # ~21 requests -> data/spark/usd_rates.csv
    python -m spark_jobs.currency_volatility run        # Spark -> data/spark/currency_volatility/

For 17 currencies since 2006 it reads about 106,000 daily rates and works out, per currency and
year: how much the currency moved over the year, its biggest one-day move, and its volatility
(how spread out the daily moves are, scaled to a year).

Honest note: 106,000 rows is tiny for Spark, which is built to spread billions of rows over
many machines. DuckDB answers the same question on a laptop in a fraction of a second (see
reference_with_duckdb below, which the tests compare against). This job exists to learn the
Spark way of thinking (DataFrames, lazy plans, windows, partitioned output) on data we know.
"""

import argparse
import csv
import logging
import sys
from datetime import date
from pathlib import Path

import duckdb

from pipeline.config import settings
from pipeline.fetching import PoliteClient
from pipeline.logs import setup_logging
from pipeline.sources.exchange_rates import year_chunks

log = logging.getLogger("spark_jobs.currency_volatility")

# Zambia's neighbours and other big African currencies that Frankfurter carries
CURRENCIES = ["ZMW", "AOA", "BWP", "MWK", "MZN", "NAD", "TZS", "ZAR", "ZWL",
              "EGP", "ETB", "GHS", "KES", "MAD", "NGN", "RWF", "UGX"]  # fmt: skip
TRADING_DAYS = 252  # Days in a "markets year": turns daily volatility into yearly volatility


def input_csv() -> Path:
    return settings.data_dir / "spark" / "usd_rates.csv"


def output_dir() -> Path:
    return settings.data_dir / "spark" / "currency_volatility"


# -------------------------------
# 1. Download (plain Python, through the polite client)
# -------------------------------
def download(client: PoliteClient, start: date = date(2006, 1, 1), end: date | None = None) -> int:
    """Saves 'units of each currency per US dollar' for every day to one CSV file."""
    end = end or date.today()
    rows = []
    for chunk_start, chunk_end in year_chunks(start, end):
        response = client.get(
            f"{settings.frankfurter_url}/rates",
            params={
                "base": "USD",
                "quotes": ",".join(CURRENCIES),
                "from": chunk_start.isoformat(),
                "to": chunk_end.isoformat(),
            },
        )
        # Text, not floats, so the CSV holds exactly what Frankfurter sent
        for item in response.json(parse_float=str):
            if chunk_start.isoformat() <= item["date"] <= chunk_end.isoformat():
                rows.append((item["date"], item["quote"], item["rate"]))
        log.info("%s to %s: %d rates so far", chunk_start, chunk_end, len(rows))

    path = input_csv()
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["rate_date", "currency", "units_per_usd"])
        writer.writerows(sorted(set(rows)))
    return len(rows)


# -------------------------------
# 2. The Spark job
# -------------------------------
def compute(spark, csv_path: Path):
    """
    Builds the plan (nothing runs until something asks for the result: Spark is lazy).
    Statistics like volatility are approximations by nature, so doubles are fine here;
    money amounts elsewhere in this project stay exact decimals.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # 1. Read the CSV with a fixed schema (guessing types would read the file twice)
    rates = spark.read.csv(
        str(csv_path), header=True, schema="rate_date DATE, currency STRING, units_per_usd DOUBLE"
    )

    # 2. Each day's move: compare with the previous published day of the same currency
    by_currency = Window.partitionBy("currency").orderBy("rate_date")
    moves = (
        rates.withColumn("previous", F.lag("units_per_usd").over(by_currency))
        .where(F.col("previous").isNotNull())
        .withColumn("daily_change_pct", (F.col("units_per_usd") / F.col("previous") - 1) * 100)
        .withColumn("year", F.year("rate_date"))
    )

    # 3. One row per currency and year
    yearly = moves.groupBy("currency", "year").agg(
        F.count("*").alias("days"),
        F.round(F.stddev_samp("daily_change_pct") * F.sqrt(F.lit(TRADING_DAYS)), 2).alias(
            "volatility_pct"
        ),
        F.round(F.max(F.abs("daily_change_pct")), 2).alias("biggest_daily_move_pct"),
        F.round(
            (F.max_by("units_per_usd", "rate_date") / F.min_by("previous", "rate_date") - 1) * 100,
            2,
        ).alias("change_in_year_pct"),  # Positive = the currency got weaker against the dollar
    )

    # 4. Rank the currencies within each year: 1 = the most jumpy
    by_year = Window.partitionBy("year").orderBy(F.desc("volatility_pct"))
    return yearly.withColumn("rank_in_year", F.rank().over(by_year))


def run(spark) -> int:
    """Runs the job and writes Parquet files, one folder per year (overwriting: safe to re-run)."""
    result = compute(spark, input_csv())
    result.write.mode("overwrite").partitionBy("year").parquet(str(output_dir()))
    return result.count()


# -------------------------------
# 3. The same answer with DuckDB (the tests compare Spark against this)
# -------------------------------
REFERENCE_SQL = f"""
WITH rates AS (
    SELECT * FROM read_csv(?, header = true,
        columns = {{'rate_date': 'DATE', 'currency': 'VARCHAR', 'units_per_usd': 'DOUBLE'}})
),
moves AS (
    SELECT currency, rate_date, year(rate_date) AS year, units_per_usd,
           lag(units_per_usd) OVER (PARTITION BY currency ORDER BY rate_date) AS previous
    FROM rates
),
yearly AS (
    SELECT currency, year, count(*) AS days,
           round(stddev_samp((units_per_usd / previous - 1) * 100) * sqrt({TRADING_DAYS}), 2)
               AS volatility_pct,
           round(max(abs((units_per_usd / previous - 1) * 100)), 2) AS biggest_daily_move_pct,
           round((arg_max(units_per_usd, rate_date) / arg_min(previous, rate_date) - 1) * 100, 2)
               AS change_in_year_pct
    FROM moves WHERE previous IS NOT NULL
    GROUP BY currency, year
)
SELECT *, rank() OVER (PARTITION BY year ORDER BY volatility_pct DESC) AS rank_in_year
FROM yearly ORDER BY year, rank_in_year, currency
"""


def reference_with_duckdb(csv_path: Path) -> list[tuple]:
    with duckdb.connect() as con:  # In memory: nothing to do with the warehouse
        return con.execute(REFERENCE_SQL, [str(csv_path)]).fetchall()


# -------------------------------
# Command line
# -------------------------------
def main(argv: list[str] | None = None) -> int:
    setup_logging()
    parser = argparse.ArgumentParser(prog="currency_volatility")
    parser.add_argument("step", choices=["download", "run", "duckdb"])
    args = parser.parse_args(argv)

    if args.step == "download":
        with PoliteClient(min_interval_seconds=settings.frankfurter_min_interval_seconds) as client:
            print(f"saved {download(client)} rates to {input_csv()}")
    elif args.step == "duckdb":
        for row in reference_with_duckdb(input_csv())[-len(CURRENCIES) :]:
            print(row)
    else:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("currency_volatility").master("local[*]").getOrCreate()
        try:
            print(f"wrote {run(spark)} rows to {output_dir()}")
        finally:
            spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
