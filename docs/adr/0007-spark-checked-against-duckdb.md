# 0007: A Spark job, checked against DuckDB

## Context
Data-engineering roles ask for Spark. This project's data fits on a laptop many times over.

## Decision
One PySpark job (`spark_jobs/currency_volatility.py`, about 106,000 rows) written the Spark way:
lazy DataFrame plans, window functions, Parquet partitioned by year. The same calculation is
written in DuckDB SQL and checked against numbers worked out by hand; the tests check Spark's
answer against DuckDB's. PySpark is a separate requirements file.

## Consequences
- Spark is used where it can be verified, and the README says plainly that it's overkill here.
- PySpark needs Java 17+ and about 450 MB, so its tests skip without Java and run in a separate
  CI job; the main install and Docker image stay small.
