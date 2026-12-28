# 0001: DuckDB as the warehouse

## Context
The data is small (about 33,000 rows in raw, about 150 MB of PDFs on disk) and analytical:
averages, windows over time, joins across sources. It has to run on a laptop and in CI with
nothing to install, and the plan allowed PostgreSQL or DuckDB.

## Decision
One DuckDB file (`data/warehouse.duckdb`), with dbt-duckdb for the models.

## Consequences
- No server to run, back up or secure; CI tests run on the real database engine.
- Fast for this kind of question (the whole dbt build takes about 5 seconds).
- **Only one process can write, and while it writes no other process can open the file.**
  This shapes the design: Dagster runs one step and one run at a time
  ([0005](0005-one-writer-at-a-time.md)), and the dashboard opens the file read-only per query.
- If many people needed to write at once, or the data grew past one machine, PostgreSQL (or a
  cloud warehouse) would be the next step. The SQL in the dbt models would mostly carry over.
