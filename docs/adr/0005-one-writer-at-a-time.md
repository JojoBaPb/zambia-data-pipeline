# 0005: One writer at a time (Dagster in-process executor and a run queue)

## Context
Measured on this project: while one process has the DuckDB file open for writing, another
process cannot open it at all, not even read-only. Dagster's default executor runs independent
steps in parallel processes, and both the web server and the daemon can start runs.

## Decision
- Both jobs use `in_process_executor`: steps run one after another in one process.
- `deploy/dagster.yaml` queues runs with `max_concurrent_runs: 1`.
- The dashboard opens the warehouse read-only for each query and closes it at once; if a run is
  writing, it says so instead of failing.

## Consequences
- No "Cannot open file" errors from two writers.
- A run takes the sum of its steps (about 50 seconds for the daily run), not the longest one.
  Fine for daily data.
