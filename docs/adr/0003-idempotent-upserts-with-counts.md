# 0003: Every load is an idempotent upsert that counts what changed

## Context
Schedulers retry, people re-run jobs, backfills overlap with daily runs. A load that adds
duplicate rows on a second run makes every number after it wrong.

## Decision
`pipeline/loading.py` `upsert()`: insert new keys, update keys whose values changed, leave the
rest alone, and count each kind. Every source uses it. A batch with the same key twice is
refused. `python -m pipeline fingerprint TABLE` gives a row count and an MD5 of the table to
compare before and after a re-run.

## Consequences
- Re-running any job is always safe; a backfill can be stopped and restarted.
- The run log says "0 new, 0 updated, 6976 unchanged" instead of "6976 rows", which is how
  odd behaviour gets noticed (incident 0001 was spotted from per-year counts).
- Proven on real data: re-running seven years of rates left the fingerprint unchanged.
