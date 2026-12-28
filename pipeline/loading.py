"""
Loading rows into raw tables safely, however many times a job runs.

upsert() is idempotent: loading the same rows twice gives the same table as loading them
once. It also counts what really changed, so the run log can say "3 new, 1 corrected,
240 already there" instead of just "244 rows".
"""

from collections.abc import Sequence

import duckdb

from pipeline.runs import RunStats


def upsert(
    con: duckdb.DuckDBPyConnection,
    table: str,
    rows: Sequence[dict],
    key: Sequence[str],
    compare: Sequence[str],
    run: RunStats,
) -> None:
    """
    Inserts new rows and updates rows whose `compare` columns changed.

    table:   the target, e.g. "raw.exchange_rates"
    key:     the columns that identify a row (the table's primary key)
    compare: the columns that matter; if they're equal, the row is "unchanged"
    """
    if not rows:
        return
    columns = list(rows[0])

    # 1. Put the incoming rows in a temporary table, so the comparison is plain SQL
    con.execute(f"CREATE OR REPLACE TEMP TABLE incoming AS SELECT * FROM {table} LIMIT 0")
    con.executemany(
        f"INSERT INTO incoming ({', '.join(columns)}) VALUES ({', '.join('?' for _ in columns)})",
        [[row[c] for c in columns] for row in rows],
    )

    # The same key twice in one batch would make the result depend on the order: refuse it
    duplicates = con.execute(
        f"SELECT count(*) - count(DISTINCT ({', '.join(key)})) FROM incoming"
    ).fetchone()[0]
    if duplicates:
        con.execute("DROP TABLE incoming")
        raise ValueError(f"{duplicates} duplicate key(s) in one batch for {table}")

    # 2. Count before writing: new, changed, or the same as what we already have
    join = " AND ".join(f"t.{k} = i.{k}" for k in key)
    differs = " OR ".join(f"t.{c} IS DISTINCT FROM i.{c}" for c in compare)
    new, changed = con.execute(
        f"""
        SELECT count(*) FILTER (WHERE t.{key[0]} IS NULL),
               count(*) FILTER (WHERE t.{key[0]} IS NOT NULL AND ({differs}))
        FROM incoming i LEFT JOIN {table} t ON {join}
        """
    ).fetchone()

    # 3. One statement writes everything; rows that didn't change aren't touched
    updates = ", ".join(f"{c} = excluded.{c}" for c in columns if c not in key)
    con.execute(
        f"""
        INSERT INTO {table} ({", ".join(columns)}) SELECT {", ".join(columns)} FROM incoming
        ON CONFLICT ({", ".join(key)}) DO UPDATE SET {updates}
        WHERE {" OR ".join(f"{table}.{c} IS DISTINCT FROM excluded.{c}" for c in compare)}
        """
    )
    con.execute("DROP TABLE incoming")

    run.inserted += new
    run.updated += changed
    run.unchanged += len(rows) - new - changed
