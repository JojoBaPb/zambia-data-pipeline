"""
Bank of Zambia exchange rates, through the free Frankfurter API (no key needed).

Frankfurter collects the daily average rates the Bank of Zambia publishes on
boz.zm/average-exchange-rates and serves them as JSON (provider "BOZ"). We ask for
"how many kwacha for one USD / EUR / GBP / ZAR", because that's how BoZ publishes them.

    GET https://api.frankfurter.dev/v2/rates?base=USD&quotes=ZMW,ZMK&providers=BOZ&from=...
    -> [{"date": "2026-11-12", "base": "USD", "quote": "ZMW", "rate": 20.424802381}, ...]

Two kwachas: on 1 January 2013 Zambia rebased its currency (1,000 old kwacha, ZMK,
became 1 new kwacha, ZMW). BoZ's rates before 2013 are in ZMK, so we ask for both and store
each rate exactly as published. The dbt staging model converts ZMK to ZMW.
(docs/incidents/0001-kwacha-rebasing.md tells how we found out.)
"""

import logging
from datetime import date, timedelta
from decimal import Decimal

import duckdb

from pipeline import clock
from pipeline.config import settings
from pipeline.fetching import FetchError, PoliteClient
from pipeline.loading import upsert
from pipeline.runs import track_run

log = logging.getLogger("pipeline.sources.exchange_rates")

SOURCE = "exchange_rates"
PROVIDER = "BOZ"
CURRENCIES = ("USD", "EUR", "GBP", "ZAR")  # The four currencies BoZ publishes

TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.exchange_rates (
    rate_date   DATE NOT NULL,
    currency    VARCHAR NOT NULL,         -- the foreign currency (USD, EUR, GBP, ZAR)
    quote       VARCHAR NOT NULL,         -- what it's priced in: ZMW, or ZMK before 2013
    rate        DECIMAL(20, 10) NOT NULL, -- kwacha per 1 unit of `currency`, as published
    provider    VARCHAR NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL,
    run_id      VARCHAR NOT NULL,
    PRIMARY KEY (rate_date, currency, quote, provider)
)
"""


# -------------------------------
# Fetching
# -------------------------------
def fetch_rates(client: PoliteClient, currency: str, start: date, end: date) -> list[dict]:
    """Downloads one currency's daily rates between two dates (both included)."""
    response = client.get(
        f"{settings.frankfurter_url}/rates",
        params={
            "base": currency,
            "quotes": "ZMW,ZMK",
            "providers": PROVIDER,
            "from": start.isoformat(),
            "to": end.isoformat(),
        },
    )
    # parse_float=Decimal: the number arrives as text and becomes an exact Decimal,
    # never a float (20.424802381 stays 20.424802381, not 20.42480238099999...)
    try:
        payload = response.json(parse_float=Decimal)
    except ValueError as error:
        raise FetchError(f"Frankfurter sent something that isn't JSON: {error}") from error
    if not isinstance(payload, list):
        raise FetchError(f"Frankfurter answered with {payload!r} instead of a list of rates")

    # Note: when `from` is a holiday or weekend, Frankfurter steps back and also returns the
    # last published day before it (asking from 1 Jan gives 31 Dec too). The upsert makes
    # that harmless: a rate we already have is counted as "unchanged".
    rows = []
    for item in payload:
        rate = Decimal(str(item["rate"]))
        if rate <= 0:
            raise FetchError(f"impossible rate {rate} for {currency} on {item['date']}")
        rows.append(
            {
                "rate_date": date.fromisoformat(item["date"]),
                "currency": item["base"],
                "quote": item["quote"],
                "rate": rate,
            }
        )
    return rows


def year_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Splits a long date range into one request per calendar year (small, retryable pieces)."""
    chunks = []
    while start <= end:
        chunk_end = min(date(start.year, 12, 31), end)
        chunks.append((start, chunk_end))
        start = chunk_end + timedelta(days=1)
    return chunks


# -------------------------------
# Loading
# -------------------------------
def next_start(con: duckdb.DuckDBPyConnection) -> date:
    """
    Works out where an incremental run should begin: a few days before the newest rate we
    have (late or corrected publications get picked up), or the configured start date.
    """
    newest = con.execute(
        "SELECT max(rate_date) FROM raw.exchange_rates WHERE provider = ?", [PROVIDER]
    ).fetchone()[0]
    if newest is None:
        return settings.rates_start_date
    return newest - timedelta(days=settings.rates_overlap_days)


def ingest(
    con: duckdb.DuckDBPyConnection,
    client: PoliteClient,
    start: date | None = None,
    end: date | None = None,
) -> dict:
    """Loads BoZ rates for every currency into raw.exchange_rates. Returns the run's counts."""
    con.execute(TABLE_SQL)
    start = start or next_start(con)
    end = end or clock.utcnow().date()

    with track_run(con, SOURCE, {"from": start, "to": end}) as run:
        for currency in CURRENCIES:
            for chunk_start, chunk_end in year_chunks(start, end):
                rows = fetch_rates(client, currency, chunk_start, chunk_end)
                for row in rows:
                    row.update(provider=PROVIDER, loaded_at=clock.utcnow(), run_id=run.run_id)
                upsert(
                    con,
                    "raw.exchange_rates",
                    rows,
                    key=("rate_date", "currency", "quote", "provider"),
                    compare=("rate",),
                    run=run,
                )
                log.info("%s %s to %s: %d rates", currency, chunk_start, chunk_end, len(rows))

    return {"inserted": run.inserted, "updated": run.updated, "unchanged": run.unchanged}
