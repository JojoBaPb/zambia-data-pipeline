"""
World Bank indicators for Zambia and its eight neighbours, through the Data360 API.

    GET https://data360api.worldbank.org/data360/data
        ?DATABASE_ID=WB_WDI&INDICATOR=WB_WDI_FP_CPI_TOTL_ZG,...&REF_AREA=ZMB,MWI,...&skip=0
    -> {"count": 2854, "value": [{"INDICATOR": ..., "REF_AREA": "ZMB", "TIME_PERIOD": "2024",
                                  "OBS_VALUE": "15.0", ...}, ... up to 1000 rows]}

Answers come in pages: keep asking with skip=1000, 2000... until we have `count` rows.
(The older api.worldbank.org/v2 API answered this project with an HTML "blocked" page,
which is why we use Data360 and check that every answer really is JSON.)
"""

import logging
from datetime import date
from decimal import Decimal, InvalidOperation

import duckdb

from pipeline import clock
from pipeline.config import settings
from pipeline.fetching import FetchError, PoliteClient
from pipeline.loading import upsert
from pipeline.runs import track_run

log = logging.getLogger("pipeline.sources.world_bank")

SOURCE = "world_bank"
DATABASE = "WB_WDI"  # World Development Indicators

# The indicators we collect (code -> what it means)
INDICATORS = {
    "WB_WDI_FP_CPI_TOTL_ZG": "Inflation, consumer prices (annual %)",
    "WB_WDI_NY_GDP_MKTP_KD_ZG": "GDP growth (annual %)",
    "WB_WDI_NY_GDP_PCAP_CD": "GDP per person (current US$)",
    "WB_WDI_PA_NUS_FCRF": "Official exchange rate (local currency per US$, yearly average)",
    "WB_WDI_SP_POP_TOTL": "Population, total",
    "WB_WDI_SL_UEM_TOTL_ZS": "Unemployment (% of labour force, ILO estimate)",
}

TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.world_bank_indicators (
    indicator     VARCHAR NOT NULL,
    ref_area      VARCHAR NOT NULL,         -- ISO3 country code, e.g. ZMB
    year          INTEGER NOT NULL,
    value         DECIMAL(24, 6),
    unit_measure  VARCHAR,                  -- e.g. PC_A (percent a year), XDC_USD
    obs_status    VARCHAR,                  -- A = normal value, E = estimate, ...
    loaded_at     TIMESTAMPTZ NOT NULL,
    run_id        VARCHAR NOT NULL,
    PRIMARY KEY (indicator, ref_area, year)
)
"""


# -------------------------------
# Fetching
# -------------------------------
def fetch_page(client: PoliteClient, skip: int, start: date | None, end: date | None) -> dict:
    """Downloads one page of observations and checks it looks like Data360's JSON."""
    params = {
        "DATABASE_ID": DATABASE,
        "INDICATOR": ",".join(INDICATORS),
        "REF_AREA": ",".join(settings.world_bank_countries),
        "skip": skip,
    }
    if start:
        params["timePeriodFrom"] = start.year
    if end:
        params["timePeriodTo"] = end.year

    response = client.get(f"{settings.world_bank_url}/data", params=params)
    if "json" not in response.headers.get("content-type", ""):
        # A firewall or an error page can answer "200 OK" with HTML
        raise FetchError(f"expected JSON from Data360, got {response.headers.get('content-type')}")
    payload = response.json()
    if not isinstance(payload, dict) or "count" not in payload or "value" not in payload:
        raise FetchError(f"unexpected answer from Data360: {str(payload)[:200]}")
    return payload


def fetch_all(
    client: PoliteClient, start: date | None = None, end: date | None = None
) -> list[dict]:
    """Follows the pages until every observation has arrived."""
    observations: list[dict] = []
    pages = 0
    while True:
        page = fetch_page(client, skip=len(observations), start=start, end=end)
        pages += 1
        observations.extend(page["value"])
        if len(observations) >= page["count"]:
            break
        if not page["value"]:
            # An empty page before we reached `count` would loop forever: stop and say so
            raise FetchError(f"Data360 stopped at {len(observations)} of {page['count']} rows")
    log.info("Data360: %d observations in %d page(s)", len(observations), pages)
    return [to_row(item) for item in observations]


def to_row(item: dict) -> dict:
    """Turns one Data360 observation into a row for raw.world_bank_indicators."""
    raw_value = item.get("OBS_VALUE")
    try:
        value = Decimal(raw_value) if raw_value not in (None, "") else None
    except InvalidOperation as error:
        raise FetchError(f"not a number: {raw_value!r} in {item.get('INDICATOR')}") from error
    return {
        "indicator": item["INDICATOR"],
        "ref_area": item["REF_AREA"],
        "year": int(item["TIME_PERIOD"]),
        "value": value,  # OBS_VALUE arrives as text ("10.884532"), so Decimal keeps it exact
        "unit_measure": item.get("UNIT_MEASURE"),
        "obs_status": item.get("OBS_STATUS"),
    }


# -------------------------------
# Loading
# -------------------------------
def ingest(
    con: duckdb.DuckDBPyConnection,
    client: PoliteClient,
    start: date | None = None,
    end: date | None = None,
) -> dict:
    """
    Loads every indicator for every country. The whole history is small (a few thousand
    rows), so each run asks for all of it: the World Bank revises old years, and the upsert
    counts those revisions as "updated".
    """
    con.execute(TABLE_SQL)
    with track_run(con, SOURCE, {"from": start, "to": end}) as run:
        rows = fetch_all(client, start, end)
        if not rows:
            raise FetchError("Data360 returned no observations (wrong indicator code?)")
        for row in rows:
            row.update(loaded_at=clock.utcnow(), run_id=run.run_id)
        upsert(
            con,
            "raw.world_bank_indicators",
            rows,
            key=("indicator", "ref_area", "year"),
            compare=("value", "unit_measure", "obs_status"),
            run=run,
        )
    return {"inserted": run.inserted, "updated": run.updated, "unchanged": run.unchanged}
