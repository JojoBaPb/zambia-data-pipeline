"""
Reads the inflation table out of ZamStats' monthly bulletins (the PDFs the crawler saved).

The table we want looks like this in the PDF:

    Table 1: Annual Inflation by CPI Main Groups: October 2025 - October 2026 (%)
    Main Group                      Weight  Oct-25 Nov-25 ... Oct-26
    All Items                       1 000   11.9   10.9   ...  6.3
    Food and Non-                   534.85  14.1   13.9   ...  5.7
    alcoholic Beverages
    Transport                       58.08   (0.6)  (1.6)  ... 10.8

Things the real files taught us (each one is handled below):
- It's "Table 1" in most months, but "Table 3", "Table 4" or "Table 6" when other sections
  come first, and the title uses ":" in some months and "," in others.
- Group names wrap over several lines and are spelled differently from table to table.
- Negative numbers are written in brackets: (0.6) means -0.6. "1 000" means 1000.

A bulletin we can't read is recorded as a failure with the reason (quarantined), and the
run carries on with the next one. Nothing is guessed.
"""

import logging
import re
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb
import pdfplumber

from pipeline import clock
from pipeline.config import settings
from pipeline.loading import upsert
from pipeline.runs import track_run
from pipeline.sources import zamstats

log = logging.getLogger("pipeline.sources.cpi_bulletins")

SOURCE = "cpi_bulletins"
PARSER_VERSION = "cpi-main-groups-v2"  # Change it when the parser changes: everything is re-read

TABLE_SQL = [
    """
    CREATE TABLE IF NOT EXISTS raw.cpi_annual_inflation (
        bulletin_sha256  VARCHAR NOT NULL,    -- which PDF the number came from
        bulletin_month   DATE NOT NULL,       -- the newest month in that bulletin
        group_code       VARCHAR NOT NULL,    -- COICOP division: 00 = all items, 01-12
        weight           DECIMAL(8, 2) NOT NULL,  -- share of spending, out of 1000
        month            DATE NOT NULL,
        annual_rate_pct  DECIMAL(6, 1) NOT NULL,  -- % change since the same month a year before
        parser_version   VARCHAR NOT NULL,
        run_id           VARCHAR NOT NULL,
        PRIMARY KEY (bulletin_sha256, group_code, month)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.document_parses (
        sha256          VARCHAR NOT NULL,
        parser_version  VARCHAR NOT NULL,
        status          VARCHAR NOT NULL,     -- parsed or failed
        rows_found      INTEGER NOT NULL,
        error           VARCHAR,
        parsed_at       TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (sha256, parser_version)
    )
    """,
]

MONTH_NAMES = [
    "january", "february", "march", "april", "may", "june",
    "july", "august", "september", "october", "november", "december",
]  # fmt: skip

# Title of the table, whatever its number and punctuation that month
# (2022-2023 bulletins say "Annual Inflation Trends by ..." and some use an en dash)
TITLE = re.compile(
    r"Table\s*\d+\s*[:,]\s*Annual Inflation (?:Trends )?by CPI Main Groups\s*[:,]?\s*"
    r"([A-Za-z]+)\.?\s+(\d{4})\s*[-–—]\s*([A-Za-z]+)\.?\s+(\d{4})",
    re.IGNORECASE,
)

# COICOP divisions: how a cleaned-up row name starts -> code
GROUPS = {
    "all items": "00",
    "food": "01",
    "alcoholic": "02",
    "clothing": "03",
    "housing": "04",
    "furnishing": "05",
    "health": "06",
    "transport": "07",
    "communication": "08",
    "recreation": "09",
    "education": "10",
    "restaurant": "11",
    "miscellaneous": "12",
}


class ParseError(Exception):
    """The bulletin doesn't look the way the parser expects."""


# -------------------------------
# Small helpers (pure functions, easy to test)
# -------------------------------
def parse_number(text: str) -> Decimal:
    """Turns a printed number into a Decimal: '6.3' -> 6.3, '(0.6)' -> -0.6, '1 000' -> 1000."""
    cleaned = text.strip().replace(" ", "").replace(",", "")
    negative = cleaned.startswith("(") and cleaned.endswith(")")
    try:
        number = Decimal(cleaned.strip("()"))
    except InvalidOperation as error:
        raise ParseError(f"not a number: {text!r}") from error
    return -number if negative else number


def group_code(name: str) -> str:
    """Finds the COICOP code: 'Food and Non-\\nalcoholic Beverages' -> '01' (else ParseError)."""
    cleaned = re.sub(r"\s+", " ", name.replace("-\n", "-").replace("\n", " ")).strip().lower()
    for start, code in GROUPS.items():
        if cleaned.startswith(start):
            return code
    raise ParseError(f"unknown CPI group {name!r}")


def month_start(name: str, year: str) -> date:
    """Turns ('October', '2026') into 2026-10-01. The first three letters are enough ('Sept')."""
    for number, full_name in enumerate(MONTH_NAMES, start=1):
        if len(name) >= 3 and full_name.startswith(name[:3].lower()):
            return date(int(year), number, 1)
    raise ParseError(f"unknown month {name!r}")


def months_back(end: date, count: int) -> list[date]:
    """Lists the `count` months ending with `end`, oldest first."""
    months = []
    year, month = end.year, end.month
    for _ in range(count):
        months.append(date(year, month, 1))
        year, month = (year - 1, 12) if month == 1 else (year, month - 1)
    return months[::-1]


# -------------------------------
# Reading one PDF
# -------------------------------
def parse_bulletin(path: Path) -> tuple[date, list[dict]]:
    """Finds the main-groups table and returns (bulletin month, rows). Raises ParseError."""
    with pdfplumber.open(path) as pdf:
        for page in pdf.pages:
            title = TITLE.search(page.extract_text() or "")
            if title:
                return read_table(page, title)
    raise ParseError("no 'Annual Inflation by CPI Main Groups' table in this bulletin")


def read_table(page, title: re.Match) -> tuple[date, list[dict]]:
    start, end = month_start(title[1], title[2]), month_start(title[3], title[4])
    months = months_back(end, 13)
    if months[0] != start:
        raise ParseError(f"title covers {start:%b %Y} to {end:%b %Y}, not 13 months")

    rows: dict[str, dict] = {}
    for table in page.extract_tables():
        for raw_row in table:
            cells = [c for c in raw_row if c not in (None, "")]
            if len(cells) != 2 + len(months) or not cells[0][:1].isalpha():
                continue  # Empty rows and rows from other tables
            try:
                weight = parse_number(cells[1])
            except ParseError:
                continue  # A header row: "Main Group | Division Weight | Oct- | Nov- ..."
            code = group_code(cells[0])
            rows[code] = {
                "weight": weight,
                "rates": [parse_number(c) for c in cells[2:]],
            }
        if "00" in rows:
            break  # Found the right table on this page

    check_table(rows)
    return end, [
        {"group_code": code, "weight": row["weight"], "month": month, "annual_rate_pct": rate}
        for code, row in sorted(rows.items())
        for month, rate in zip(months, row["rates"], strict=True)
    ]


def check_table(rows: dict[str, dict]) -> None:
    """Refuses a table that doesn't add up, instead of loading half-right numbers."""
    missing = sorted(set(GROUPS.values()) - set(rows))
    if missing:
        raise ParseError(f"missing CPI groups {missing}")
    if rows["00"]["weight"] != 1000:
        raise ParseError(f"'All Items' weight is {rows['00']['weight']}, not 1000")
    total = sum(row["weight"] for code, row in rows.items() if code != "00")
    if abs(total - 1000) > Decimal("0.1"):
        raise ParseError(f"group weights add up to {total}, not 1000")
    for code, row in rows.items():
        for rate in row["rates"]:
            if not Decimal(-50) <= rate <= Decimal(200):
                raise ParseError(f"group {code}: {rate}% is not a believable annual rate")


# -------------------------------
# Parsing everything that's waiting
# -------------------------------
def ingest(con: duckdb.DuckDBPyConnection, retry_failed: bool = False) -> dict:
    """
    Parses every downloaded bulletin this parser version hasn't read yet.
    Bulletins that failed with this version are skipped (each one costs seconds, every day)
    unless retry_failed=True. Fixing the parser means changing PARSER_VERSION, which makes
    every bulletin, failed or not, wait to be read again.
    """
    for statement in TABLE_SQL:
        con.execute(statement)
    con.execute(zamstats.TABLE_SQL)  # The crawler's table, in case nothing was crawled yet
    skip_statuses = ["parsed"] if retry_failed else ["parsed", "failed"]
    waiting = con.execute(
        """
        SELECT DISTINCT d.sha256 FROM raw.documents d
        WHERE NOT EXISTS (
            SELECT 1 FROM raw.document_parses p
            WHERE p.sha256 = d.sha256 AND p.parser_version = ? AND list_contains(?, p.status)
        )
        ORDER BY d.sha256
        """,
        [PARSER_VERSION, skip_statuses],
    ).fetchall()

    failed = 0
    with track_run(
        con, SOURCE, {"parser_version": PARSER_VERSION, "retry_failed": retry_failed}
    ) as run:
        for (sha256,) in waiting:
            path = settings.data_dir / "zamstats" / f"{sha256}.pdf"
            try:
                bulletin_month, rows = parse_bulletin(path)
            except (ParseError, OSError) as error:
                failed += 1
                record_parse(con, sha256, "failed", 0, str(error))
                log.warning("could not parse %s: %s", sha256[:12], error)
                continue
            for row in rows:
                row.update(
                    bulletin_sha256=sha256,
                    bulletin_month=bulletin_month,
                    parser_version=PARSER_VERSION,
                    run_id=run.run_id,
                )
            upsert(
                con,
                "raw.cpi_annual_inflation",
                rows,
                key=("bulletin_sha256", "group_code", "month"),
                compare=("weight", "annual_rate_pct"),
                run=run,
            )
            record_parse(con, sha256, "parsed", len(rows), None)
            log.info("parsed %s: %s, %d numbers", sha256[:12], f"{bulletin_month:%B %Y}", len(rows))

    return {
        "inserted": run.inserted,
        "updated": run.updated,
        "unchanged": run.unchanged,
        "parsed": len(waiting) - failed,
        "failed": failed,
    }


def record_parse(con, sha256: str, status: str, rows_found: int, error: str | None) -> None:
    con.execute(
        "INSERT OR REPLACE INTO raw.document_parses VALUES (?, ?, ?, ?, ?, ?)",
        [sha256, PARSER_VERSION, status, rows_found, error, clock.utcnow()],
    )
