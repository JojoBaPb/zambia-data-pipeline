"""
Command line for the pipeline.

    python -m pipeline init     # create the warehouse and its tables
    python -m pipeline runs     # show the most recent runs
    python -m pipeline robots URL   # may we fetch this URL? (asks the site's robots.txt)
    python -m pipeline ingest rates [--from 2024-01-01] [--to 2024-12-31]
    python -m pipeline ingest worldbank
    python -m pipeline ingest zamstats [--max-new 12] [--recheck]
    python -m pipeline parse [--retry-failed]   # read the inflation tables out of the bulletins
    python -m pipeline transform    # build and test the dbt models
    python -m pipeline fingerprint raw.exchange_rates   # row count + hash, to compare re-runs
    python -m pipeline docs     # dbt's data dictionary (models, columns, tests, lineage)
"""

import argparse
import logging
from datetime import UTC, date

from pipeline import runs, transform, warehouse
from pipeline.config import settings
from pipeline.fetching import PoliteClient
from pipeline.logs import setup_logging
from pipeline.sources import cpi_bulletins, exchange_rates, world_bank, zamstats

log = logging.getLogger("pipeline.cli")


# -------------------------------
# Commands
# -------------------------------
def cmd_init(args: argparse.Namespace) -> int:
    """Creates the warehouse file and every missing table."""
    with warehouse.connect() as con:
        warehouse.init_warehouse(con)
    log.info("Warehouse ready at %s", settings.warehouse_path)
    return 0


def cmd_runs(args: argparse.Namespace) -> int:
    """Prints the most recent runs, newest first."""
    with warehouse.connect() as con:
        warehouse.init_warehouse(con)
        rows = runs.recent_runs(con, args.limit)
    if not rows:
        print("No runs yet. Try: python -m pipeline init")
        return 0
    print(f"{'started (UTC)':<20} {'source':<18} {'status':<10} {'ins':>6} {'upd':>6} {'same':>6}")
    for started, source, status, inserted, updated, unchanged, error in rows:
        print(
            # DuckDB hands TIMESTAMPTZ back in this computer's time zone: show UTC, as labelled
            f"{started.astimezone(UTC):%Y-%m-%d %H:%M:%S}  {source:<18} {status:<10} "
            f"{inserted:>6} {updated:>6} {unchanged:>6}"
        )
        if error:
            print(f"    error: {error}")
    return 0


def cmd_robots(args: argparse.Namespace) -> int:
    """Says whether robots.txt lets us fetch a URL (exit code 1 if not)."""
    with PoliteClient() as client:
        allowed = client.allowed(args.url)
    print(f"{'allowed' if allowed else 'DISALLOWED'}: {args.url}")
    return 0 if allowed else 1


def cmd_ingest(args: argparse.Namespace) -> int:
    """Loads one source into the raw schema."""
    jobs = {
        "rates": lambda con, client: exchange_rates.ingest(con, client, args.start, args.end),
        "worldbank": lambda con, client: world_bank.ingest(con, client, args.start, args.end),
        "zamstats": lambda con, client: zamstats.ingest(con, client, args.max_new, args.recheck),
    }
    # Each source gets the pace it can take (a small website needs more room than an API)
    interval = {
        "zamstats": settings.zamstats_min_interval_seconds,
        "rates": settings.frankfurter_min_interval_seconds,
    }.get(args.source)
    with warehouse.connect() as con, PoliteClient(min_interval_seconds=interval) as client:
        warehouse.init_warehouse(con)
        counts = jobs[args.source](con, client)
    failed = f", {counts['failed']} failed" if counts.get("failed") else ""
    print(
        f"{args.source}: {counts['inserted']} new, {counts['updated']} updated, "
        f"{counts['unchanged']} unchanged{failed}"
    )
    return 0


def cmd_parse(args: argparse.Namespace) -> int:
    """Reads the inflation tables out of the downloaded bulletins (no internet needed)."""
    with warehouse.connect() as con:
        warehouse.init_warehouse(con)
        counts = cpi_bulletins.ingest(con, retry_failed=args.retry_failed)
    print(
        f"bulletins: {counts['parsed']} parsed, {counts['failed']} failed; "
        f"numbers: {counts['inserted']} new, {counts['updated']} updated"
    )
    return 0


def cmd_docs(args: argparse.Namespace) -> int:
    """Builds dbt's data dictionary and says how to open it."""
    page = transform.generate_docs()
    print(f"Data dictionary written to {page.parent}")
    print(
        "Open it with: dbt docs serve --project-dir transform --profiles-dir transform "
        f"--target-path {page.parent}"
    )
    return 0


def cmd_fingerprint(args: argparse.Namespace) -> int:
    """Prints a table's row count and fingerprint (run it before and after a re-run)."""
    with warehouse.connect() as con:
        count, digest = warehouse.fingerprint(con, args.table)
    print(f"{args.table}: {count} rows, fingerprint {digest}")
    return 0


def cmd_transform(args: argparse.Namespace) -> int:
    """Builds and tests the dbt models (exit code 1 if any test fails)."""
    try:
        transform.build()
    except transform.TransformError as error:
        log.error("%s", error)
        return 1
    return 0


# -------------------------------
# Wiring
# -------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pipeline", description="Zambia data pipeline")
    commands = parser.add_subparsers(dest="command", required=True)

    commands.add_parser("init", help="create the warehouse").set_defaults(handler=cmd_init)

    runs_parser = commands.add_parser("runs", help="show recent runs")
    runs_parser.add_argument("--limit", type=int, default=10)
    runs_parser.set_defaults(handler=cmd_runs)

    robots_parser = commands.add_parser("robots", help="check a URL against robots.txt")
    robots_parser.add_argument("url")
    robots_parser.set_defaults(handler=cmd_robots)

    ingest_parser = commands.add_parser("ingest", help="load a source into the warehouse")
    ingest_parser.add_argument("source", choices=["rates", "worldbank", "zamstats"])
    ingest_parser.add_argument("--from", dest="start", type=date.fromisoformat)
    ingest_parser.add_argument("--to", dest="end", type=date.fromisoformat)
    ingest_parser.add_argument("--max-new", type=int, help="zamstats: PDFs to download this run")
    ingest_parser.add_argument("--recheck", action="store_true", help="zamstats: re-check old PDFs")
    ingest_parser.set_defaults(handler=cmd_ingest)

    parse_parser = commands.add_parser("parse", help="read inflation tables from bulletins")
    parse_parser.add_argument("--retry-failed", action="store_true", help="try failed ones again")
    parse_parser.set_defaults(handler=cmd_parse)

    commands.add_parser("docs", help="build dbt's data dictionary").set_defaults(handler=cmd_docs)

    fingerprint_parser = commands.add_parser("fingerprint", help="row count + hash of a table")
    fingerprint_parser.add_argument("table", help="e.g. raw.exchange_rates")
    fingerprint_parser.set_defaults(handler=cmd_fingerprint)

    commands.add_parser("transform", help="build and test the dbt models").set_defaults(
        handler=cmd_transform
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    setup_logging()
    args = build_parser().parse_args(argv)
    return args.handler(args)
