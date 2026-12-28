"""
A small, polite crawler for ZamStats' monthly bulletin ("The Monthly").

ZamStats (the Zambia Statistics Agency) publishes inflation figures in a PDF every month.
There's no API, so we:

1. Read the "Monthly Bulletin" page and collect the links to the PDFs.
2. Download the PDFs we don't have yet, newest first, a few per run.
3. Store each file once, named by its SHA-256 hash (its fingerprint), and record where it
   came from in raw.documents.

The next stage reads the inflation table out of the PDFs.
"""

import hashlib
import logging
import re
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import urljoin, urlsplit

import duckdb

from pipeline import clock
from pipeline.config import settings
from pipeline.fetching import FetchError, PoliteClient
from pipeline.runs import track_run

log = logging.getLogger("pipeline.sources.zamstats")

SOURCE = "zamstats"
MAX_PDF_BYTES = 50 * 1024 * 1024  # A bulletin is about 2 MB; anything huge is a mistake

TABLE_SQL = """
CREATE TABLE IF NOT EXISTS raw.documents (
    url            VARCHAR PRIMARY KEY,
    source         VARCHAR NOT NULL,
    sha256         VARCHAR NOT NULL,      -- fingerprint of the file's bytes
    size_bytes     BIGINT NOT NULL,
    content_type   VARCHAR,
    etag           VARCHAR,               -- lets us ask "has it changed?" next time
    last_modified  VARCHAR,
    first_seen_at  TIMESTAMPTZ NOT NULL,
    fetched_at     TIMESTAMPTZ NOT NULL,
    run_id         VARCHAR NOT NULL
)
"""


# -------------------------------
# 1. Finding the links
# -------------------------------
class LinkCollector(HTMLParser):
    """Collects every <a href="..."> on a page (the standard library is enough for this)."""

    def __init__(self):
        super().__init__()
        self.links: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            href = dict(attrs).get("href")
            if href:
                self.links.append(href)


def find_bulletin_links(html: str, page_url: str) -> list[str]:
    """
    Returns the bulletin PDF links on a page: absolute, https, on the same site, no repeats,
    newest volume first.
    """
    collector = LinkCollector()
    collector.feed(html)
    site = urlsplit(page_url).netloc

    found: dict[str, None] = {}  # A dict keeps the first-seen order and drops repeats
    for href in collector.links:
        url = urljoin(page_url, href.strip())
        parts = urlsplit(url)
        if parts.netloc != site:
            continue  # Stay on ZamStats' own site
        if not parts.path.lower().endswith(".pdf") or "monthly" not in parts.path.lower():
            continue
        found[parts._replace(scheme="https", fragment="").geturl()] = None  # Old links use http
    return sorted(found, key=volume_number, reverse=True)


def volume_number(url: str) -> int:
    """Reads the volume: '.../Vol-283-of-2026-The-Monthly-October.pdf' -> 283 (0 if none)."""
    match = re.search(r"Vol[-_ ]?(\d+)", url, re.IGNORECASE)
    return int(match.group(1)) if match else 0


# -------------------------------
# 2. Downloading
# -------------------------------
def store_file(content: bytes) -> tuple[str, Path]:
    """Saves bytes under their own fingerprint. The same file twice is stored once."""
    sha256 = hashlib.sha256(content).hexdigest()
    path = settings.data_dir / "zamstats" / f"{sha256}.pdf"
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".part")
        temporary.write_bytes(content)
        temporary.replace(path)  # Rename at the end: a crash never leaves half a file
    return sha256, path


def download(con: duckdb.DuckDBPyConnection, client: PoliteClient, url: str, run_id: str) -> str:
    """
    Downloads one PDF and records it. Returns "new", "updated" or "unchanged".
    For a URL we've seen before, asks "has it changed?" with If-None-Match/If-Modified-Since,
    so an unchanged file costs one tiny 304 answer instead of 2 MB.
    """
    known = con.execute(
        "SELECT sha256, etag, last_modified FROM raw.documents WHERE url = ?", [url]
    ).fetchone()
    headers = {}
    if known and known[1]:
        headers["If-None-Match"] = known[1]
    if known and known[2]:
        headers["If-Modified-Since"] = known[2]

    response = client.get(url, headers=headers)
    if response.status_code == 304:
        return "unchanged"

    content = response.content
    if not content.startswith(b"%PDF-"):
        # Every PDF starts with these bytes; an HTML error page doesn't
        raise FetchError(f"{url} is not a PDF (starts with {content[:15]!r})")
    if len(content) > MAX_PDF_BYTES:
        raise FetchError(f"{url} is {len(content):,} bytes, more than the {MAX_PDF_BYTES:,} limit")

    sha256, _ = store_file(content)
    if not known:
        result = "new"
    elif known[0] == sha256:
        result = "unchanged"  # Same bytes: the server just didn't support the 304 shortcut
    else:
        result = "updated"  # Same address, different file: ZamStats replaced it

    now = clock.utcnow()
    con.execute(
        """
        INSERT INTO raw.documents (url, source, sha256, size_bytes, content_type, etag,
                                   last_modified, first_seen_at, fetched_at, run_id)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (url) DO UPDATE SET
            sha256 = excluded.sha256, size_bytes = excluded.size_bytes,
            content_type = excluded.content_type, etag = excluded.etag,
            last_modified = excluded.last_modified, fetched_at = excluded.fetched_at,
            run_id = excluded.run_id
        """,
        [
            url,
            SOURCE,
            sha256,
            len(content),
            response.headers.get("content-type"),
            response.headers.get("etag"),
            response.headers.get("last-modified"),
            now,
            now,
            run_id,
        ],
    )
    return result


# -------------------------------
# 3. The whole crawl
# -------------------------------
def ingest(
    con: duckdb.DuckDBPyConnection,
    client: PoliteClient,
    max_new: int | None = None,
    recheck: bool = False,
) -> dict:
    """
    Downloads up to `max_new` bulletins we don't have yet (newest first).
    With recheck=True it also asks whether the ones we have were changed.
    """
    con.execute(TABLE_SQL)
    max_new = settings.zamstats_max_new_documents if max_new is None else max_new

    with track_run(con, SOURCE, {"max_new": max_new, "recheck": recheck}) as run:
        page = client.get(settings.zamstats_listing_url)
        links = find_bulletin_links(page.text, settings.zamstats_listing_url)
        if not links:
            raise FetchError("no bulletin links found: has the page layout changed?")

        known = {row[0] for row in con.execute("SELECT url FROM raw.documents").fetchall()}
        new_links = [url for url in links if url not in known]
        to_fetch = new_links[:max_new]
        if recheck:
            to_fetch += [url for url in links if url in known]  # Still newest first
        log.info(
            "%d bulletin links, %d not downloaded yet, fetching %d now",
            len(links),
            len(new_links),
            len(to_fetch),
        )

        failed = 0
        for url in to_fetch:
            try:
                result = download(con, client, url, run.run_id)
            except FetchError as error:
                # One dead link (the real site has some) must not stop the other downloads.
                # It's not forgotten either: it's logged, counted, and tried again next run.
                failed += 1
                log.warning("skipped %s: %s", url, error)
                continue
            if result == "new":
                run.inserted += 1
            elif result == "updated":
                run.updated += 1
            else:
                run.unchanged += 1

        if to_fetch and failed == len(to_fetch):
            raise FetchError(f"all {failed} downloads failed (is the site down?)")

    return {
        "inserted": run.inserted,
        "updated": run.updated,
        "unchanged": run.unchanged,
        "failed": failed,
    }
