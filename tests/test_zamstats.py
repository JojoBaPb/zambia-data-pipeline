import hashlib
from pathlib import Path

import httpx
import pytest

from pipeline.config import settings
from pipeline.fetching import FetchError, PoliteClient
from pipeline.sources import zamstats

FIXTURES = Path(__file__).parent / "fixtures"
LISTING = (FIXTURES / "zamstats_listing.html").read_text()
SITE = "https://www.zamstats.gov.zm"
OCTOBER = f"{SITE}/wp-content/uploads/2026/10/Vol-283-of-2026-The-Monthly-October.pdf"
SEPTEMBER = f"{SITE}/wp-content/uploads/2026/09/Vol-282-of-2026-The-Monthly-September-Flnal.pdf"
AUGUST = f"{SITE}/wp-content/uploads/2026/09/Vol-281-of-2026-The-Monthly-August-08_09_26.pdf"
APRIL_2003 = f"{SITE}/wp-content/uploads/2023/12/Vol-1-2003-The-Monthly-April.pdf"


def fake_pdf(name: str) -> bytes:
    """Bytes that start like a real PDF (the parser stage uses real PDF files)."""
    return b"%PDF-1.7\n% fake bulletin: " + name.encode()


class FakeZamStats:
    """A pretend zamstats.gov.zm: the listing page, PDFs with ETags, and 304 support."""

    def __init__(self):
        self.files = {
            OCTOBER: fake_pdf("october"),
            SEPTEMBER: fake_pdf("september"),
            AUGUST: fake_pdf("august"),
            APRIL_2003: fake_pdf("april 2003"),
        }
        self.requests: list[httpx.Request] = []

    def etag(self, url: str) -> str:
        return '"' + hashlib.md5(self.files[url]).hexdigest() + '"'

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        url = str(request.url)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow: /wp-admin/\n")
        if url == settings.zamstats_listing_url:
            return httpx.Response(200, html=LISTING)
        if url in self.files:
            if request.headers.get("If-None-Match") == self.etag(url):
                return httpx.Response(304)
            return httpx.Response(
                200,
                content=self.files[url],
                headers={"Content-Type": "application/pdf", "ETag": self.etag(url)},
            )
        return httpx.Response(404)

    def downloads(self) -> list[str]:
        return [str(r.url) for r in self.requests if str(r.url) in self.files]


@pytest.fixture
def site():
    return FakeZamStats()


@pytest.fixture
def client(site):
    with PoliteClient(transport=httpx.MockTransport(site), sleep=lambda s: None) as c:
        yield c


def stored_files() -> list[Path]:
    folder = settings.data_dir / "zamstats"
    return sorted(folder.glob("*.pdf")) if folder.exists() else []


# -------------------------------
# Finding links
# -------------------------------
def test_only_bulletins_on_the_same_site_are_kept():
    links = zamstats.find_bulletin_links(LISTING, settings.zamstats_listing_url)

    # Newest volume first; https everywhere; the census report, the copy on another site,
    # the #page=3 duplicate and the HTML page are all left out
    assert links == [OCTOBER, SEPTEMBER, AUGUST, APRIL_2003]


def test_volume_number():
    assert zamstats.volume_number(OCTOBER) == 283
    assert zamstats.volume_number(APRIL_2003) == 1
    assert zamstats.volume_number(f"{SITE}/The-Monthly-Special.pdf") == 0


# -------------------------------
# Downloading
# -------------------------------
def test_first_crawl_downloads_new_bulletins_newest_first(con, client, site):
    counts = zamstats.ingest(con, client, max_new=2)

    assert counts == {"inserted": 2, "updated": 0, "unchanged": 0, "failed": 0}
    assert site.downloads() == [OCTOBER, SEPTEMBER]
    assert len(stored_files()) == 2


def test_the_next_crawl_continues_where_the_last_one_stopped(con, client, site):
    zamstats.ingest(con, client, max_new=2)
    site.requests.clear()

    zamstats.ingest(con, client, max_new=2)

    assert site.downloads() == [AUGUST, APRIL_2003]


def test_files_are_named_by_their_fingerprint(con, client):
    zamstats.ingest(con, client, max_new=1)

    sha256 = con.execute("SELECT sha256 FROM raw.documents WHERE url = ?", [OCTOBER]).fetchone()[0]
    assert sha256 == hashlib.sha256(fake_pdf("october")).hexdigest()
    assert stored_files() == [settings.data_dir / "zamstats" / f"{sha256}.pdf"]


def test_the_same_file_under_two_addresses_is_stored_once(con, client, site):
    site.files[SEPTEMBER] = site.files[OCTOBER]  # ZamStats uploaded the same PDF twice

    zamstats.ingest(con, client, max_new=2)

    assert con.execute("SELECT count(DISTINCT sha256), count(*) FROM raw.documents").fetchone() == (
        1,
        2,
    )
    assert len(stored_files()) == 1


def test_recheck_asks_has_it_changed_and_gets_304(con, client, site):
    zamstats.ingest(con, client, max_new=4)
    site.requests.clear()

    counts = zamstats.ingest(con, client, max_new=4, recheck=True)

    assert counts == {"inserted": 0, "updated": 0, "unchanged": 4, "failed": 0}
    october_request = next(r for r in site.requests if str(r.url) == OCTOBER)
    assert october_request.headers["If-None-Match"] == site.etag(OCTOBER)


def test_recheck_notices_a_replaced_file(con, client, site):
    zamstats.ingest(con, client, max_new=4)
    site.files[OCTOBER] = fake_pdf("october, corrected")

    counts = zamstats.ingest(con, client, recheck=True)

    assert counts == {"inserted": 0, "updated": 1, "unchanged": 3, "failed": 0}
    assert len(stored_files()) == 5  # The old version is kept too: raw data is never thrown away


def test_an_html_page_saved_as_pdf_is_refused(con, client, site):
    site.files[OCTOBER] = b"<html>Sorry, the server is busy</html>"

    with pytest.raises(FetchError, match="all 1 downloads failed"):
        zamstats.ingest(con, client, max_new=1)
    assert stored_files() == []


def test_one_dead_link_does_not_stop_the_others(con, client, site):
    # Found on the real site: Vol-262 (January 2025) is listed but answers 404
    del site.files[SEPTEMBER]

    counts = zamstats.ingest(con, client, max_new=3)

    assert counts == {"inserted": 2, "updated": 0, "unchanged": 0, "failed": 1}
    assert con.execute("SELECT status FROM meta.ingest_runs").fetchone()[0] == "succeeded"
    assert SEPTEMBER not in {r[0] for r in con.execute("SELECT url FROM raw.documents").fetchall()}


def test_a_page_with_no_bulletin_links_fails_loudly(con, site):
    def redesigned(request):
        if str(request.url) == settings.zamstats_listing_url:
            return httpx.Response(200, html="<html><p>New website coming soon</p></html>")
        return site(request)

    with PoliteClient(transport=httpx.MockTransport(redesigned), sleep=lambda s: None) as client:
        with pytest.raises(FetchError, match="no bulletin links"):
            zamstats.ingest(con, client)


def test_without_an_etag_the_date_is_used_like_the_real_site(con):
    # zamstats.gov.zm sends Last-Modified but no ETag, and answers 304 to If-Modified-Since
    stamp = "Thu, 29 Oct 2026 12:57:44 GMT"
    seen_headers = []

    def real_like(request):
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow: /wp-admin/\n")
        if str(request.url) == settings.zamstats_listing_url:
            return httpx.Response(200, html=LISTING)
        seen_headers.append(request.headers)
        if request.headers.get("If-Modified-Since") == stamp:
            return httpx.Response(304)
        return httpx.Response(200, content=fake_pdf("any"), headers={"Last-Modified": stamp})

    with PoliteClient(transport=httpx.MockTransport(real_like), sleep=lambda s: None) as client:
        zamstats.ingest(con, client, max_new=1)
        counts = zamstats.ingest(con, client, max_new=0, recheck=True)

    assert counts["unchanged"] == 1
    assert "If-None-Match" not in seen_headers[-1]
    assert seen_headers[-1]["If-Modified-Since"] == stamp
