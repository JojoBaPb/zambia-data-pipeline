from datetime import UTC, datetime

import httpx
import pytest

from pipeline import clock
from pipeline.config import settings
from pipeline.fetching import DisallowedByRobots, FetchError, PoliteClient, parse_retry_after

ROBOTS_ALLOW_ALL = "User-agent: *\nAllow: /\n"


class FakeSite:
    """
    A pretend website for tests. `pages` maps a path to a list of answers given in order
    (the last one repeats). Every request is recorded, so tests can check what was asked.
    """

    def __init__(self, pages: dict[str, list]):
        self.pages = pages
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        answers = self.pages.get(request.url.path)
        if answers is None:
            return httpx.Response(404)
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def paths(self) -> list[str]:
        return [r.url.path for r in self.requests]


class FakeTime:
    """A clock that only moves when someone sleeps, so tests never really wait."""

    def __init__(self):
        self.now = 1000.0
        self.sleeps: list[float] = []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def monotonic(self) -> float:
        return self.now


def make_client(site: FakeSite, time: FakeTime | None = None, **kwargs) -> PoliteClient:
    time = time or FakeTime()
    return PoliteClient(
        transport=httpx.MockTransport(site),
        sleep=time.sleep,
        monotonic=time.monotonic,
        **kwargs,
    )


# -------------------------------
# Who we are
# -------------------------------
def test_every_request_says_who_we_are():
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/data": [httpx.Response(200)],
        }
    )
    make_client(site).get("https://example.org/data")

    assert all(r.headers["User-Agent"] == settings.user_agent for r in site.requests)
    assert "zambia-data-pipeline" in settings.user_agent


# -------------------------------
# robots.txt
# -------------------------------
def test_robots_txt_is_read_once_per_host():
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/a": [httpx.Response(200)],
            "/b": [httpx.Response(200)],
        }
    )
    client = make_client(site)
    client.get("https://example.org/a")
    client.get("https://example.org/b")

    assert site.paths() == ["/robots.txt", "/a", "/b"]


def test_a_disallowed_path_is_never_requested():
    robots = "User-agent: *\nDisallow: /wp-admin/\n"
    site = FakeSite({"/robots.txt": [httpx.Response(200, text=robots)]})

    with pytest.raises(DisallowedByRobots):
        make_client(site).get("https://example.org/wp-admin/secret")
    assert site.paths() == ["/robots.txt"]  # The page itself was never asked for


def test_missing_robots_txt_means_everything_is_allowed():
    # RFC 9309: a 4xx for robots.txt means "no rules"
    site = FakeSite({"/data": [httpx.Response(200, text="ok")]})  # /robots.txt -> 404

    assert make_client(site).get("https://example.org/data").text == "ok"


def test_unreachable_robots_txt_means_stay_out():
    # RFC 9309: a 5xx (or no answer) means "assume everything is disallowed"
    site = FakeSite({"/robots.txt": [httpx.Response(503)], "/data": [httpx.Response(200)]})

    with pytest.raises(DisallowedByRobots):
        make_client(site, max_attempts=2).get("https://example.org/data")
    assert "/data" not in site.paths()


# -------------------------------
# Rate limiting
# -------------------------------
def test_requests_to_one_host_are_spaced_out():
    site = FakeSite(
        {"/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)], "/a": [httpx.Response(200)]}
    )
    time = FakeTime()
    client = make_client(site, time, min_interval_seconds=2.0)

    for _ in range(3):
        client.get("https://example.org/a")

    # robots.txt, then 3 pages: every call after the first waited the full 2 seconds
    assert time.sleeps == [2.0, 2.0, 2.0]


# -------------------------------
# Retries
# -------------------------------
def test_a_server_error_is_retried_until_it_works():
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/data": [
                httpx.Response(502),
                httpx.Response(503),
                httpx.Response(200, text="finally"),
            ],
        }
    )
    assert (
        make_client(site, min_interval_seconds=0).get("https://example.org/data").text == "finally"
    )
    assert site.paths().count("/data") == 3


def test_a_timeout_is_retried():
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/data": [httpx.ReadTimeout("too slow"), httpx.Response(200, text="ok")],
        }
    )
    assert make_client(site, min_interval_seconds=0).get("https://example.org/data").text == "ok"


def test_waits_grow_exponentially(monkeypatch):
    monkeypatch.setattr("pipeline.fetching.random.uniform", lambda a, b: 1.0)  # No jitter
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/data": [httpx.Response(500)],
        }
    )
    time = FakeTime()

    with pytest.raises(FetchError, match="after 4 attempts"):
        make_client(site, time, min_interval_seconds=0, max_attempts=4, backoff_seconds=1).get(
            "https://example.org/data"
        )
    assert time.sleeps == [1, 2, 4]  # No wait after the last attempt: we just give up


def test_retry_after_from_the_server_wins():
    site = FakeSite(
        {
            "/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)],
            "/data": [httpx.Response(429, headers={"Retry-After": "30"}), httpx.Response(200)],
        }
    )
    time = FakeTime()
    make_client(site, time, min_interval_seconds=0).get("https://example.org/data")

    assert time.sleeps == [30.0]


def test_a_404_is_not_retried():
    site = FakeSite({"/robots.txt": [httpx.Response(200, text=ROBOTS_ALLOW_ALL)]})

    with pytest.raises(FetchError, match="HTTP 404") as caught:
        make_client(site).get("https://example.org/missing")
    assert caught.value.status_code == 404
    assert site.paths().count("/missing") == 1


# -------------------------------
# Retry-After parsing
# -------------------------------
def test_parse_retry_after(monkeypatch):
    monkeypatch.setattr(clock, "utcnow", lambda: datetime(2026, 11, 13, 12, 0, 0, tzinfo=UTC))

    assert parse_retry_after("120") == 120
    assert parse_retry_after("99999") == 300  # Capped
    assert parse_retry_after("Fri, 13 Nov 2026 12:00:45 GMT") == 45
    assert parse_retry_after("Fri, 13 Nov 2026 11:00:00 GMT") == 0  # Already passed
    assert parse_retry_after("soon") is None
    assert parse_retry_after(None) is None


# -------------------------------
# Command line
# -------------------------------
def test_cli_robots_exit_code(monkeypatch, capsys):
    from pipeline import cli

    monkeypatch.setattr(PoliteClient, "allowed", lambda self, url: "wp-admin" not in url)

    assert cli.main(["robots", "https://example.org/page"]) == 0
    assert cli.main(["robots", "https://example.org/wp-admin/"]) == 1
    assert "DISALLOWED" in capsys.readouterr().out
