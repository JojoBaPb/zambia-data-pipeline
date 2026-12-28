"""
A polite HTTP client: the only way the pipeline talks to the internet.

Being polite means:
1. Saying who we are (a User-Agent with a contact link).
2. Obeying robots.txt (RFC 9309), the file where a site says what robots may fetch.
3. Never hammering a site: a minimum gap between requests to the same host.
4. Retrying only when it can help (timeouts, 429, 5xx), waiting longer each time
   (exponential backoff with jitter) and honouring Retry-After.
5. Giving up loudly after a few attempts instead of looping forever.
"""

import logging
import random
import time
from collections.abc import Callable
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import httpx

from pipeline import clock
from pipeline.config import settings

log = logging.getLogger("pipeline.fetching")

# Status codes worth trying again: rate limited, or the server had a bad moment
RETRY_STATUSES = {429, 500, 502, 503, 504}


class FetchError(Exception):
    """We could not get a usable answer (after retrying when it made sense)."""

    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code  # The HTTP status, when the server answered at all


class DisallowedByRobots(FetchError):
    """The site's robots.txt asks robots not to fetch this URL."""


class PoliteClient:
    """
    Wraps httpx.Client with robots.txt checks, rate limiting and retries.
    `sleep` and `monotonic` can be replaced in tests, so no test ever really waits.
    """

    def __init__(
        self,
        *,
        min_interval_seconds: float | None = None,
        max_attempts: int | None = None,
        backoff_seconds: float | None = None,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.min_interval = (
            settings.http_min_interval_seconds
            if min_interval_seconds is None
            else min_interval_seconds
        )
        self.max_attempts = max_attempts or settings.http_max_attempts
        self.backoff = settings.http_backoff_seconds if backoff_seconds is None else backoff_seconds
        self.sleep = sleep
        self.monotonic = monotonic
        self.client = httpx.Client(
            headers={"User-Agent": settings.user_agent},
            timeout=settings.http_timeout_seconds,
            follow_redirects=True,
            transport=transport,
        )
        self._robots: dict[str, RobotFileParser] = {}  # One parsed robots.txt per host
        self._last_request: dict[str, float] = {}  # When we last called each host

    # -------------------------------
    # Public
    # -------------------------------
    def get(self, url: str, **kwargs) -> httpx.Response:
        """GETs a URL politely. Returns the response, or raises FetchError."""
        if not self.allowed(url):
            raise DisallowedByRobots(f"robots.txt disallows {url}")
        return self._get_with_retries(url, **kwargs)

    def allowed(self, url: str) -> bool:
        """Asks the host's robots.txt whether our User-Agent may fetch this URL."""
        parts = urlsplit(url)
        host = f"{parts.scheme}://{parts.netloc}"
        if host not in self._robots:
            self._robots[host] = self._load_robots(host)
        return self._robots[host].can_fetch(settings.user_agent, url)

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "PoliteClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # -------------------------------
    # robots.txt (RFC 9309)
    # -------------------------------
    def _load_robots(self, host: str) -> RobotFileParser:
        """
        Fetches and parses robots.txt once per host. What a missing file means comes from
        RFC 9309: 4xx = "no rules, everything allowed"; 5xx or no answer = "unreachable,
        assume everything is disallowed" (we can't know the rules, so we stay out).
        """
        parser = RobotFileParser()
        try:
            response = self._get_with_retries(f"{host}/robots.txt")
            parser.parse(response.text.splitlines())
        except FetchError as error:
            if error.status_code is not None and 400 <= error.status_code < 500:
                parser.parse([])  # No robots.txt: nothing is off limits
            else:
                log.warning("robots.txt unreachable for %s, staying out: %s", host, error)
                parser.parse(["User-agent: *", "Disallow: /"])
        return parser

    # -------------------------------
    # Rate limiting and retries
    # -------------------------------
    def _wait_for_turn(self, host: str) -> None:
        """Sleeps just long enough to keep min_interval between calls to one host."""
        last = self._last_request.get(host)
        if last is not None:
            wait = self.min_interval - (self.monotonic() - last)
            if wait > 0:
                self.sleep(wait)
        self._last_request[host] = self.monotonic()

    def _get_with_retries(self, url: str, **kwargs) -> httpx.Response:
        host = urlsplit(url).netloc
        for attempt in range(1, self.max_attempts + 1):
            self._wait_for_turn(host)
            try:
                response = self.client.get(url, **kwargs)
            except httpx.TransportError as error:  # Timeouts, refused connections, DNS
                problem, retry_after = f"{type(error).__name__}: {error}", None
            else:
                if response.status_code < 400:
                    return response
                if response.status_code not in RETRY_STATUSES:
                    # 404, 401, 400...: asking again gives the same answer
                    raise FetchError(f"HTTP {response.status_code} for {url}", response.status_code)
                problem = f"HTTP {response.status_code}"
                retry_after = parse_retry_after(response.headers.get("Retry-After"))

            if attempt == self.max_attempts:
                raise FetchError(f"gave up on {url} after {attempt} attempts ({problem})")
            delay = retry_after if retry_after is not None else self._backoff_delay(attempt)
            log.warning(
                "attempt %d/%d for %s failed (%s), retrying in %.1fs",
                attempt,
                self.max_attempts,
                url,
                problem,
                delay,
            )
            self.sleep(delay)
        raise AssertionError("unreachable")  # The loop always returns or raises

    def _backoff_delay(self, attempt: int) -> float:
        """
        Works out the wait before a retry (exponential backoff with jitter): about 1s, 2s,
        4s, 8s... times 0.5 to 1.0 at random, so clients that failed together don't retry together.
        """
        return self.backoff * 2 ** (attempt - 1) * random.uniform(0.5, 1.0)


def parse_retry_after(value: str | None, cap_seconds: float = 300) -> float | None:
    """
    Reads a Retry-After header. It is either a number of seconds ("120") or an HTTP date.
    Capped, so a broken server can't make us wait for a day.
    """
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return min(float(value), cap_seconds)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, min((when - clock.utcnow()).total_seconds(), cap_seconds))
