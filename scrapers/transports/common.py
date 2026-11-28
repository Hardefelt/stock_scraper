"""
Shared HTTP transport for all store scrapers.

Single entry point: fetch(). Every scraper goes through it, so swapping the
backend (cloudscraper today, a headless browser or a scrape-API later) is a
change in make_session() only.

- make_session(): creates the HTTP session (backend choice lives here).
- RateLimiter: process-wide request-start spacing, safe across threads.
- fetch(): request with retries for transient errors (429/5xx/network).
  Permanent 4xx errors raise immediately.
"""

from __future__ import annotations

import logging
import os
import random
import threading
import time
from typing import Any

import cloudscraper
import requests

logger = logging.getLogger(__name__)

HTTP_MAX_RETRIES = int(os.environ.get("HTTP_MAX_RETRIES", "3"))
HTTP_TIMEOUT_S = 60
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def make_session(headers: dict[str, str] | None = None) -> cloudscraper.CloudScraper:
    """Create the HTTP session. This is the only place the backend is chosen."""
    session = cloudscraper.create_scraper(
        browser={"browser": "chrome", "platform": "windows", "mobile": False}
    )
    if headers:
        session.headers.update(headers)
    return session


class RateLimiter:
    """
    Enforces a minimum spacing between request *starts*, shared by all threads.

    Each call to wait() reserves the next start slot (min_interval + jitter)
    and sleeps until that slot. Concurrency therefore never raises the
    request rate above 1 / min_interval per second.
    """

    def __init__(self, min_interval: float, jitter: float = 0.5) -> None:
        self.min_interval = max(0.0, float(min_interval))
        self.jitter = max(0.0, float(jitter))
        self._lock = threading.Lock()
        self._next_slot = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            start = max(now, self._next_slot)
            self._next_slot = start + self.min_interval + random.uniform(0.0, self.jitter)
        delay = start - now
        if delay > 0:
            time.sleep(delay)


def fetch(
    session: cloudscraper.CloudScraper,
    method: str,
    url: str,
    *,
    limiter: RateLimiter | None = None,
    max_retries: int = HTTP_MAX_RETRIES,
    **kwargs: Any,
) -> requests.Response:
    """
    Perform a request with retries on transient failures.

    Returns the Response for 2xx. Raises requests.HTTPError for permanent
    4xx errors (no retry) and for retryable errors after the last attempt.
    """
    last_error: Exception | None = None
    short_url = url.split("?", 1)[0]

    for attempt in range(max_retries):
        if limiter is not None:
            limiter.wait()
        try:
            response = session.request(method, url, timeout=HTTP_TIMEOUT_S, **kwargs)
        except requests.RequestException as exc:
            last_error = exc
        else:
            if response.status_code not in RETRYABLE_STATUS_CODES:
                response.raise_for_status()  # permanent 4xx raises here, no retry
                return response
            last_error = requests.HTTPError(
                f"HTTP {response.status_code} for {method.upper()} {short_url}",
                response=response,
            )

        if attempt < max_retries - 1:
            wait = (2**attempt) + random.uniform(1.0, 3.0)
            logger.warning(
                "Transient error on %s %s (attempt %d/%d): %s; sleeping %.1fs",
                method.upper(),
                short_url,
                attempt + 1,
                max_retries,
                last_error,
                wait,
            )
            time.sleep(wait)

    assert last_error is not None
    raise last_error
