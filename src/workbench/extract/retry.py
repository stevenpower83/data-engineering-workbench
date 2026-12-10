"""Opening a source URL with retries on transient failures, shared by the HTTP extractors.

A 429, 502, 503 or 504 response, or a dropped connection, is retried up to `RETRIES` times with
exponential backoff (1, 2, 4 seconds), or after the server's `Retry-After` when it sends one.
Extractor requests are reads, so repeating one has no effect on the source. Anything else, such as
a 404 or a 400, fails at once: a rerun wouldn't change it.
"""

from __future__ import annotations

import email.utils
import logging
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.client import HTTPResponse

log = logging.getLogger(__name__)
RETRIES = 3
RETRYABLE_STATUS = {429, 502, 503, 504}
MAX_WAIT = 60.0  # seconds; a longer Retry-After is capped so a landing doesn't stall for hours
_sleep = time.sleep  # replaced in tests


def backoff(retry: int) -> float:
    """Seconds before retry number `retry` (1-based): 1, 2, 4."""
    return float(2 ** (retry - 1))


def retry_after(value: str | None) -> float | None:
    """Seconds to wait from a `Retry-After` header (delay-seconds or an HTTP date), capped at MAX_WAIT."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return min(float(value), MAX_WAIT)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return min(max((when - datetime.now(timezone.utc)).total_seconds(), 0.0), MAX_WAIT)


def _dropped(exc: Exception) -> bool:
    """Whether `exc` is a dropped or refused connection (directly, or wrapped by urllib)."""
    if isinstance(exc, urllib.error.HTTPError):
        return False
    if isinstance(exc, urllib.error.URLError):
        return isinstance(exc.reason, ConnectionError)
    return isinstance(exc, ConnectionError)


def urlopen(request: urllib.request.Request | str, timeout: float) -> HTTPResponse:
    """`urllib.request.urlopen`, retried on transient failures; raises the last error if they persist."""
    url = request.full_url if isinstance(request, urllib.request.Request) else request
    for attempt in range(RETRIES + 1):
        try:
            return urllib.request.urlopen(request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            if exc.code not in RETRYABLE_STATUS or attempt == RETRIES:
                raise
            wait = retry_after(exc.headers.get("Retry-After"))
            reason = f"HTTP {exc.code}"
            exc.close()
        except (urllib.error.URLError, ConnectionError) as exc:
            if not _dropped(exc) or attempt == RETRIES:
                raise
            wait, reason = None, f"connection dropped ({exc})"
        delay = backoff(attempt + 1) if wait is None else wait
        log.warning("%s: %s; retry %s of %s in %.0fs", url, reason, attempt + 1, RETRIES, delay)
        _sleep(delay)
    raise AssertionError("unreachable")
