"""Retry-After parsing and backoff for the extractors' retrying urlopen."""

from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

from workbench.extract.retry import MAX_WAIT, backoff, retry_after


def test_backoff_doubles():
    assert [backoff(n) for n in (1, 2, 3)] == [1.0, 2.0, 4.0]


def test_retry_after_in_seconds_is_capped():
    assert retry_after("5") == 5.0
    assert retry_after("3600") == MAX_WAIT


def test_retry_after_as_an_http_date():
    soon = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=30), usegmt=True)
    assert 25 <= (retry_after(soon) or 0) <= 30
    past = format_datetime(datetime.now(timezone.utc) - timedelta(seconds=30), usegmt=True)
    assert retry_after(past) == 0.0


def test_missing_or_unreadable_retry_after_falls_back_to_backoff():
    assert retry_after(None) is None
    assert retry_after("") is None
    assert retry_after("soon") is None
