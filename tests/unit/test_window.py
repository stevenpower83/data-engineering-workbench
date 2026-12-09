"""Bounded-read windows: canonical values, overlap, and the OData $filter they produce."""

from datetime import timedelta

import pytest

from workbench.extract.window import (
    Window,
    WindowError,
    behind,
    canonical,
    is_after,
    odata_filter,
    parse_duration,
)


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("2026-12-09T05:00:00Z", "2026-12-09T05:00:00Z"),
        ("2026-12-09T15:00:00+10:00", "2026-12-09T05:00:00Z"),  # same instant, any offset
        ("2026-12-09T05:00:00.250Z", "2026-12-09T05:00:00.250000Z"),
        ("/Date(1765256400000)/", "2025-12-09T05:00:00Z"),  # OData v2 (SAP Gateway)
    ],
)
def test_timestamps_are_canonical_utc(raw, expected):
    assert canonical("timestamp", raw) == expected


def test_a_timestamp_without_a_zone_is_refused():
    with pytest.raises(WindowError, match="no time zone"):
        canonical("timestamp", "2026-12-09T05:00:00")


def test_integers():
    assert canonical("integer", "0042") == "42"
    with pytest.raises(WindowError):
        canonical("integer", "4.2")


def test_overlap_moves_the_lower_bound_back():
    assert behind("timestamp", "2026-12-09T05:00:00Z", "10m") == "2026-12-09T04:50:00Z"
    assert behind("integer", "100", 5) == "95"
    assert behind("timestamp", "2026-12-09T05:00:00Z", None) == "2026-12-09T05:00:00Z"
    assert parse_duration("2h") == timedelta(hours=2)
    with pytest.raises(WindowError):
        parse_duration("ten minutes")


def test_comparison_is_by_value_not_text():
    assert is_after("integer", "10", "9")  # "10" < "9" as text
    assert is_after("timestamp", "2026-12-09T05:00:01Z", "2026-12-09T05:00:00.999999Z")


def test_watermark_filter_is_inclusive_at_both_ends():
    window = Window("ModifiedAt", "timestamp", "2026-12-09T04:50:00Z", "2026-12-09T06:00:00Z")
    assert odata_filter(window, v2=False) == "ModifiedAt ge 2026-12-09T04:50:00Z and ModifiedAt le 2026-12-09T06:00:00Z"
    assert odata_filter(window, v2=True) == (
        "ModifiedAt ge datetime'2026-12-09T04:50:00' and ModifiedAt le datetime'2026-12-09T06:00:00'"
    )


def test_range_filter_excludes_the_upper_bound_and_first_runs_have_no_lower_bound():
    assert odata_filter(Window("OrderID", "integer", "100", "200", upper_inclusive=False), False) == (
        "OrderID ge 100 and OrderID lt 200"
    )
    assert odata_filter(Window("OrderID", "integer", None, "200"), False) == "OrderID le 200"
