"""Explicit event dates are normalized; a missing year stays unknown."""

import pytest

from flashflood_data.pipelines.flood_events.extractors.rules import normalize_time


@pytest.mark.parametrize(
    "text", ["Ngày 12 tháng 8 năm 2026", "12.8.2026", "2026-08-12", "12/8/2026"]
)
def test_explicit_formats_preserve_raw_evidence_and_local_calendar_day(text):
    start, end, precision, raw = normalize_time(text)
    assert start.isoformat() == "2026-08-11T17:00:00+00:00"
    assert (end - start).days == 1 and precision == "day" and raw in text


def test_equivalent_dates_in_different_formats_are_one_date():
    assert normalize_time("ngày 12 tháng 8 năm 2026 (12/8/2026)")[2] == "day"


def test_distinct_dates_do_not_silently_prefer_iso_or_numeric():
    assert normalize_time("2026-08-12 và 13/8/2026")[2] == "unknown"


def test_partial_event_date_is_kept_without_inventing_a_year():
    start, end, precision, raw = normalize_time("Sáng ngày 7/8, lũ xảy ra tại xã A.")
    assert start is end is None and precision == "unknown" and "7/8" in raw


def test_money_ranges_are_not_partial_event_dates():
    assert normalize_time("Thiệt hại 5-10 tỷ đồng.")[3] is None
