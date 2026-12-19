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


@pytest.mark.parametrize(
    ("text", "publication", "start", "days"),
    [
        ("từ đêm 16/7 đến rạng sáng 17/7", "2026-07-19", "2026-07-16", 2),
        ("từ đêm 16 đến ngày 18/7", "2026-07-21", "2026-07-16", 3),
        ("hai ngày 16 và 17/7", "2026-07-18", "2026-07-16", 2),
        ("Tối 1/8", "2026-08-02", "2026-08-01", 1),
        ("từ đêm 31/12 đến sáng 1/1", "2026-01-02", "2025-12-31", 2),
    ],
)
def test_recent_news_dates_keep_original_evidence(text, publication, start, days):
    from zoneinfo import ZoneInfo

    from flashflood_data.pipelines.flood_events.extractors.rules import news_time

    zone = "Asia/Ho_Chi_Minh"
    a, b, precision, raw = news_time(text, publication + "T09:00:00Z", zone)
    assert a.astimezone(ZoneInfo(zone)).date().isoformat() == start
    assert (b - a).days == days and raw == text
    assert precision == ("day" if days == 1 else "range")


@pytest.mark.parametrize(
    "text",
    [
        "Ngày 20/7, huy động lực lượng hỗ trợ sau mưa lũ.",
        "Tối 25/7, lũ xảy ra.",
        "Ngày 16/7 và ngày 18/7, lũ xảy ra.",
        "Ngày 31/6, lũ xảy ra.",
        "Ngày 1/5, lũ xảy ra.",
        "Lũ xảy ra tại Sơn La.",
    ],
)
def test_ambiguous_news_dates_stay_unknown(text):
    from flashflood_data.pipelines.flood_events.extractors.rules import news_time

    assert news_time(text, "2026-07-21T00:00:00Z", "Asia/Ho_Chi_Minh")[2] == "unknown"
