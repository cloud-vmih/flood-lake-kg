"""Adoption candidates preserve temporal uncertainty and multi-place evidence."""

import json

import pytest

from flashflood_data.pipelines.flood_events.historical_review import (
    attach_source_reviews,
    review_historical_places,
)


def source(place="xã A", date="12/8/2024", district="Huyện Một"):
    return {
        "source_record_id": "1",
        "event_text": "Lũ đã xảy ra.",
        "source_valid_time": date,
        "original_fields_json": json.dumps(
            {"Xã/Địa điểm cụ thể": place, "Huyện/Khu vực huyện": district}
        ),
    }


def admin(identity="old-a", name="A", district="Huyện Một"):
    return {
        "admin_id": identity,
        "name": name,
        "district": district,
        "source_id": "historical",
        "valid_from": None,
        "valid_to": "2025-06-30",
    }


def test_historical_homonyms_use_district_without_approving_temporal_validity():
    result = review_historical_places(
        [source()], historical_admin=[admin(), admin("other-a", district="Huyện Hai")]
    )[0]
    assert [c["admin_id"] for c in result["candidates"]] == ["old-a"]
    assert result["review_reasons"] == ["admin_valid_from_unverified"]
    assert result["approved_admin_id"] is None and result["status"] == "needs_review"


def test_multiple_places_keep_every_candidate_instead_of_choosing_longest_name():
    result = review_historical_places(
        [source(place="xã A và xã Bình Minh")],
        historical_admin=[admin(), admin("old-b", "Bình Minh")],
    )[0]
    assert len(result["candidates"]) == 2
    assert "multiple_commune_candidates" in result["review_reasons"]


def test_cross_reform_range_and_unknown_date_do_not_select_an_admin_period():
    for date in ("30/6-1/7/2025", "không rõ"):
        result = review_historical_places(
            [source(date=date)], historical_admin=[admin()], current_admin=[admin("new-a")]
        )[0]
        assert result["candidates"] == []
        assert "event_time_requires_review" in result["review_reasons"]


def test_current_date_uses_current_candidates_and_footer_stays_a_source_row():
    row = source(date="1/7/2025", district="")
    current = {**admin("current-a"), "valid_from": "2025-07-01"}
    event, footer = review_historical_places(
        [row, {**row, "event_text": None}], historical_admin=[admin()], current_admin=[current]
    )
    assert [c["admin_id"] for c in event["candidates"]] == ["current-a"]
    assert footer["record_kind"] == "non_event_row" and footer["candidates"] == []


def test_old_district_area_is_not_the_same_as_a_current_commune_with_the_same_name():
    row = source(
        place="các suối tại khu vực Thuận Châu",
        date="17/7/2026",
        district="Thuận Châu (khu vực huyện cũ)",
    )
    candidate = {
        **admin("current-thuan-chau", name="Xã Thuận Châu", district=""),
        "valid_from": "2025-07-01",
    }
    result = review_historical_places([row], current_admin=[candidate])[0]
    assert result["candidates"] == []
    assert "source_place_broader_than_commune" in result["review_reasons"]


def test_explicit_current_commune_can_coexist_with_a_broader_area_reference():
    row = source(place="khu vực Nậm Păm (cũ), xã Ngọc Chiến", date="17/7/2026", district="")
    candidates = [
        {**admin("current-a", name="Ngọc Chiến", district=""), "valid_from": "2025-07-01"},
        {**admin("current-b", name="Nậm Păm", district=""), "valid_from": "2025-07-01"},
    ]
    result = review_historical_places([row], current_admin=candidates)[0]
    assert [c["admin_id"] for c in result["candidates"]] == ["current-a"]


def test_source_review_binds_to_workbook_and_does_not_approve_admin_geometry():
    records = review_historical_places([source()], historical_admin=[admin()])
    review = {
        "mode": "source_review_only",
        "workbook_sha256": "original-bytes",
        "sources": {"s1": {"url": "https://example.org/article", "status": "primary_checked"}},
        "records": [
            {
                "source_record_id": "1",
                "source_refs": ["s1"],
                "status": "district_only",
                "notes": "The source does not name a commune.",
            }
        ],
    }
    result = attach_source_reviews(records, review, workbook_checksum="original-bytes")
    assert result[0]["source_review"]["status"] == "district_only"
    assert result[0]["status"] == "needs_review" and result[0]["approved_admin_id"] is None
    with pytest.raises(ValueError, match="checksum"):
        attach_source_reviews(records, review, workbook_checksum="changed-bytes")
    for change, message in (
        ({"approved_admin_id": "old-a"}, "approve"),
        ({"source_refs": ["missing"]}, "unknown"),
    ):
        altered = {**review, "records": [{**review["records"][0], **change}]}
        with pytest.raises(ValueError, match=message):
            attach_source_reviews(records, altered, workbook_checksum="original-bytes")
    with pytest.raises(ValueError, match="exactly once"):
        attach_source_reviews(
            records, {**review, "records": []}, workbook_checksum="original-bytes"
        )
