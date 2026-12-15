import json
from pathlib import Path
from runpy import run_path

import pytest

inventory = run_path(
    str(Path(__file__).resolve().parents[2] / "tools/calibration/inventory.py")
)
event_readiness = inventory["event_readiness"]


def event(**changes):
    return {
        "event_type": "flash_flood",
        "review_status": "accepted",
        "quality_status": "passed",
        "start_utc": "2025-07-26T14:00:00Z",
        "end_utc": "2025-07-26T16:00:00Z",
        "time_precision": "range",
        "precise_basins": 1,
        "source_count": 1,
        "complete_precise_targets": 2,
        **changes,
    }


def test_confirmed_flash_flood_with_evidence_and_coverage_can_enter_split_review():
    assert event_readiness(event(), max_event_hours=6) == []


def test_commune_only_or_missing_signals_are_not_holdout_labels():
    row = event(precise_basins=0, complete_precise_targets=0)
    assert event_readiness(row, max_event_hours=6) == [
        "NO_PRECISE_BASIN_LINK", "NO_COMPLETE_MATCHED_3H_TARGET",
    ]


def test_missing_end_for_range_and_bad_date_order_require_time_review():
    missing = event(end_utc=None)
    reversed_bounds = event(end_utc="2025-07-26T12:00:00Z")
    assert event_readiness(missing, max_event_hours=6) == ["TIME_TOO_COARSE"]
    assert event_readiness(reversed_bounds, max_event_hours=6) == ["TIME_TOO_COARSE"]


def test_river_flood_and_unverified_publication_are_independently_flagged():
    row = event(event_type="flood", review_status="needs_review", source_count=0)
    assert event_readiness(row, max_event_hours=6) == [
        "EVENT_TYPE_REVIEW", "EVENT_REVIEW_REQUIRED", "NO_SOURCE_URL",
    ]


def test_pdf_case_list_preserves_time_conversion_and_scopes_only_two_cases_for_weather():
    root = Path(__file__).resolve().parents[2]
    cases = inventory["read_review_cases"](root / "docs/calibration/son-la-vu-ba-thao-bui-xuan-viet-2023.csv")
    assert [(case["case_id"], case["event_time_utc"].isoformat()) for case in cases] == [
        ("vbt-bxv-2023-14", "2020-08-06T09:00:00+00:00"),
        ("vbt-bxv-2023-16", "2021-08-24T22:00:00+00:00"),
    ]


def test_silver_review_resolves_three_current_revisions_as_one_storm():
    root = Path(__file__).resolve().parents[2]
    path = root / "docs/calibration/son-la-silver-review-2025-07-26.json"
    manifest = inventory["load_silver_review"](path)
    (episode,) = manifest
    assert episode["storm_id"] == "son-la-2025-07-26-27"
    assert len(episode["events"]) == 3
    revisions = {(row["flood_event_id"], row["event_revision"]) for row in episode["events"]}
    assert len(revisions) == 3
    assert episode["first_target"].isoformat() == "2025-07-26T13:00:00+00:00"
    assert episode["last_target"].isoformat() == "2025-07-26T23:00:00+00:00"
    assert "split" not in episode


def test_source_audit_looks_up_legacy_historical_document_link():
    assert '$.original_fields["Link minh chứng"]' in inventory["_event_sql"]()


def test_silver_review_rejects_event_reused_in_second_storm(tmp_path):
    root = Path(__file__).resolve().parents[2]
    path = root / "docs/calibration/son-la-silver-review-2025-07-26.json"
    source = json.loads(path.read_text(encoding="utf-8"))
    source["episodes"].append({**source["episodes"][0], "storm_id": "duplicate-storm"})
    review = tmp_path / "review.json"
    review.write_text(json.dumps(source), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate or invalid Silver flood event identity"):
        inventory["load_silver_review"](review)
