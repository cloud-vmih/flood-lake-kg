import json
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.gold_impact.road_policy import (
    build_road_impacts,
    select_road_evidence,
)
from flashflood_data.serving.routing.graph import Road


def test_multi_basin_avoidance_survives_open_and_retains_unknown_directions():
    now = datetime(2026, 7, 27, 8, tzinfo=UTC)
    previous = now - timedelta(hours=1)
    evidence = {
        "road_version": "v",
        "road_edge_id": "bridge",
        "direction": "forward",
        "status": "CLOSED",
        "review_status": "matched",
        "valid_from": previous,
        "valid_to": now + timedelta(hours=1),
        "available_at": previous,
        "evidence_id": "closed",
        "match_version": "road-match-v1",
    }
    reports = [
        evidence,
        {
            **evidence,
            "status": "OPEN",
            "evidence_id": "open",
            "valid_from": now,
            "available_at": now,
            "travel_time_multiplier": 1.5,
        },
        {**evidence, "direction": "reverse", "available_at": now + timedelta(minutes=1)},
        {**evidence, "direction": "reverse", "road_version": "other"},
        {**evidence, "direction": "reverse", "valid_to": now},
    ]
    selected = select_road_evidence(
        reports,
        road_version="v",
        vehicle_profile_id="car",
        as_of=now,
        road_status_time=now,
    )
    assert {key: row["evidence_id"] for key, row in selected.items()} == {
        ("bridge", "forward"): "open"
    }
    impacts = build_road_impacts(
        release_id="r",
        target_time=now,
        road_version="v",
        vehicle_profile_id="car",
        roads=[Road("bridge", "a", "b", 20), Road("unknown", "b", "c", 10, reverse_allowed=False)],
        road_context=[
            {
                "road": {
                    "road_edge_id": "bridge",
                    "has_uncovered_length": False,
                    "measured_length_m": 20,
                    "uncovered_length_m": 0,
                },
                "basin_refs": [
                    {"basin_id": "A", "edge_id": "kg-a"},
                    {"basin_id": "B", "edge_id": "kg-b"},
                ],
            }
        ],
        assessments=[
            {"basin_id": "A", "data_status": "OK", "priority_level": "NOT_FLAGGED",
             "routing_ready": True},
            {"basin_id": "B", "data_status": "OK", "priority_level": "PRIORITY_REVIEW",
             "routing_ready": True},
        ],
        selected_evidence=selected,
        graph_version="g",
        input_snapshots={"silver.road_status_evidence": 42},
        routing_policy_id="policy",
        avoid_levels=("PRIORITY_REVIEW",),
    )
    assert impacts.closed_arcs == set()
    assert impacts.avoid_arcs == {("bridge", "forward"), ("bridge", "reverse")}
    assert impacts.unknown_arcs == {("unknown", "forward")}
    assert len(impacts.graph_keys) == 3
    row = next(
        item
        for item in impacts.rows
        if item["road_edge_id"] == "bridge" and item["direction"] == "forward"
    )
    assert row["field_status"] == "OPEN"
    assert row["contributing_basin_ids"] == ["A", "B"]
    assert row["closure_evidence_ids"] == []
    assert impacts.multipliers == {("bridge", "forward"): 1.5}
    assert row["evidence_refs"][-1] == {
        "kind": "iceberg_row",
        "entity_id": "open",
        "role": "ROAD_FIELD_STATUS",
        "table_name": "silver.road_status_evidence",
        "iceberg_snapshot_id": 42,
        "match_version": "road-match-v1",
        "travel_time_multiplier": 1.5,
    }


@pytest.mark.parametrize(("priority", "status", "validation", "experimental", "flags", "covered"), [
    ("NOT_FLAGGED", "OK", "validated", False, [], True),
    ("MONITOR", "OK", "validated", False, ["AVOID_BY_POLICY", "POTENTIAL_EXPOSURE"], True),
    ("MONITOR", "PARTIAL", "validated", False, ["POTENTIAL_EXPOSURE", "UNKNOWN"], False),
    ("NOT_FLAGGED", "PARTIAL", "validated", False, ["UNKNOWN"], False),
    ("PRIORITY_REVIEW", "OK", "experimental", False, ["POTENTIAL_EXPOSURE", "UNKNOWN"], False),
    ("NOT_FLAGGED", "OK", "experimental", True, [], True),
    ("MONITOR", "OK", "experimental", True, ["AVOID_BY_POLICY", "POTENTIAL_EXPOSURE"], True),
    ("MONITOR", "PARTIAL", "experimental", True, ["POTENTIAL_EXPOSURE", "UNKNOWN"], False),
    ("MONITOR", "OK", "uncalibrated", True, ["UNKNOWN"], False),
])
def test_common_assessment_contract_controls_directed_road_eligibility(
    priority, status, validation, experimental, flags, covered,
):
    from flashflood_data.pipelines.gold_impact.assessment import current_assessment

    now = datetime(2026, 7, 27, 8, tzinfo=UTC)
    projected = current_assessment({
        "assessment_id": "candidate", "basin_id": "A", "basin_version": "basins",
        "assessment_type": "CURRENT", "window_hours": 3, "target_time": now,
        "priority_level": priority, "data_status": status, "quality_status": "passed",
        "calibration_status": validation, "threshold_version": "accepted-test-thresholds",
        "source_refs": json.dumps({"classification": {
            "policy_id": "scs-cn-policy-a-v1", "input_data_status": status,
        }}),
    }, allow_experimental_routing=experimental)
    impacts = build_road_impacts(
        release_id="r", target_time=now, road_version="v", vehicle_profile_id="car",
        roads=[Road("bridge", "a", "b", 20, reverse_allowed=False)],
        road_context=[{"road": {"road_edge_id": "bridge", "has_uncovered_length": False,
                                "measured_length_m": 20, "uncovered_length_m": 0},
                       "basin_refs": [{"basin_id": "A", "edge_id": "kg-a"}]}],
        assessments=[projected], selected_evidence={}, graph_version="g", input_snapshots={},
        routing_policy_id="strict_basin_exclusion_v1", avoid_levels=("MONITOR", "PRIORITY_REVIEW"),
    )
    assert bool(impacts.covered_keys) is covered
    assert (impacts.rows[0]["hazard_flags"] if impacts.rows else []) == flags
