from datetime import UTC, datetime, timedelta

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
    }
    reports = [
        evidence,
        {
            **evidence,
            "status": "OPEN",
            "evidence_id": "open",
            "valid_from": now,
            "available_at": now,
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
            {"basin_id": "A", "data_status": "OK", "priority_level": "NOT_FLAGGED"},
            {"basin_id": "B", "data_status": "OK", "priority_level": "PRIORITY_REVIEW"},
        ],
        selected_evidence=selected,
        graph_version="g",
        input_snapshots={},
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
