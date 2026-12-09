from datetime import UTC, datetime
from types import SimpleNamespace

from flashflood_data.pipelines.gold_impact.accessibility import build_accessibility
from flashflood_data.serving.routing.graph import Road


def _point(name, kind, edge, fraction, **fields):
    return {
        "access_point_id": name,
        "point_type": kind,
        "road_edge_id": edge,
        "edge_fraction": fraction,
        "snap_status": "snapped",
        **fields,
    }


def test_village_outside_hazard_has_detour_and_unknown_corridor_is_not_isolation():
    roads = [
        Road("origin", "v", "a", 3, 3, 3),
        Road("bridge", "a", "b", 2, 2, 2),
        Road("long1", "a", "c", 5, 5, 5),
        Road("long2", "c", "b", 5, 5, 5),
        Road("health", "b", "h", 3, 3, 3),
    ]
    points = [
        _point("village", "settlement", "origin", 0),
        _point("clinic", "facility", "health", 1, destination_group="healthcare"),
    ]
    arguments = {
        "release_id": "r",
        "target_time": datetime(2026, 7, 27, tzinfo=UTC),
        "vehicle_profile_id": "car",
        "roads": roads,
        "access_rows": points,
        "destination_groups": ("healthcare",),
        "comparison_metric": "travel_time_s",
        "access_build_version": "build",
        "input_snapshots": {},
    }
    impact = SimpleNamespace(
        closed_arcs={("bridge", "forward")}, avoid_arcs=set(), unknown_arcs=set(), multipliers={}
    )
    [row] = build_accessibility(**arguments, impact=impact)
    assert row["access_status"] == "DETOUR"
    assert row["baseline_travel_time_s"] == 8
    assert row["candidate_travel_time_s"] == 16

    impact.unknown_arcs.add(("long1", "forward"))
    [row] = build_accessibility(**arguments, impact=impact)
    assert row["access_status"] == "UNKNOWN_SCOPE"
    assert row["candidate_destination_id"] is None

    impact.closed_arcs.add(("long1", "forward"))
    [row] = build_accessibility(**arguments, impact=impact)
    assert row["access_status"] == "POTENTIAL_LOSS_OF_ACCESS"
