from datetime import UTC, datetime, timedelta

from flashflood_data.pipelines.gold_road_accessibility.scenario import (
    build_conditions,
    evaluate_accessibility,
)
from flashflood_data.serving.routing.graph import AccessPoint, Network, Road


def test_directional_snap_and_travel_optimization():
    road = Road("oneway", "a", "b", 1000, forward_seconds=100, reverse_allowed=False)
    start, end = AccessPoint("start", "oneway", 0.25), AccessPoint("end", "oneway", 0.75)
    net = Network([road], [start, end])
    assert net.route(start, end, metric="time")["travel_time_s"] == 50
    assert net.route(end, start, metric="distance") is None


def test_short_fast_and_avoid_closed_are_separate():
    roads = [
        Road("short", "a", "b", 100, forward_seconds=80, reverse_seconds=80),
        Road("fast1", "a", "c", 80, forward_seconds=20, reverse_seconds=20),
        Road("fast2", "c", "b", 80, forward_seconds=20, reverse_seconds=20),
    ]
    start, end = AccessPoint("start", "short", 0), AccessPoint("end", "short", 1)
    result = Network(roads, [start, end]).compare(start, end, closed={("fast1", "forward")})
    assert result["shortest"]["edge_ids"] == ["short"]
    assert result["fastest"]["edge_ids"] == ["fast1", "fast2"]
    assert result["risk_aware"]["edge_ids"] == ["short"]


def test_future_status_is_ineligible_and_closures_apply_to_the_right_direction():
    at = datetime(2026, 7, 27, 1, tzinfo=UTC)
    base = {"road_edge_id": "bridge", "review_status": "matched", "status": "CLOSED",
            "valid_from": at, "valid_to": at + timedelta(hours=2)}
    eligible = {**base, "direction": "forward", "evidence_id": "seen", "available_at": at}
    future = {**base, "direction": "reverse", "evidence_id": "future",
              "available_at": at + timedelta(minutes=1)}
    conditions = build_conditions([eligible, future], as_of=at, target=at, vehicle="car")
    assert conditions[("bridge", "forward")].state == "closed_confirmed"
    assert ("bridge", "reverse") not in conditions


def test_removing_two_crossings_loses_access_and_gateway_preserves_uncertainty():
    roads = [
        Road("origin", "v", "a", 20),
        Road("bridge", "a", "b", 10),
        Road("ford", "a", "b", 25),
        Road("target", "b", "h", 20),
        Road("edge_scope", "a", "out", 30),
    ]
    origin = AccessPoint("village", "origin", 0)
    dest = AccessPoint("health", "target", 1)
    outlet = AccessPoint("gateway", "edge_scope", 1)
    net = Network(roads, [origin, dest, outlet])
    closed_a = {("bridge", d) for d in ("forward", "reverse")}
    closed_ab = closed_a | {("ford", d) for d in ("forward", "reverse")}
    assert evaluate_accessibility(net, [origin], {"healthcare": [dest]}, [], closed_a)[0]["access_status"] == "detour"
    assert evaluate_accessibility(net, [origin], {"healthcare": [dest]}, [], closed_ab)[0]["access_status"] == "isolated_in_scenario"
    assert evaluate_accessibility(net, [origin], {"healthcare": [dest]}, [outlet], closed_ab)[0]["access_status"] == "unknown"
