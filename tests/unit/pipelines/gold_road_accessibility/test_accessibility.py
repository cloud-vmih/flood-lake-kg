from datetime import UTC, datetime, timedelta

import pytest
from shapely.geometry import LineString

from flashflood_data.pipelines.gold_road_accessibility.scenario import (
    build_conditions,
    evaluate_accessibility,
)
from flashflood_data.serving.routing.graph import AccessPoint, Network, Road
from flashflood_data.serving.routing.terrain import RoadTerrain, less_steep_route, summarize_surface


def test_directional_snap_and_travel_optimization():
    road = Road("oneway", "a", "b", 1000, forward_seconds=100, reverse_allowed=False)
    start, end = AccessPoint("start", "oneway", 0.25), AccessPoint("end", "oneway", 0.75)
    net = Network([road], [start, end])
    assert net.route(start, end, metric="time")["travel_time_s"] == 50
    assert net.route(end, start, metric="distance") is None


def test_map_pins_use_the_same_snapped_coordinates_as_the_route():
    geometry = LineString([(104.65, 21.203), (104.651, 21.204), (104.653, 21.205)]).wkb
    road = Road("road", "a", "b", 500, geometry_wkb=geometry)
    origin, destination = AccessPoint("origin", "road", 0.2), AccessPoint("destination", "road", 0.8)
    network = Network([road], [origin, destination])
    coordinates = network.route(origin, destination, metric="distance")["geometry"]["coordinates"]
    assert network.coordinates(origin) == pytest.approx(coordinates[0][0])
    assert network.coordinates(destination) == pytest.approx(coordinates[-1][-1])
    assert network.coordinates(AccessPoint("missing", None, None)) is None


def test_ranked_partial_arc_keeps_only_road_travel_multiplier_in_eta():
    road = Road("hill", "a", "b", 1000, forward_seconds=100)
    start, end = AccessPoint("start", "hill", 0.25), AccessPoint("end", "hill", 0.75)
    result = Network([road], [start, end]).route(
        start, end, metric="time",
        penalties={("hill", "forward"): 4}, travel_multipliers={("hill", "forward"): 2},
        arc_cost=lambda arc, cost: cost + arc.distance * 0.10,
    )
    assert result["travel_time_s"] == 100
    assert result["cost"] == 250


def _terrain(*edges):
    rows = [{
        "road_edge_id": edge, "dem_coverage_fraction": coverage, "mountain_fraction": None,
        "mountain_coverage_fraction": 0, "forward_uphill_grade_p95_pct": forward,
        "reverse_uphill_grade_p95_pct": reverse,
    } for edge, coverage, forward, reverse in edges]
    return RoadTerrain(lambda *args, **kwargs: rows, object(), "road-v1", "terrain-v1")


def test_characteristics_use_traversed_length_and_grade_in_the_travel_direction():
    start = AccessPoint("start", "untagged", 0.25)
    end = AccessPoint("end", "paved", 0.5)
    network = Network([
        Road("paved", "a", "b", 1000, surface="asphalt"),
        Road("untagged", "b", "c", 2000),
    ], [start, end])
    route = network.route(start, end, metric="distance")
    terrain = _terrain(("paved", 0.9, 16, 9), ("untagged", 0.6, 20, 30))
    assert terrain.summarize(route)["max_uphill_grade_p95_pct"] == 9
    assert terrain.summarize(route)["steep_length_m"] == 500
    assert terrain.summarize(route)["grade_unknown_length_m"] == pytest.approx(550)
    assert summarize_surface(route, network.roads) == {
        "length_m_by_surface": {"asphalt": 500}, "unknown_length_m": 500,
    }


@pytest.mark.parametrize(("fraction", "steep_m", "has_alternative"), [(0.25, 1500, True), (0.75, 500, False)])
def test_alternative_uses_only_the_traversed_portion_and_direction(fraction, steep_m, has_alternative):
    roads = [
        Road("hill", "a", "b", 2000, forward_seconds=240, reverse_seconds=240),
        Road("flat", "a", "b", 3000, forward_seconds=150),
    ]
    start, end = AccessPoint("start", "hill", fraction), AccessPoint("end", "hill", 1)
    network = Network(roads, [start, end])
    terrain = _terrain(("hill", 1, 12, 0), ("flat", 1, 1, None))
    main = network.route(start, end, metric="time")
    alternative, reason = less_steep_route(
        network, start, end, main, terrain, closed=(), penalties={}, travel_multipliers={},
    )
    assert terrain.summarize(main)["steep_length_m"] == steep_m
    if has_alternative:
        assert alternative["edge_ids"] == ["hill", "flat"]
        assert alternative["ordered_edge_refs"][0]["direction"] == "reverse"
        assert alternative["travel_time_s"] == 210
        assert terrain.summarize(alternative)["steep_length_m"] == 0
    else:
        assert alternative is None
        assert reason == "NO_DISTINCT_ALTERNATIVE"


@pytest.mark.parametrize(("seconds", "coverage", "grade", "reason"), [
    (100, 1.0, None, "INSUFFICIENT_TERRAIN_COVERAGE"),
    (100, 0.7, 0, "INSUFFICIENT_TERRAIN_COVERAGE"),
    (1000, 1.0, 0, "NO_MEASURABLE_IMPROVEMENT"),
    (100, 1.0, 0, None),
])
def test_alternative_rejects_unknown_grade_and_oversized_detours(seconds, coverage, grade, reason):
    roads = [
        Road("hill", "a", "b", 5000, forward_seconds=50),
        Road("detour", "a", "b", 6000, forward_seconds=seconds),
    ]
    start, end = AccessPoint("start", "hill", 0), AccessPoint("end", "hill", 1)
    network = Network(roads, [start, end])
    terrain = _terrain(("hill", 1, 12, None), ("detour", coverage, grade, None))
    alternative, actual_reason = less_steep_route(
        network, start, end, network.route(start, end, metric="time"), terrain,
        closed=(), penalties={}, travel_multipliers={},
    )
    assert actual_reason == reason
    if reason is None:
        assert alternative["edge_ids"] == ["detour"]
        assert alternative["travel_time_s"] == 100
    else:
        assert alternative is None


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
