import json
from datetime import UTC, datetime

import pytest
from shapely import LineString, box

from flashflood_data.pipelines.gold_impact.assessment import ASSESSMENT
from flashflood_data.pipelines.gold_impact.inputs import BASINS
from flashflood_data.serving.routing.exposure import basin_exposure
from flashflood_data.serving.routing.graph import AccessPoint, Network, Road, project_geometry
from flashflood_data.serving.routing.release import ReleaseRoadService, RoadStates
from flashflood_data.serving.routing.terrain import RoadTerrain
from flashflood_data.shared.routing_policy import EXPERIMENTAL_BASIN_EXCLUSION

TARGET = datetime(2025, 7, 26, 18, tzinfo=UTC)


@pytest.mark.parametrize("identical_routes", [False, True])
def test_release_route_can_cross_another_warning_basin_and_keeps_hard_exclusions(monkeypatch, identical_routes):
    start, east, north, destination = (104.008, 21.004), (104.012, 21.004), (104.008, 21.013), (104.022, 21.004)
    roads = [
        Road("east", "a", "e", 400, forward_seconds=100, geometry_wkb=LineString([start, east]).wkb),
        Road("north", "a", "n", 900, forward_seconds=10, geometry_wkb=LineString([start, north]).wkb),
        Road("end", "e", "b", 1000, forward_seconds=100, geometry_wkb=LineString([east, destination]).wkb),
        Road("north-end", "n", "b", 1800, forward_seconds=10,
             geometry_wkb=LineString([north, (104.022, 21.013), destination]).wkb),
        Road("closed", "a", "b", 100, forward_seconds=1, geometry_wkb=LineString([start, destination]).wkb),
        Road("unknown", "a", "b", 100, forward_seconds=1, geometry_wkb=LineString([start, destination]).wkb),
        Road("footprint", "a", "b", 100, forward_seconds=1, geometry_wkb=LineString([start, destination]).wkb),
        Road("reenter", "e", "b", 100, forward_seconds=1,
             geometry_wkb=LineString([east, (104.007, 21.007), destination]).wkb),
    ]
    if identical_routes:
        roads = [road for road in roads if road.edge_id in {"east", "end"}]
    points = {p.point_id: p for p in (AccessPoint("a", "east", 0), AccessPoint("b", "end", 1))}
    network = Network(roads, points.values())
    directions = {(road.edge_id, side) for road in roads for side in ("forward", "reverse")}
    basins_by_road = {"end": ["B"], "reenter": ["A", "B"]}
    exceptions = {
        (edge, side): {
            "contributing_basin_ids": basins_by_road.get(edge, ["A"]),
            "field_status": "CONFIRMED_CLOSED" if edge == "closed" else None,
            "hazard_flags": ["AVOID_BY_POLICY"],
            "reason_codes": ["VERIFIED_FOOTPRINT"] if edge == "footprint" else ["BASIN_AVOID_POLICY"],
        }
        for edge, side in directions if edge != "north-end"
    }
    covered = {key for key in directions if key[0] != "unknown"}
    states = RoadStates(tuple(directions), covered, exceptions)
    manifest = {
        "release_id": "test-release", "routing_policy_id": EXPERIMENTAL_BASIN_EXCLUSION,
        "input_snapshot_refs": json.dumps([
            {"table_name": ASSESSMENT, "iceberg_snapshot_id": 10},
            {"table_name": BASINS, "iceberg_snapshot_id": 20},
        ]),
        "assessment_set_ids": ["test-set"], "run_mode": "retrospective", "freshness_deadline": TARGET,
        "target_times": [TARGET],
        **{key: "v1" for key in (
            "basin_version", "road_version", "graph_version", "routing_aoi_version",
            "routing_profile_version", "access_build_version",
        )},
    }
    decisions = [{
        "assessment_id": basin, "basin_id": basin, "basin_version": "v1", "target_time": TARGET,
        "assessment_type": "CURRENT", "window_hours": 3, "priority_level": priority,
        "data_status": "OK", "quality_status": "passed", "calibration_status": "experimental",
        "threshold_version": "v1",
        "source_refs": {"classification": {"policy_id": "scs-cn-policy-a-v1", "input_data_status": "OK"}},
    } for basin, priority in (("A", "PRIORITY_REVIEW"), ("B", "MONITOR"), ("C", "NOT_FLAGGED"))]

    def read(pin, *args):
        if pin.table == ASSESSMENT:
            assert pin.snapshot_id == 10
            return decisions
        assert pin.table == BASINS and pin.snapshot_id == 20
        return [
            {"basin_id": "A", "crs": "EPSG:4326", "geometry_wkb": box(104, 21, 104.009, 21.01).wkb},
            {"basin_id": "B", "crs": "EPSG:4326", "geometry_wkb": box(104.014, 21, 104.018, 21.009).wkb},
        ]

    service = ReleaseRoadService(None, None, None)
    monkeypatch.setattr(service, "_load", lambda *args: (manifest, states))
    monkeypatch.setattr(service, "_manifest", lambda release_id: manifest)
    monkeypatch.setattr(service, "_read", read)
    terrain = RoadTerrain(read, None, "v1", None)
    monkeypatch.setattr(service, "_route_data", lambda *args: (network, points, terrain, None))

    request = {"release_id": "test-release", "target_time": TARGET, "origin": "a", "destination": "b"}
    output = service.compare(request)
    assert output["route_selection_policy"] == "minimize_basin_warning_distance_v1"
    assert output["risk_aware"]["edge_ids"] == ["east", "end"]
    assert output["risk_aware"]["priority_review_distance_m"] == pytest.approx(100, abs=1)
    assert output["risk_aware"]["warning_distance_m"] == pytest.approx(500, abs=1)
    assert output["risk_aware"]["travel_time_s"] == 200
    if identical_routes:
        baseline = output["baseline"]
        assert output["main_matches_baseline"] is True
        assert baseline["ordered_edge_refs"] == output["risk_aware"]["ordered_edge_refs"]
        assert baseline["warning_distance_m"] == pytest.approx(500, abs=1)
        assert baseline["priority_review_distance_m"] == pytest.approx(100, abs=1)
        strict = service.compare({**request, "policy_mode": "strict"})
        assert strict["status"] == "NO_VERIFIED_ROUTE"
        assert strict["excluded_baseline_segments"] == [
            {"road_edge_id": edge, "direction": "forward", "reasons": [
                {"target_time": TARGET.isoformat(), "code": "BASIN_WARNING", "basin_ids": [basin]},
            ]}
            for edge, basin in [("east", "A"), ("end", "B")]
        ]
        return
    assert output["alternative"] is None
    assert output["detour"]["edge_ids"] == ["east", "reenter"]
    assert output["main_matches_baseline"] is False
    assert output["detour"]["non_main_distance_m"] > 0
    assert output["detour"]["priority_review_distance_m"] > output["risk_aware"]["priority_review_distance_m"]
    assert "closed" not in output["baseline"]["edge_ids"]
    assert output["baseline"]["comparison_context"] == "baseline"

    strict = service.compare({**request, "policy_mode": "strict"})
    assert strict["status"] == "NO_VERIFIED_ROUTE"
    assert strict["baseline"]["edge_ids"] == output["baseline"]["edge_ids"]
    assert strict["excluded_baseline_segments"] == [
        {"road_edge_id": "footprint", "direction": "forward", "reasons": [
            {"target_time": TARGET.isoformat(), "code": "EXCLUDED_RISK", "basin_ids": ["A"]},
        ]},
    ]
    assert output["excluded_baseline_segments"] == []

    future = service.compare({**request, "lookahead_hours": 1})
    assert future["status"] == "NO_RELIABLE_ROUTE"
    assert future["lookahead_missing"] == ["2025-07-26T19:00:00+00:00"]
    assert future["risk_aware"] is None
    assert future["excluded_baseline_segments"] == []

    inbound = service.compare({**request, "origin": "b", "destination": "a"})
    assert inbound["status"] == "OK"
    assert inbound["risk_aware"]["edge_ids"] == ["end", "east"]
    assert inbound["risk_aware"]["warning_distance_m"] == pytest.approx(500, abs=1)

    page = service.states({key: value for key, value in request.items() if key not in {"origin", "destination"}})
    statuses = {row["road_edge_id"]: row for row in page["rows"]}
    assert statuses["end"]["routing_status"] == "BASIN_WARNING"
    assert not statuses["end"]["is_routing_excluded"]
    assert statuses["closed"]["is_routing_excluded"]
    assert statuses["footprint"]["is_routing_excluded"]
    assert statuses["unknown"]["is_routing_excluded"]


def test_exposure_counts_the_parts_of_an_edge_that_reenter_warning():
    line = LineString([(104.008, 21.002), (104.013, 21.003), (104.007, 21.006), (104.014, 21.009)])
    road = Road("cross-twice", "a", "b", 1500, forward_seconds=40, geometry_wkb=line.wkb)
    start, end = AccessPoint("a", road.edge_id, 0.02), AccessPoint("b", road.edge_id, 1)
    network = Network([road], [start, end])
    key = (road.edge_id, "forward")
    basins = {"A": ("MONITOR", project_geometry(box(104, 21, 104.009, 21.01)))}
    measure = basin_exposure({key: ("A",)}, basins)

    route = network.route(start, end, metric="time", arc_exposure=measure)
    assert route["edge_ids"] == ["cross-twice"]
    assert 0 < route["warning_distance_m"] < route["length_m"]
    assert route["priority_review_distance_m"] == 0


def test_route_prefers_no_warning_then_lower_warning_over_travel_time():
    line = LineString([(104.008, 21.003), (104.014, 21.003)])
    roads = [
        Road("priority", "a", "b", 600, forward_seconds=1, geometry_wkb=line.wkb),
        Road("monitor", "a", "b", 600, forward_seconds=2, geometry_wkb=line.wkb),
        Road("clear", "a", "b", 900, forward_seconds=120, geometry_wkb=line.wkb),
    ]
    start, end = AccessPoint("a", "clear", 0), AccessPoint("b", "clear", 1)
    network = Network(roads, [start, end])
    basins = {
        "A": ("PRIORITY_REVIEW", project_geometry(box(104.009, 21, 104.010, 21.01))),
        "B": ("MONITOR", project_geometry(box(104.009, 21, 104.013, 21.01))),
    }
    measure = basin_exposure({("priority", "forward"): ("A",), ("monitor", "forward"): ("B",)}, basins)

    clear = network.route(start, end, metric="time", arc_exposure=measure)
    assert clear["edge_ids"] == ["clear"]
    limited = network.route(start, end, metric="time", arc_exposure=measure, closed={("clear", "forward")})
    assert limited["edge_ids"] == ["monitor"]
    assert limited["warning_distance_m"] == pytest.approx(400, abs=1)


def test_simulated_road_cache_requires_matching_active_release(monkeypatch):
    sid = "sim-" + "b" * 32
    service = ReleaseRoadService(None, None, None)
    entry = {"release_id": "r", "simulation_id": sid, "run_mode": "simulation"}
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "true")
    monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "true")
    monkeypatch.setattr(service, "_manifest", lambda release_id: entry)
    service._check_scope(entry, sid)
    for other in (None, "sim-" + "c" * 32):
        with pytest.raises(ValueError):
            service._check_scope(entry, other)
    monkeypatch.setattr(service, "_manifest", lambda release_id: {})
    with pytest.raises(ValueError):
        service._check_scope(entry, sid)


def test_preview_uses_all_basins_and_excludes_closed_and_unknown():
    from flashflood_data.pipelines.gold_impact.road_policy import build_road_impacts
    from flashflood_data.serving.routing import release

    roads = [Road(edge, "a", "b", 20, 5, 5) for edge in ("shared", "closed", "unmapped")]
    context = [
        {"road":{"road_edge_id":edge,"measured_length_m":20,"uncovered_length_m":0,"has_uncovered_length":False},
         "basin_refs":[{"basin_id":"A"},{"basin_id":"B"}]} for edge in ("shared","closed")
    ]
    impact = build_road_impacts(
        release_id=None, target_time=TARGET, road_version="v1", vehicle_profile_id="car",
        roads=roads, road_context=context, graph_version="g", routing_policy_id=EXPERIMENTAL_BASIN_EXCLUSION,
        assessments=[{"basin_id":k,"priority_level":v,"data_status":"OK","routing_ready":True}
                     for k,v in [("A","NOT_FLAGGED"),("B","MONITOR")]],
        selected_evidence={("closed","forward"):{"status":"CLOSED","match_version":"m",
            "evidence_id":"e","valid_from":TARGET}},input_snapshots={"silver.road_status_evidence":1},
        avoid_levels=("MONITOR","PRIORITY_REVIEW"),
    )
    states = release.RoadStates.from_impact(impact)
    assert states.exceptions["shared","forward"]["contributing_basin_ids"] == ["A","B"]
    service = ReleaseRoadService(None, None, None)
    warnings, _ = service._route_warnings({}, states, TARGET, geometries={"B":("MONITOR", None)})
    assert warnings["shared","forward"] == ("B",)
    assert states.routing_status(("shared","forward"), warnings) == "BASIN_WARNING"
    assert states.routing_status(("closed","forward"), warnings) == "EXCLUDED_CONFIRMED_CLOSURE"
    assert states.routing_status(("unmapped","forward"), warnings) == "EXCLUDED_UNKNOWN"


def test_same_traversed_parts_have_the_same_exposure_with_or_without_routing_cost():
    from dataclasses import replace

    from flashflood_data.serving.routing.exposure import route_exposure

    road = Road("bridge", "a", "b", 1000, 100, 100, geometry_wkb=LineString(
        [(104.0, 21.0), (104.01, 21.0)]
    ).wkb)
    start = AccessPoint("start", road.edge_id, 0.25)
    end = AccessPoint("end", road.edge_id, 0.75)
    network = Network([road], (start, end))
    basins = {"a": ("PRIORITY_REVIEW", project_geometry(box(104.005, 20.99, 104.02, 21.01)))}
    keys = {(road.edge_id, direction) for direction in ("forward", "reverse")}
    calculate = route_exposure(network.roads, basins, keys)
    baseline = network.route(start, end, metric="distance")
    reverse = network.route(end, start, metric="distance")
    weighted = network.route(start, end, metric="time", arc_exposure=basin_exposure(
        {key: ("a",) for key in keys}, basins
    ))
    results = [calculate(route["ordered_edge_refs"]) for route in (baseline, reverse, weighted)]
    assert results[0] == results[1] == results[2]
    assert results[0]["priority_review_distance_m"] == pytest.approx(250, abs=1)
    assert results[0]["warning_distance_m"] == pytest.approx(250, abs=1)
    assert route_exposure(network.roads, None, keys)(baseline["ordered_edge_refs"])["warning_distance_m"] is None
    assert route_exposure(network.roads, {}, keys)(baseline["ordered_edge_refs"])["warning_distance_m"] == 0
    assert route_exposure(network.roads, basins, set())(baseline["ordered_edge_refs"])["exposure_status"] == "UNKNOWN"
    without_geometry = {road.edge_id: replace(road, geometry_wkb=None)}
    unknown = route_exposure(without_geometry, basins, keys)(baseline["ordered_edge_refs"])
    assert unknown["priority_review_distance_m"] is None
    assert unknown["exposure_reason"] == "ROAD_GEOMETRY_UNAVAILABLE"
