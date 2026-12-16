import pytest
from pydantic import ValidationError
from shapely.geometry import LineString

from flashflood_data.serving.routing.graph import AccessPoint, Network, Road
from flashflood_data.serving.routing.pins import PinIndex
from flashflood_data.shared.release_routing import MapPoint, ReleaseRouteRequest


def road(key="a", latitude=21.0):
    line = LineString([(104, latitude), (104.01, latitude)])
    return Road(key, "s", "t", 1000, 100, reverse_allowed=False, geometry_wkb=line.wkb)


def test_pin_overlay_preserves_other_stops_directions_and_base_graph():
    stop = AccessPoint("existing", "a", 0.5)
    graph = Network([road(), Road("b", "t", "u", 100)], [stop])
    a, b = AccessPoint("A", "a", 0.2), AccessPoint("B", "a", 0.8)
    local = graph.with_stops([a, b])
    assert local.route(a, b, metric="time")["length_m"] == pytest.approx(600)
    assert local.route(b, a, metric="distance") is None
    assert local.route(a, b, metric="time", closed={("a", "forward")}) is None
    assert local.route(a, stop, metric="time")["travel_time_s"] == pytest.approx(30)
    assert local.route(b, AccessPoint("end", "b", 1), metric="distance")[
        "length_m"
    ] == pytest.approx(300)
    assert local.distances_to([b])[0][local.node(a)] == pytest.approx(600)
    assert graph.node(a) not in graph.outgoing
    assert graph.route(stop, AccessPoint("end", "a", 1), metric="distance")["length_m"] == 500


def test_pin_location_bounds_nearest_and_ambiguous():
    pin = MapPoint(longitude=104.005, latitude=21.0001)
    index = PinIndex([road()])
    hit = index.snap(pin)
    assert hit.edge_fraction == pytest.approx(0.5, abs=0.001)
    assert 10 < hit.snap_distance_m < 12
    assert index.snap(MapPoint(longitude=104, latitude=22)).snap_status == "too_far"
    assert PinIndex([road(), road("b", 21.00001)]).snap(pin).snap_status == "ambiguous"
    with pytest.raises(ValidationError):
        MapPoint(longitude=104, latitude=91)
    req = ReleaseRouteRequest(
        release_id="test",
        target_time="2025-07-27T01:00:00+07:00",
        origin=pin,
        destination="existing",
    )
    assert req.model_dump(mode="json")["origin"] == {"longitude": 104.005, "latitude": 21.0001}


def test_map_request_uses_release_exclusions_and_does_not_change_cached_graph(monkeypatch):
    from datetime import UTC, datetime

    from flashflood_data.serving.routing.release import ReleaseRoadService, RoadStates
    from flashflood_data.serving.routing.terrain import RoadTerrain

    end = AccessPoint("preset", "a", 1)
    graph = Network([road()], [end])
    graph.pin_index = PinIndex(graph.roads.values())
    service = ReleaseRoadService(None, None, None)
    manifest = dict.fromkeys(
        (
            "road_version",
            "graph_version",
            "routing_aoi_version",
            "routing_profile_version",
            "access_build_version",
            "routing_policy_id",
        ),
        "test",
    )
    manifest.update(
        run_mode="retrospective", freshness_deadline=datetime.now(UTC), input_snapshot_refs="[]"
    )
    key = ("a", "forward")
    states = RoadStates((key,), {key}, {})
    monkeypatch.setattr(service, "_load", lambda *args: (manifest, states))
    monkeypatch.setattr(service, "_route_warnings", lambda *args: ({}, {}))
    terrain = RoadTerrain(None, None, "test", None)
    monkeypatch.setattr(
        service, "_route_data", lambda *args: (graph, {"preset": end}, terrain, None, [])
    )
    params = {
        "release_id": "test",
        "target_time": "2025-07-26T18:00:00Z",
        "destination": "preset",
        "origin": {"longitude": 104.005, "latitude": 21},
    }
    result = service.compare(params)
    assert result["routing_basis"] == "experimental"
    assert result["risk_aware"]["length_m"] == pytest.approx(500, abs=0.01)
    assert len(graph.outgoing) == 1
    states.exceptions[key] = {"field_status": "CONFIRMED_CLOSED"}
    result = service.compare(params)
    assert result["risk_aware"] is result["baseline"] is None
    params["destination"] = {"longitude": 104.6, "latitude": 21}
    assert service.compare(params)["side"] == "destination"
