import pytest
from pydantic import ValidationError
from shapely.geometry import LineString, Point, box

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


def test_far_pin_uses_nearest_eligible_part_within_the_pinned_area():
    index = PinIndex(
        [road("inner"), road("near_but_outside", 21.0041)],
        scope=box(104.004, 20.999, 104.009, 21.004),
    )
    hit = index.snap(MapPoint(longitude=104.005, latitude=21.0039))
    assert hit.snap_status == "snapped"
    assert hit.road_edge_id == "inner"
    assert hit.edge_fraction == pytest.approx(0.5, abs=0.001)
    assert 400 < hit.snap_distance_m < 450
    assert index.snap(MapPoint(longitude=104.003, latitude=21)).snap_status == "outside_aoi"


def test_map_request_uses_release_exclusions_and_does_not_change_cached_graph(monkeypatch):
    from datetime import UTC, datetime

    from flashflood_data.serving.routing.release import ReleaseRoadService, RoadStates
    from flashflood_data.serving.routing.terrain import RoadTerrain

    end = AccessPoint("preset", "a", 1)
    graph = Network([road()], [end])
    graph.pin_index = PinIndex(graph.roads.values(), scope=box(104, 20.99, 104.01, 21.01))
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
        service, "_route_data", lambda *args: (graph, {"preset": end}, terrain, None)
    )
    params = {
        "release_id": "test",
        "target_time": "2025-07-26T18:00:00Z",
        "destination": "preset",
        "origin": {"longitude": 104.005, "latitude": 21.004},
    }
    result = service.compare(params)
    assert result["routing_basis"] == "experimental"
    assert result["risk_aware"]["length_m"] == pytest.approx(500, abs=0.01)
    assert result["pins"]["origin"]["original_coordinates"] == (104.005, 21.004)
    assert result["pins"]["origin"]["coordinates"] == pytest.approx((104.005, 21), abs=0.00001)
    assert result["pins"]["origin"]["distance_m"] > 400
    assert result["pins"]["origin"]["connection_kind"] == "STRAIGHT_LINE"
    assert len(graph.outgoing) == 1
    states.exceptions[key] = {"field_status": "CONFIRMED_CLOSED"}
    result = service.compare(params)
    assert result["risk_aware"] is result["baseline"] is None
    params["destination"] = {"longitude": 104.6, "latitude": 21}
    unavailable = service.compare(params)
    assert unavailable["side"] == "destination"
    assert unavailable["reason"] == "outside_aoi"


def test_release_points_use_pinned_edges_without_loading_the_graph(monkeypatch):
    import json

    from flashflood_data.serving.routing.release import ACCESS, ROAD, ReleaseRoadService
    from flashflood_data.shared.routing_policy import EXPERIMENTAL_BASIN_EXCLUSION

    segment = road()
    snap = AccessPoint("settlement", "a", 0.4)
    common = {
        "road_edge_id": snap.edge_id, "edge_fraction": snap.fraction, "snap_status": "snapped",
        "source_feature_id": None, "position_method": None, "facility_type": None,
        "is_verified_evacuation_site": False,
    }
    access = [
        dict(common, access_point_id=snap.point_id, point_type="settlement", name="Xốp Cộp"),
        dict(common, access_point_id="hospital", point_type="facility", name="Bệnh viện"),
        dict(common, access_point_id="missing", point_type="settlement", name="Thiếu",
             road_edge_id="missing-edge"),
        dict(common, access_point_id="far", point_type="settlement", name="Bản xa",
             road_edge_id=None, snap_status="too_far", geometry_wkb=Point(104.005, 21.004).wkb, crs="EPSG:4326"),
    ]
    service = ReleaseRoadService(None, None, None)
    manifest = {
        "input_snapshot_refs": json.dumps([
            {"table_name": table, "iceberg_snapshot_id": snapshot}
            for table, snapshot in [(ACCESS, 17), (ROAD, 23)]
        ]),
        "road_version": "road-v2", "access_build_version": "access-v2", "routing_policy_id": "official",
    }
    queries = []

    def read(pin, expression, fields):
        queries.append((pin.table, pin.snapshot_id))
        if pin.table == ACCESS:
            return access
        assert pin.table == ROAD
        assert fields == ("road_edge_id", "geometry_wkb")
        assert "missing-edge" in str(expression)
        return [{"road_edge_id": segment.edge_id, "geometry_wkb": segment.geometry_wkb}]

    monkeypatch.setattr(service, "_read", read)
    monkeypatch.setattr(service, "network_for", lambda *args: pytest.fail("unexpected graph load"))
    points = service.selectable_points(manifest)
    assert [point["access_point_id"] for point in points] == ["far", snap.point_id]
    assert points[0]["coordinates"] == (104.005, 21.004)
    assert points[0]["automatic_snap"] is True
    assert points[1]["coordinates"] == Network([segment], [snap]).coordinates(snap)
    assert service.selectable_points(manifest) == points
    assert queries == [(ACCESS, 17), (ROAD, 23)]

    manifest["routing_policy_id"] = EXPERIMENTAL_BASIN_EXCLUSION
    experimental = service.selectable_points(manifest)
    assert {point["access_point_id"] for point in experimental} == {snap.point_id, "hospital", "far"}
    assert all(point["is_simulation_destination"] for point in experimental)
