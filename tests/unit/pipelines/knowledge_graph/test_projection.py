import json
from datetime import UTC, datetime
from types import SimpleNamespace

from shapely.geometry import LineString, box

from flashflood_data.pipelines.knowledge_graph.projection import project


def test_projection_keeps_both_basins_and_marks_uncovered_road_and_access():
    rows = {
        "dim_basin": [
            {"basin_id": key, "basin_version": "b1", "geometry_wkb": polygon.wkb, "crs": "EPSG:32648"}
            for key, polygon in [("1", box(0, 0, 10, 10)), ("2", box(10, 0, 20, 10))]
        ],
        "basin_edge": [{
            "basin_edge_id": "flow", "upstream_basin_id": "1", "downstream_basin_id": "2",
            "topology_version": "t1", "edge_status": "internal",
        }],
        "dim_road_edge": [{
            "road_edge_id": "r", "road_version": "r1", "crs": "EPSG:32648",
            "geometry_wkb": LineString([(0, 5), (25, 5)]).wkb,
        }],
        "road_basin": [
            {"road_edge_id": "r", "basin_id": key, "geometry_processing_version": "rp",
             "length_inside_m": 10.0}
            for key in ("1", "2")
        ],
        "road_access_point": [{
            "access_point_id": "unmatched", "source_feature_id": "village", "source_version": "v1",
            "access_build_version": "p1", "point_type": "settlement", "snap_status": "too_far",
        }],
    }
    pins = {f"silver.{name}": index for index, name in enumerate(rows, 1)}
    created_at = datetime(2026, 1, 1, tzinfo=UTC)
    result = project(rows, pins, created_at)
    streamed = project(
        {key: value for key, value in rows.items() if key not in {"dim_road_edge", "road_basin"}}, pins,
        created_at, road_rows=iter(rows["dim_road_edge"]), road_version="r1",
        road_mappings=lambda: iter(rows["road_basin"]),
    )
    assert {row["node_id"]: row for row in streamed.iter_nodes()} == result.nodes
    for edge, evidence in streamed.road_relationships:
        assert edge == result.edges[edge["edge_id"]]
        assert evidence == result.evidence[evidence["evidence_id"]]
    assert streamed.coverage == result.coverage

    assert sum(edge["predicate"] == "INTERSECTS" for edge in result.edges.values()) == 2
    assert any(edge["predicate"] == "FLOWS_TO" for edge in result.edges.values())
    assert not any(edge["predicate"] == "SNAPPED_TO" for edge in result.edges.values())
    road = next(node for node in result.nodes.values() if node["node_type"] == "RoadEdgeNode")
    assert road["has_uncovered_length"] and road["uncovered_length_m"] == 5.0
    assert result.coverage["coverage_gaps"]["access_unsnapped"] == 1


def test_graph_pins_terrain_used_as_input_to_selected_travel_profile(monkeypatch):
    from flashflood_data.pipelines.knowledge_graph import runtime
    from flashflood_data.shared.spark.models import PinnedSnapshot

    terrain = "silver.road_edge_terrain"
    travel = "silver.road_edge_travel_profile"
    metadata = {
        "silver_road_network": {
            "basin_version": "basin-v1", "road_version": "road-v1", "routing_aoi_version": "aoi-v1",
        },
        "silver_river_crossings": {
            "basin_version": "basin-v1", "routing_aoi_version": "aoi-v1", "river_version": "river-v1",
        },
        "silver_road_access_points": {"routing_aoi_version": "aoi-v1", "access_build_version": "a1"},
        "silver_road_routing_profile": {"routing_profile_version": "travel-v1"},
    }

    def audited(_catalog, job, required, *, road_version):
        snapshot_ids = {(travel, "output"): 41, (terrain, "input"): 57}
        refs = {key: PinnedSnapshot(key[0], snapshot_ids.get(key, 10)) for key in required}
        return {}, metadata.get(job, {}), refs

    monkeypatch.setattr(runtime, "latest_audited_build", audited)
    monkeypatch.setattr(runtime, "table", lambda _catalog, _name: SimpleNamespace(
        snapshot_by_id=lambda _snapshot: SimpleNamespace(timestamp_ms=1767225600000),
    ))
    graph = runtime.GraphRuntime(None, None)
    rows = {
        "dim_basin": [{"basin_id": "4121027490"}],
        "basin_edge": [{"topology_version": "topology-v1"}],
        "dim_river_reach": [{"river_reach_id": "1"}],
    }
    monkeypatch.setattr(graph, "_read", lambda _pins, name, **_filters: rows[name])

    plan = graph.plan()
    assert plan["routing_profile_version"] == "travel-v1"
    pins = json.loads(plan["input_snapshot_refs"])
    assert pins[travel] == 41
    assert pins[terrain] == 57


def test_supplement_access_node_does_not_imply_a_verified_facility():
    rows = {
        "road_access_point": [{
            "access_point_id": "candidate", "source_feature_id": "osm/way/10", "source_version": "catalog",
            "access_build_version": "p2", "point_type": "facility", "snap_status": "ambiguous",
            "is_verified_evacuation_site": False,
        }],
    }
    result = project(rows, {"silver.road_access_point": 3}, datetime(2026, 1, 1, tzinfo=UTC))
    assert result.coverage["node_types"] == {"AccessPointNode": 1}
    assert result.gaps["missing_endpoint_has_access_point"] == 0
