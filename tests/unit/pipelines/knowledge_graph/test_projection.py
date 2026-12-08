from datetime import UTC, datetime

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
