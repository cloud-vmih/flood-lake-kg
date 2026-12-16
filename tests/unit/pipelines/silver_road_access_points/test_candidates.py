import json

import pyarrow as pa
from shapely.geometry import LineString, Point

from flashflood_data.pipelines.silver_road_access_points import candidates, reader
from flashflood_data.pipelines.silver_road_access_points.snap import RoadCandidate, SnapIndex

CONFIG = {
    "metric_crs": reader.WGS84,
    "max_distance_m": 100,
    "candidate_highway_classes": ["primary", "service"],
    "explicit_entry_highway_classes": ["motorway"],
    "vehicle_osm_key": "motorcar",
    "disallowed_access": ["no", "private"],
}


def _edge(edge_id, start, end, line, *, way_id=1, kind="primary"):
    return {
        "road_edge_id": edge_id,
        "from_node_id": start,
        "to_node_id": end,
        "osm_way_id": way_id,
        "geometry_wkb": LineString(line).wkb,
        "crs": reader.WGS84,
        "highway_class": kind,
        "osm_layer": None,
        "bridge": False,
        "tunnel": False,
    }


def test_streamed_candidates_preserve_snap_results_and_far_boundary():
    # Scaled coordinates in a common CRS keep the test independent of PROJ data.
    source = Point(0, 0)
    entrance = Point(10, 0)
    point = reader.AccessPoint("settlement", "id", "v1", source, "source_point", entrance=entrance)
    road = _edge("main", "a", "b", [(12, -2), (12, 2)])
    far = _edge("z-last", "out", "inside", [(500, 0), (601, 0)], kind="motorway")
    smaller = _edge("a-first", "inside", "out", [(601, 0), (500, 0)], kind="track")
    batch = pa.RecordBatch.from_pylist([far, road])
    second = pa.RecordBatch.from_pylist([smaller], schema=batch.schema)
    nearby, anchors, inspected = candidates.collect_candidates(
        iter([batch, second]),
        [point],
        {"out": (Point(500, 0), "raw")},
        CONFIG,
    )
    assert inspected == 3
    assert anchors == {"out": ("a-first", 1.0)}
    assert [edge["road_edge_id"] for edge, _ in nearby] == ["main"]
    full = SnapIndex([RoadCandidate("main", LineString([(12, -2), (12, 2)]))])
    filtered = SnapIndex(candidates.road_candidates(nearby, set(), CONFIG))
    assert filtered.snap(source, entrance=entrance) == full.snap(source, entrance=entrance)
    assert not list(candidates.road_candidates(nearby, {"1"}, CONFIG))


def test_stream_of_osm_tags_only_marks_matching_access_denials(monkeypatch):
    batch = pa.RecordBatch.from_pylist(
        [
            {"osm_id": "1", "tags_json": json.dumps({"access": "no", "motorcar": "yes"})},
            {"osm_id": "2", "tags_json": json.dumps({"access": "yes", "motor_vehicle": "private"})},
            {"osm_id": "3", "tags_json": json.dumps({"access": "no"})},
        ]
    )
    monkeypatch.setattr(reader, "pinned_rows", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(reader, "scan_batches", lambda _scan: iter([batch]))
    assert candidates.disallowed_ways(None, None, "object", {"1", "2"}, CONFIG) == {"2"}
