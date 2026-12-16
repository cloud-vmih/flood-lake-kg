"""Stream a pinned graph, retaining edges within reach of surveyed points."""

import json
from collections.abc import Iterable

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.expressions import And, EqualTo, In
from shapely import STRtree, from_wkb

from flashflood_data.pipelines.silver_road_access_points import reader
from flashflood_data.pipelines.silver_road_access_points.snap import RoadCandidate

EDGE_FIELDS = (
    "road_edge_id",
    "from_node_id",
    "to_node_id",
    "osm_way_id",
    "geometry_wkb",
    "crs",
    "highway_class",
    "osm_layer",
    "bridge",
    "tunnel",
)
NODE_FIELDS = ("road_node_id", "source_object_id", "geometry_wkb", "crs")
_ANCHOR_FIELDS = ("road_edge_id", "from_node_id", "to_node_id")
_OSM_POINT_FIELDS = (
    "object_id",
    "osm_type",
    "osm_id",
    "tags_json",
    "geometry_wkb",
    "crs",
    "parser_version",
)


def _osm_filter(object_id):
    return And(EqualTo("object_id", object_id), In("quality_status", ("passed", "warning")))


def legacy_settlement_points(catalog, pin, object_id):
    scan = reader.pinned_rows(
        catalog,
        pin,
        row_filter=_osm_filter(object_id),
        selected_fields=_OSM_POINT_FIELDS,
    )
    for batch in reader.scan_batches(scan):
        likely_points = batch.filter(pc.match_substring(batch["tags_json"], '"place"'))
        yield from reader.settlement_points(likely_points.to_pylist())


def disallowed_ways(catalog, pin, object_id, way_ids, config) -> set[str]:
    """Retain only the access decision for candidate ways, using the pinned OSM tags."""
    if not way_ids:
        return set()
    value_set = pa.array(sorted(way_ids), type=pa.string())
    scan = reader.pinned_rows(
        catalog,
        pin,
        row_filter=And(_osm_filter(object_id), EqualTo("osm_type", "way")),
        selected_fields=("osm_id", "tags_json"),
    )
    denied = set()
    precedence = (config["vehicle_osm_key"], "motor_vehicle", "vehicle", "access")
    for batch in reader.scan_batches(scan):
        selected = batch.filter(pc.is_in(batch["osm_id"], value_set=value_set))
        for row in selected.to_pylist():
            tags = json.loads(row["tags_json"])
            access = next((tags[key] for key in precedence if tags.get(key)), None)
            if access in config["disallowed_access"]:
                denied.add(row["osm_id"])
            else:
                denied.discard(row["osm_id"])
    return denied


def _nearby_edges(batch, point_index, distance_m, metric_crs):
    # All distances use the same projected edge geometry later used by SnapIndex.
    for crs in batch["crs"].unique().to_pylist():
        same_crs = batch.filter(pc.equal(batch["crs"], crs))
        geometries = reader.project_geometries(
            from_wkb(same_crs["geometry_wkb"].to_numpy(zero_copy_only=False)),
            crs,
            metric_crs,
        )
        hits = point_index.query(geometries, predicate="dwithin", distance=distance_m)
        indexes = np.unique(hits[0])
        picked = same_crs.take(pa.array(indexes)).drop_columns(["geometry_wkb", "crs"])
        yield from zip(picked.to_pylist(), geometries[indexes], strict=True)


def collect_candidates(batches: Iterable, points, outside, config):
    """Return only relevant edge geometries, plus anchors for all outside nodes."""
    metric_crs = config["metric_crs"]
    point_index = STRtree(
        [
            reader.project(
                point.point if point.entrance is None else point.entrance,
                reader.WGS84,
                metric_crs,
            )
            for point in points
            if point.surveyed
        ]
    )
    highway_values = pa.array(
        sorted(
            set(config["candidate_highway_classes"]) | set(config["explicit_entry_highway_classes"])
        ),
        type=pa.string(),
    )
    boundary_nodes = pa.array(sorted(outside), type=pa.string())
    candidates, anchors = [], {}
    scanned = 0
    for batch in batches:
        scanned += batch.num_rows
        if outside:
            boundary_edges = batch.filter(
                pc.or_(
                    pc.is_in(batch["from_node_id"], value_set=boundary_nodes),
                    pc.is_in(batch["to_node_id"], value_set=boundary_nodes),
                )
            )
            for edge in boundary_edges.select(_ANCHOR_FIELDS).to_pylist():
                reader.remember_boundary_anchors(outside, anchors, edge)
        if len(point_index):
            eligible_classes = batch.filter(
                pc.is_in(batch["highway_class"], value_set=highway_values)
            )
            candidates.extend(
                _nearby_edges(
                    eligible_classes,
                    point_index,
                    config["max_distance_m"],
                    metric_crs,
                )
            )
    return candidates, anchors, scanned


def road_candidates(candidates, denied_ways, config):
    for edge, geometry in candidates:
        if str(edge["osm_way_id"]) in denied_ways:
            continue
        layer = edge["osm_layer"] or ("1" if edge["bridge"] else "-1" if edge["tunnel"] else "0")
        yield RoadCandidate(
            edge["road_edge_id"],
            geometry,
            layer=layer,
            is_grade_separated=bool(edge["bridge"] or edge["tunnel"] or layer != "0"),
            requires_explicit_entry=edge["highway_class"]
            in config["explicit_entry_highway_classes"],
            start_node=edge["from_node_id"],
            end_node=edge["to_node_id"],
        )
