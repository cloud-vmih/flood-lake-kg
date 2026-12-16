"""Resolve map clicks against the immutable vehicle graph of one release."""

from math import isfinite
from pathlib import Path

import yaml
from shapely import STRtree, from_wkb
from shapely.geometry import Point, box

from flashflood_data.pipelines.silver_road_access_points.snap import (
    RoadCandidate,
    SnapIndex,
    SnapResult,
)
from flashflood_data.serving.routing.graph import _BACK, project_geometry


class PinIndex:
    def __init__(self, roads, *, max_distance_m=100, ambiguity_m=3):
        roads = [r for r in roads if r.geometry_wkb and (r.forward_allowed or r.reverse_allowed)]
        self.roads = roads
        self.tree = STRtree(from_wkb([r.geometry_wkb for r in roads]))
        self.max_distance_m = max_distance_m
        self.ambiguity_m = ambiguity_m

    @classmethod
    def for_release(cls, network, rows):
        path = (
            Path(__file__).resolve().parents[4] / "config/pipelines/silver/road_access_points.yaml"
        )
        config = yaml.safe_load(path.read_bytes())
        if config["metric_crs"] != "EPSG:32648":
            raise ValueError("Pin and graph measurement CRS differ")
        classes = set(config["candidate_highway_classes"])
        roads = (
            network.roads[row["road_edge_id"]]
            for row in rows
            if row["highway_class"] in classes
            and not row["bridge"]
            and not row["tunnel"]
            and (row["osm_layer"] or "0") == "0"
        )
        return cls(
            roads, max_distance_m=config["max_distance_m"], ambiguity_m=config["ambiguity_m"]
        )

    def snap(self, pin):
        point = project_geometry(Point(pin.longitude, pin.latitude))
        if not isfinite(point.x) or not isfinite(point.y):
            return SnapResult("too_far")
        # Coarse WGS84 index, then reuse Silver's exact metric test on nearby lines.
        radius = self.max_distance_m * 1.1
        corners = [
            _BACK(point.x + dx, point.y + dy)
            for dx in (-radius, radius)
            for dy in (-radius, radius)
        ]
        xs, ys = zip(*corners)
        near = self.tree.query(box(min(xs), min(ys), max(xs), max(ys)))
        candidates = [
            RoadCandidate(
                self.roads[i].edge_id,
                project_geometry(self.tree.geometries[i]),
                start_node=self.roads[i].start,
                end_node=self.roads[i].end,
            )
            for i in near
        ]
        return SnapIndex(
            candidates, max_distance_m=self.max_distance_m, ambiguity_m=self.ambiguity_m
        ).snap(point)
