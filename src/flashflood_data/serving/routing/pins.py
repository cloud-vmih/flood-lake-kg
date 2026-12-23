"""Resolve map clicks against the immutable vehicle graph of one release."""

import logging
from math import isfinite

import yaml
from shapely import STRtree, from_wkb
from shapely.geometry import Point, box
from shapely.ops import nearest_points

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_road_access_points.snap import (
    RoadCandidate,
    SnapIndex,
    SnapResult,
)
from flashflood_data.pipelines.study_area.routing import load_routing_aoi
from flashflood_data.serving.routing.graph import _BACK, project_geometry

_LOG = logging.getLogger(__name__)


class PinIndex:
    def __init__(self, roads, *, max_distance_m=100, ambiguity_m=3, scope=None):
        roads = [r for r in roads if r.geometry_wkb and (r.forward_allowed or r.reverse_allowed)]
        self.roads = roads
        self.tree = STRtree(from_wkb([r.geometry_wkb for r in roads]))
        self.max_distance_m = max_distance_m
        self.ambiguity_m = ambiguity_m
        self.scope = scope
        self.metric_scope = project_geometry(scope) if scope is not None else None

    @classmethod
    def for_release(cls, network, rows, aoi_version):
        paths = ProjectPaths.discover()
        path = paths.root / "config/pipelines/silver/road_access_points.yaml"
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
        scope = None
        if aoi_version:
            try:
                scope = load_routing_aoi(paths.harmonized / "aoi", version=aoi_version).geometry
            except FileNotFoundError:
                _LOG.warning("Road pin fallback unavailable because routing AOI %s is missing", aoi_version)
        return cls(
            roads, max_distance_m=config["max_distance_m"], ambiguity_m=config["ambiguity_m"],
            scope=scope,
        )

    def _near(self, point, radius):
        radius *= 1.1
        corners = [
            _BACK(point.x + dx, point.y + dy)
            for dx in (-radius, radius)
            for dy in (-radius, radius)
        ]
        xs, ys = zip(*corners)
        return self.tree.query(box(min(xs), min(ys), max(xs), max(ys)))

    def _nearest_in_scope(self, geographic, point):
        def measured(index):
            line = project_geometry(self.tree.geometries[index])
            within = line if self.metric_scope.covers(line) else line.intersection(self.metric_scope)
            if within.is_empty:
                return None
            entry, _ = nearest_points(within, point)
            return entry.distance(point), self.roads[index].edge_id, line.project(entry, normalized=True)

        # One in-scope road gives an upper distance bound for the metric search.
        index = self.tree.nearest(geographic)
        if index is None:
            return SnapResult("no_eligible_road")
        seed = measured(index)
        near = self._near(point, max(seed[0], self.max_distance_m)) if seed else self.tree.query(self.scope.envelope)
        candidates = (item for item in map(measured, near) if item is not None)
        best = min(candidates, default=seed)
        if best is None:
            return SnapResult("no_eligible_road")
        distance, edge_id, fraction = best
        return SnapResult("snapped", edge_id, fraction, distance)

    def snap(self, pin):
        geographic = Point(pin.longitude, pin.latitude)
        point = project_geometry(geographic)
        if not isfinite(point.x) or not isfinite(point.y):
            return SnapResult("outside_aoi")
        if self.scope is not None and not self.scope.covers(geographic):
            return SnapResult("outside_aoi")
        near = self._near(point, self.max_distance_m)
        candidates = [
            RoadCandidate(
                self.roads[i].edge_id,
                project_geometry(self.tree.geometries[i]),
                start_node=self.roads[i].start,
                end_node=self.roads[i].end,
            )
            for i in near
        ]
        hit = SnapIndex(
            candidates, max_distance_m=self.max_distance_m, ambiguity_m=self.ambiguity_m
        ).snap(point)
        if self.scope is None or hit.snap_status == "ambiguous":
            return hit
        if hit.snap_status == "snapped":
            road = next(row for row in candidates if row.road_edge_id == hit.road_edge_id)
            if self.metric_scope.covers(road.geometry.interpolate(hit.edge_fraction, normalized=True)):
                return hit
        return self._nearest_in_scope(geographic, point)
