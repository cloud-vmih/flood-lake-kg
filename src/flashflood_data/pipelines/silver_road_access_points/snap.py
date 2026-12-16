"""Snap to eligible, oriented edges in a metric CRS while retaining unresolved points."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass

from shapely import STRtree
from shapely.geometry import LineString, Point


@dataclass(frozen=True)
class RoadCandidate:
    road_edge_id: str
    geometry: LineString
    eligible: bool = True
    is_grade_separated: bool = False
    layer: str = "0"
    requires_explicit_entry: bool = False
    start_node: str | None = None
    end_node: str | None = None


@dataclass(frozen=True)
class SnapResult:
    snap_status: str
    road_edge_id: str | None = None
    edge_fraction: float | None = None
    snap_distance_m: float | None = None


class SnapIndex:
    def __init__(
        self,
        roads: Iterable[RoadCandidate],
        *,
        max_distance_m: float = 100,
        ambiguity_m: float = 3,
    ) -> None:
        if (
            not math.isfinite(max_distance_m) or not math.isfinite(ambiguity_m)
            or not 0 <= ambiguity_m < max_distance_m
        ):
            raise ValueError("snap distances require 0 <= ambiguity < maximum")
        self.roads = tuple(road for road in roads if road.eligible)
        self.index = STRtree([road.geometry for road in self.roads])
        self.max_distance_m = max_distance_m
        self.ambiguity_m = ambiguity_m

    def snap(
        self,
        point: Point,
        *,
        entrance: Point | None = None,
        layer: str | None = None,
        road_edge_id: str | None = None,
        surveyed: bool = True,
        anchor_fraction: float | None = None,
    ) -> SnapResult:
        if not surveyed:
            if anchor_fraction is not None:
                if road_edge_id is None or anchor_fraction not in (0.0, 1.0):
                    raise ValueError("a boundary gateway anchor requires an exact edge endpoint")
                return SnapResult("unverified_gateway", road_edge_id, anchor_fraction, 0.0)
            return SnapResult("unverified_gateway")
        origin = point if entrance is None else entrance
        near = self.index.query(origin, predicate="dwithin", distance=self.max_distance_m)
        if not len(near):
            return SnapResult("too_far")
        candidates = []
        for index in near:
            road = self.roads[index]
            if road_edge_id is not None and road.road_edge_id != road_edge_id:
                continue
            if road.requires_explicit_entry and road_edge_id is None:
                continue
            if layer is not None and road.layer != layer:
                continue
            if road.is_grade_separated and layer is None and road_edge_id is None:
                continue
            distance = road.geometry.distance(origin)
            fraction = road.geometry.project(origin, normalized=True)
            node = road.start_node if fraction == 0 else road.end_node if fraction == 1 else None
            candidates.append((distance, road.road_edge_id, fraction, node))
        if not candidates:
            return SnapResult("insufficient_access_evidence")
        candidates.sort()
        distance, edge_id, fraction, node = candidates[0]
        # Adjoining edges that project to the same graph vertex are one entry.
        # Coordinates alone cannot prove connectivity (e.g. an overpass).
        if any(
            d - distance <= self.ambiguity_m and (node is None or node != other)
            for d, _, _, other in candidates[1:]
        ):
            return SnapResult("ambiguous", snap_distance_m=distance)
        return SnapResult("snapped", edge_id, fraction, distance)
