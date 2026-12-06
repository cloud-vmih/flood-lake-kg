"""Conservative matching against a single pinned road graph and crossings."""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass

from shapely import STRtree
from shapely.geometry import LineString, Point

from flashflood_data.pipelines.road_status_ingest.quality import StatusReport


@dataclass(frozen=True)
class MatchEdge:
    road_edge_id: str
    geometry: LineString
    references: tuple[str, ...] = ()


@dataclass(frozen=True)
class MatchResult:
    road_version: str
    match_reason: str
    review_status: str = "needs_review"
    road_edge_id: str | None = None
    crossing_id: str | None = None


def _distance(observation: Point | LineString, road: LineString) -> float:
    if isinstance(observation, Point):
        return float(road.distance(observation))
    # Check the whole observed segment instead of accepting a single crossing.
    samples = [Point(xy) for xy in observation.coords]
    samples.extend(observation.interpolate(fraction, normalized=True) for fraction in (0.25, 0.5, 0.75))
    return max(float(road.distance(sample)) for sample in samples)


class MatchIndex:
    def __init__(
        self, road_version: str, edges: list[MatchEdge], *, crossings: dict[str, set[str]] | None = None,
        max_distance_m: float = 50, ambiguity_m: float = 5,
    ) -> None:
        if (
            not math.isfinite(max_distance_m) or not math.isfinite(ambiguity_m)
            or not 0 <= ambiguity_m < max_distance_m
        ):
            raise ValueError("status matching requires 0 <= ambiguity < maximum distance")
        self.road_version = road_version
        self.edges = tuple(edges)
        self.ids = {edge.road_edge_id: index for index, edge in enumerate(self.edges)}
        if len(self.ids) != len(edges):
            raise ValueError("road edge IDs must be unique within a match index")
        self.spatial = STRtree([edge.geometry for edge in self.edges])
        self.crossings = crossings or {}
        self.refs = defaultdict(set)
        for index, edge in enumerate(self.edges):
            for reference in edge.references:
                self.refs[reference.casefold()].add(index)
        self.max_distance_m = max_distance_m
        self.ambiguity_m = ambiguity_m

    def match(self, report: StatusReport, *, geometry: Point | LineString | None = None) -> MatchResult:
        candidates = []
        if report.road_version in {None, self.road_version}:
            if report.crossing_id:
                crossing_edges = self.crossings.get(report.crossing_id, set())
                candidates.append({self.ids[edge] for edge in crossing_edges if edge in self.ids})
            if report.road_edge_id:
                index = self.ids.get(report.road_edge_id)
                candidates.append(set() if index is None else {index})
        elif report.direction in {"forward", "reverse"}:
            return MatchResult(self.road_version, "direction_on_different_road_version")
        elif not report.road_ref and geometry is None:
            return MatchResult(self.road_version, "different_road_version")
        if report.road_ref:
            candidates.append(self.refs[report.road_ref.casefold()])
        if geometry is not None:
            nearby = self.spatial.query(geometry, predicate="dwithin", distance=self.max_distance_m)
            candidates.append(set(nearby))
        indexes = set.intersection(*candidates) if candidates else set()
        if geometry is not None:
            scored = sorted((_distance(geometry, self.edges[index].geometry), index) for index in indexes)
            scored = [(distance, index) for distance, index in scored if distance <= self.max_distance_m]
            if len(scored) == 1 or (len(scored) > 1 and scored[1][0] - scored[0][0] > self.ambiguity_m):
                indexes = {scored[0][1]}
            else:
                indexes = {index for _, index in scored}
        if len(indexes) != 1:
            return MatchResult(self.road_version, "ambiguous" if indexes else "no_matching_edge")
        edge = self.edges[indexes.pop()]
        crossing_id = report.crossing_id if report.road_version in {None, self.road_version} else None
        reason = "crossing" if crossing_id else "geometry" if geometry is not None else "road_reference"
        return MatchResult(self.road_version, reason, "matched", edge.road_edge_id, crossing_id)
