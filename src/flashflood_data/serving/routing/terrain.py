"""Pinned road characteristics and experimental steepness comparisons."""

import json
from math import isfinite

from pyiceberg.expressions import And, EqualTo, In

_QUALITY_THRESHOLD = 0.8
_STEEP_GRADE_PCT = 8.0
_BETAS = (0.10, 0.30)
_MIN_REDUCTION_M = 100.0
_MIN_REDUCTION_FRACTION = 0.10
_MAX_EXTRA_SECONDS = 15 * 60
_COMPARISON_TOLERANCE = 1e-7
_DIRECTIONS = ("forward", "reverse")
_TERRAIN_FIELDS = (
    "road_edge_id", "dem_coverage_fraction", "mountain_fraction", "mountain_coverage_fraction",
    "forward_uphill_grade_p95_pct", "reverse_uphill_grade_p95_pct",
)


class RoadTerrain:
    def __init__(self, read, pin, road_version, terrain_version):
        self.read = read
        self.pin = pin
        self.filter = None
        self.rows = {}
        self.steep_arcs = set()
        if pin is not None and terrain_version is not None:
            self.filter = And(EqualTo("road_version", road_version),
                              EqualTo("terrain_version", terrain_version))
            for row in read(pin, self.filter, fields=_TERRAIN_FIELDS):
                edge = row["road_edge_id"]
                if edge in self.rows:
                    raise ValueError("duplicate road edge in pinned terrain")
                self.rows[edge] = row
                for direction in _DIRECTIONS:
                    grade = row[f"{direction}_uphill_grade_p95_pct"]
                    if grade is not None and grade >= _STEEP_GRADE_PCT and self.grade_known(row, grade):
                        self.steep_arcs.add((edge, direction))

    @staticmethod
    def grade_known(row, grade):
        return (grade is not None and isfinite(grade)
                and row["dem_coverage_fraction"] >= _QUALITY_THRESHOLD)

    def summarize(self, route):
        mountain_covered = mountain = dem_covered = steep = grade_unknown = 0.0
        max_grade = None
        for ref in route["ordered_edge_refs"]:
            edge, direction, length = ref["edge_id"], ref["direction"], ref["length_m"]
            row = self.rows.get(edge)
            if row is None:
                grade_unknown += length
                continue
            if row["mountain_fraction"] is not None:
                support = length * row["mountain_coverage_fraction"]
                mountain_covered += support
                mountain += support * row["mountain_fraction"]
            dem_fraction = row["dem_coverage_fraction"]
            dem_covered += length * dem_fraction
            grade = row[f"{direction}_uphill_grade_p95_pct"]
            # P95 labels the whole arc. Keep unsupported DEM length visible even
            # on qualifying arcs, and count an arc without usable P95 as unknown.
            if self.grade_known(row, grade):
                max_grade = grade if max_grade is None else max(max_grade, grade)
                grade_unknown += length * (1 - dem_fraction)
            else:
                grade_unknown += length
            if (edge, direction) in self.steep_arcs:
                steep += length
        total = route["length_m"]
        return {
            "mountain_fraction_of_covered": mountain / mountain_covered if mountain_covered else None,
            "mountain_coverage_fraction": min(1.0, mountain_covered / total) if total else None,
            "mountain_unclassified_fraction": max(0.0, 1 - mountain_covered / total) if total else None,
            "dem_coverage_fraction": min(1.0, dem_covered / total) if total else None,
            "max_uphill_grade_p95_pct": max_grade,
            "steep_grade_threshold_pct": _STEEP_GRADE_PCT,
            "steep_length_m": steep,
            "grade_unknown_length_m": grade_unknown,
        }

    def samples(self, routes):
        edge_ids = {edge for route in routes if route for edge in route["edge_ids"]}
        if self.filter is None or not edge_ids:
            return {}
        rows = self.read(self.pin, And(self.filter, In("road_edge_id", edge_ids)),
                         fields=("road_edge_id", "profile_samples_json"))
        return {
            row["road_edge_id"]: json.loads(row["profile_samples_json"])
            for row in rows if row["profile_samples_json"]
        }


def summarize_surface(route, roads):
    lengths = {}
    unknown = 0.0
    for ref in route["ordered_edge_refs"]:
        surface = (roads[ref["edge_id"]].surface or "").strip().lower()
        length = ref["length_m"]
        if surface in {"", "unknown"}:
            unknown += length
        else:
            lengths[surface] = lengths.get(surface, 0.0) + length
    return {"length_m_by_surface": lengths, "unknown_length_m": unknown}


def elevation_samples(route, by_edge):
    traversed = 0.0
    samples = []
    for ref in route["ordered_edge_refs"]:
        start, end, length = ref["from"], ref["to"], ref["length_m"]
        points = by_edge.get(ref["edge_id"])
        if points:
            direction = points if start < end else reversed(points)
            for fraction, elevation in direction:
                if min(start, end) <= fraction <= max(start, end):
                    samples.append([traversed + abs(fraction - start) / abs(end - start) * length, elevation])
        else:
            samples.extend(([traversed, None], [traversed + length, None]))
        traversed += length
    return samples


def less_steep_route(network, start, end, main, terrain, *, closed, penalties, travel_multipliers,
                     arc_exposure=None):
    if main is None or main["travel_time_s"] is None:
        return None, "ETA_UNAVAILABLE"
    summary = terrain.summarize(main)
    if (summary["dem_coverage_fraction"] or 0) < _QUALITY_THRESHOLD:
        return None, "INSUFFICIENT_TERRAIN_COVERAGE"
    steep_m = summary["steep_length_m"]
    mountainous = (
        (summary["mountain_fraction_of_covered"] or 0) >= _QUALITY_THRESHOLD
        and (summary["mountain_coverage_fraction"] or 0) >= _QUALITY_THRESHOLD
    )
    if not steep_m and not mountainous:
        return None, "NO_MEASURABLE_IMPROVEMENT"
    distinct = [main["ordered_edge_refs"]]
    alternatives = []
    comparable = False
    for beta in _BETAS:
        candidate = network.route(
            start, end, metric="time", closed=closed, penalties=penalties,
            travel_multipliers=travel_multipliers,
            arc_exposure=arc_exposure,
            arc_cost=lambda arc, price, beta=beta: price + (
                beta * arc.distance if arc.key in terrain.steep_arcs else 0
            ),
        )
        if candidate is None or candidate["ordered_edge_refs"] in distinct:
            continue
        distinct.append(candidate["ordered_edge_refs"])
        candidate_summary = terrain.summarize(candidate)
        if (
            (candidate_summary["dem_coverage_fraction"] or 0) < _QUALITY_THRESHOLD
            or candidate_summary["grade_unknown_length_m"]
            > summary["grade_unknown_length_m"] + _COMPARISON_TOLERANCE
        ):
            continue
        comparable = True
        reduction = steep_m - candidate_summary["steep_length_m"]
        extra_time = candidate["travel_time_s"] - main["travel_time_s"]
        if (
            reduction + _COMPARISON_TOLERANCE >= max(_MIN_REDUCTION_M, steep_m * _MIN_REDUCTION_FRACTION)
            and extra_time <= _MAX_EXTRA_SECONDS + _COMPARISON_TOLERANCE
        ):
            candidate.update(steep_reduction_m=reduction, delta_travel_time_s=extra_time)
            alternatives.append(candidate)
    if alternatives:
        return min(alternatives, key=lambda route: (-route["steep_reduction_m"], route["travel_time_s"])), None
    if len(distinct) == 1:
        return None, "NO_DISTINCT_ALTERNATIVE"
    return None, "NO_MEASURABLE_IMPROVEMENT" if comparable else "INSUFFICIENT_TERRAIN_COVERAGE"
