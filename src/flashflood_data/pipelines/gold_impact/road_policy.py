"""Compile field evidence and multi-basin hazard into directed road conditions."""

from dataclasses import dataclass
from datetime import datetime
from math import isfinite

from flashflood_data.pipelines.gold_impact.exposure import (
    classify_assessment,
    graph_ref,
    iceberg_ref,
)

_DIRECTION_FIELDS = (
    ("forward", "forward_allowed", "forward_unknown"),
    ("reverse", "reverse_allowed", "reverse_unknown"),
)
_FIELD_STATUS = {"OPEN": "OPEN", "RESTRICTED": "RESTRICTED", "CLOSED": "CONFIRMED_CLOSED"}
_FIELD_RANK = {"OPEN": 0, "RESTRICTED": 1, "CLOSED": 2}
_LENGTH_TOLERANCE_M = 0.001


@dataclass(frozen=True)
class RoadImpacts:
    rows: list[dict]
    covered_keys: list[tuple]
    graph_keys: list[tuple]
    closed_arcs: set[tuple[str, str]]
    avoid_arcs: set[tuple[str, str]]
    unknown_arcs: set[tuple[str, str]]
    multipliers: dict[tuple[str, str], float]
    summary: dict[str, int]


def _stamp(value):
    stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    if stamp is None or stamp.utcoffset() is None:
        raise ValueError("Road evidence timestamps must be timezone-aware")
    return stamp


def road_travel_multiplier(value):
    if value is None:
        return 1.0
    if isinstance(value, bool) or not isinstance(value, (float, int)):
        raise TypeError("Invalid road status travel-time multiplier")
    try:
        multiplier = float(value)
    except OverflowError as exc:
        raise ValueError("Invalid road status travel-time multiplier") from exc
    if not isfinite(multiplier) or multiplier < 1:
        raise ValueError("Invalid road status travel-time multiplier")
    return multiplier


def select_road_evidence(rows, *, road_version, vehicle_profile_id, as_of, road_status_time):
    """Select the latest eligible report for each road direction and vehicle profile."""
    eligible = {}
    as_of, road_status_time = _stamp(as_of), _stamp(road_status_time)
    for row in rows:
        if (
            row.get("review_status") != "matched"
            or row.get("road_version") != road_version
            or not row.get("road_edge_id")
            or row.get("vehicle_profile_id") not in (None, vehicle_profile_id)
        ):
            continue
        start, available = _stamp(row["valid_from"]), _stamp(row["available_at"])
        end = _stamp(row["valid_to"]) if row.get("valid_to") is not None else None
        if (
            available > as_of
            or start > road_status_time
            or (end is not None and end <= road_status_time)
        ):
            continue
        direction = row.get("direction")
        if direction not in {None, "both", "forward", "reverse"}:
            raise ValueError("Matched road report has an invalid direction")
        if row["status"] not in _FIELD_RANK:
            raise ValueError("Matched road report has an invalid status")
        directions = ("forward", "reverse") if direction in (None, "both") else (direction,)
        ranking = (start, available, _FIELD_RANK[row["status"]], row["evidence_id"])
        for side in directions:
            key = row["road_edge_id"], side
            if key not in eligible or ranking > eligible[key][0]:
                eligible[key] = ranking, row
    return {key: row for key, (_, row) in eligible.items()}


def _spatial_coverage(context, assessments):
    if context is None:
        return None, {"KG_ROAD_COVERAGE_MISSING"}
    road = context["road"]
    length = road.get("measured_length_m")
    uncovered = road.get("uncovered_length_m")
    if (
        length is None
        or uncovered is None
        or not isfinite(length)
        or not isfinite(uncovered)
        or length <= 0
        or uncovered < 0
        or uncovered > length + _LENGTH_TOLERANCE_M
        or type(road.get("has_uncovered_length")) is not bool
    ):
        return None, {"KG_ROAD_COVERAGE_MISSING"}
    reasons = set()
    if (
        road["has_uncovered_length"]
        or uncovered > _LENGTH_TOLERANCE_M
        or road.get("unmapped_basin_ids")
        or not context["basin_refs"]
    ):
        reasons.add("ROAD_MAPPING_INCOMPLETE")
    if any(
        not (assessments.get(ref["basin_id"]) or {}).get("routing_ready")
        for ref in context["basin_refs"]
    ):
        reasons.add("BASIN_ASSESSMENT_UNKNOWN")
        # Geometry alone does not identify the part of the road with known hazard.
        return None, reasons
    return max(0.0, 1.0 - uncovered / length), reasons


def build_road_impacts(
    *,
    release_id,
    target_time,
    road_version,
    vehicle_profile_id,
    roads,
    road_context,
    assessments,
    selected_evidence,
    graph_version,
    input_snapshots,
    routing_policy_id,
    avoid_levels=(),
    verified_footprints=(),
):
    """Evaluate each traversable direction against all contributing basins."""
    contexts = {item["road"]["road_edge_id"]: item for item in road_context}
    assessment_by_basin = {item["basin_id"]: item for item in assessments}
    footprints_by_road = {}
    for footprint in verified_footprints:
        for edge_id in footprint.get("road_edge_ids", ()):
            footprints_by_road.setdefault(edge_id, []).append(footprint)
    closed, avoid, unknown = set(), set(), set()
    rows, covered_keys, graph_keys, multipliers = [], [], [], {}
    for road in sorted(roads, key=lambda item: item.edge_id):
        context = contexts.get(road.edge_id)
        coverage_ratio, reasons = _spatial_coverage(context, assessment_by_basin)
        basin_refs = context["basin_refs"] if context else ()
        basin_ids = sorted({ref["basin_id"] for ref in basin_refs})
        basin_assessments = [
            assessment_by_basin[key] for key in basin_ids if key in assessment_by_basin
        ]
        refs = [
            graph_ref(ref["edge_id"], "ROAD_BASIN_INTERSECTION", graph_version)
            for ref in basin_refs
            if ref.get("edge_id")
        ]
        refs.extend(
            iceberg_ref(
                item["assessment_id"],
                "DIRECT_BASIN_ASSESSMENT",
                "gold.basin_flood_assessment",
                input_snapshots,
            )
            for item in basin_assessments
            if item.get("assessment_id")
        )
        footprints = footprints_by_road.get(road.edge_id, ())
        refs.extend(footprint["evidence_ref"] for footprint in footprints)
        flags = set()
        if any(classify_assessment(item) == "POTENTIAL_EXPOSURE" for item in basin_assessments):
            flags.add("POTENTIAL_EXPOSURE")
        if footprints or any(
            item.get("routing_ready") and item["priority_level"] in avoid_levels
            for item in basin_assessments
        ):
            flags.add("AVOID_BY_POLICY")
        for direction, allowed_field, unknown_field in _DIRECTION_FIELDS:
            if not getattr(road, allowed_field):
                continue
            key = road.edge_id, direction
            coverage_key = (target_time, road.edge_id, direction, vehicle_profile_id)
            graph_keys.append(coverage_key)
            direction_reasons = set(reasons)
            if getattr(road, unknown_field):
                direction_reasons.add("DIRECTION_ACCESS_UNKNOWN")
            direction_flags = flags | ({"UNKNOWN"} if direction_reasons else set())
            if direction_reasons:
                unknown.add(key)
            else:
                covered_keys.append(coverage_key)
            if "AVOID_BY_POLICY" in flags:
                avoid.add(key)
            report = selected_evidence.get(key)
            field_status = _FIELD_STATUS[report["status"]] if report is not None else None
            if field_status == "CONFIRMED_CLOSED":
                closed.add(key)
            report_refs = refs
            if report is not None:
                source = iceberg_ref(
                    report["evidence_id"],
                    "ROAD_FIELD_STATUS",
                    "silver.road_status_evidence",
                    input_snapshots,
                )
                source["match_version"] = report["match_version"]
                raw_multiplier = report.get("travel_time_multiplier")
                multiplier = road_travel_multiplier(raw_multiplier)
                if raw_multiplier is not None:
                    source["travel_time_multiplier"] = multiplier
                report_refs = [*refs, source]
                if multiplier != 1:
                    multipliers[key] = multiplier
            if direction_flags or report is not None:
                if "POTENTIAL_EXPOSURE" in flags:
                    direction_reasons.add("DIRECT_BASIN_PRIORITY")
                if "AVOID_BY_POLICY" in flags:
                    direction_reasons.add(
                        "VERIFIED_FOOTPRINT" if footprints else "BASIN_AVOID_POLICY"
                    )
                if field_status:
                    direction_reasons.add("MATCHED_ROAD_STATUS_REPORT")
                rows.append(
                    {
                        "release_id": release_id,
                        "target_time": target_time,
                        "road_edge_id": road.edge_id,
                        "road_version": road_version,
                        "direction": direction,
                        "vehicle_profile_id": vehicle_profile_id,
                        "field_status": field_status,
                        "hazard_flags": sorted(direction_flags),
                        "contributing_basin_ids": basin_ids,
                        "closure_evidence_ids": (
                            [report["evidence_id"]] if field_status == "CONFIRMED_CLOSED" else []
                        ),
                        "coverage_ratio": coverage_ratio,
                        "reason_codes": sorted(direction_reasons),
                        "evidence_refs": report_refs,
                        "valid_from": _stamp(report["valid_from"]) if report else None,
                        "valid_to": _stamp(report["valid_to"])
                        if report and report.get("valid_to") is not None
                        else None,
                        "routing_policy_id": routing_policy_id,
                    }
                )
    return RoadImpacts(
        rows,
        covered_keys,
        graph_keys,
        closed,
        avoid,
        unknown,
        multipliers,
        {
            "graph_arc_count": len(graph_keys),
            "covered_arc_count": len(covered_keys),
            "unknown_arc_count": len(unknown),
            "exception_row_count": len(rows),
            "closed_arc_count": len(closed),
            "avoid_arc_count": len(avoid),
        },
    )
