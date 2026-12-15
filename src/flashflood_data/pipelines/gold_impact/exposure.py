"""Summarize direct KG evidence and downstream review by basin."""

from collections import defaultdict
from math import isfinite

from shapely import from_wkb

_READY = {"OK", "COMPLETE", "FULL"}
_FLAGGED = {"MONITOR", "PRIORITY_REVIEW"}


def classify_assessment(row):
    """Keep absent or uncalibrated priorities distinct from an explicit negative signal."""
    if row is None:
        return "UNKNOWN"
    level = row.get("priority_level")
    if row.get("data_status") not in _READY:
        return "POTENTIAL_EXPOSURE" if (
            row.get("data_status") == "PARTIAL" and level == "MONITOR"
        ) else "UNKNOWN"
    if level in _FLAGGED:
        return "POTENTIAL_EXPOSURE"
    if level == "NOT_FLAGGED":
        return "NOT_FLAGGED"
    return "UNKNOWN"


def graph_ref(entity_id, role, graph_version, *, kind="kg_relationship"):
    return {"kind": kind, "entity_id": entity_id, "role": role, "graph_version": graph_version}


def iceberg_ref(entity_id, role, table, snapshots):
    ref = {"kind": "iceberg_row", "entity_id": entity_id, "role": role, "table_name": table}
    if table in snapshots:
        ref["iceberg_snapshot_id"] = snapshots[table]
    return ref


def _group(rows):
    indexed = defaultdict(list)
    for row in rows:
        indexed[row["basin_id"]].append(row)
    return indexed


def _extent_counts(records, basin_id, basin_geometry, crossing_geometries):
    facilities, crossings, lengths = set(), set(), {}
    unverified_crossings, unmeasured_roads = set(), set()
    for item in records:
        entity = item["entity"]
        entity_type = entity["node_type"]
        path = item.get("path", ())
        if entity_type == "FacilityNode" and any(
            edge.get("predicate") == "LOCATED_IN" for edge in path
        ):
            facilities.add(entity["facility_id"])
        elif entity_type == "CrossingNode":
            key = entity["crossing_id"]
            geometry = crossing_geometries.get(key)
            if geometry is None or basin_geometry is None:
                unverified_crossings.add(key)
            elif basin_geometry.covers(from_wkb(geometry)):
                crossings.add(key)
        elif entity_type == "RoadEdgeNode":
            key = entity["road_edge_id"]
            length = next(
                (
                    edge.get("length_inside_m")
                    for edge in path
                    if edge.get("predicate") == "INTERSECTS"
                ),
                None,
            )
            if length is not None:
                length = float(length)
            if length is None or not isfinite(length) or length < 0:
                unmeasured_roads.add(key)
            elif key in lengths and lengths[key] != length:
                raise ValueError(f"Conflicting KG road intersection lengths: {basin_id}/{key}")
            else:
                lengths[key] = length
    return sorted(facilities), crossings, unverified_crossings, lengths, unmeasured_roads


def _downstream_refs(related, assessments, graph_version, snapshots):
    refs_by_basin = {}
    for item in related:
        source = item["source_basin_id"]
        assessment = assessments.get(source)
        if classify_assessment(assessment) != "POTENTIAL_EXPOSURE":
            continue
        edges = [edge["edge_id"] for edge in item.get("path", ()) if edge.get("edge_id")]
        flow_edges = [
            edge["edge_id"]
            for edge in item.get("path", ())
            if edge.get("predicate") == "FLOWS_TO" and edge.get("edge_id")
        ]
        if not flow_edges:
            continue
        key = (
            source,
            item["entity"].get("node_id") or item["entity"].get("facility_id") or tuple(edges),
        )
        candidate = {
            **graph_ref(flow_edges[0], "DOWNSTREAM_REVIEW", graph_version),
            "source_basin_id": source,
            "ordered_edge_ids": edges,
            "flow_hop_count": len(flow_edges),
        }
        if assessment.get("assessment_id"):
            candidate["source_assessment"] = iceberg_ref(
                assessment["assessment_id"],
                "SOURCE_BASIN_ASSESSMENT",
                "gold.basin_flood_assessment",
                snapshots,
            )
        previous = refs_by_basin.get(key)
        if previous is None or (len(edges), edges) < (
            len(previous["ordered_edge_ids"]),
            previous["ordered_edge_ids"],
        ):
            refs_by_basin[key] = candidate
    return sorted(
        refs_by_basin.values(), key=lambda ref: (ref["source_basin_id"], ref["ordered_edge_ids"])
    )


def build_basin_impacts(
    *,
    release_id,
    target_time,
    basin_version,
    basin_ids,
    assessments,
    related,
    downstream,
    population,
    graph_version,
    input_snapshots,
    method_version,
    verified_footprints=(),
    basin_geometries=None,
    crossing_geometries=None,
    source_coverage=None,
):
    """Build one basin row per target and preserve uncertainty in coverage and evidence."""
    by_basin = {row["basin_id"]: row for row in assessments}
    direct = _group(related)
    downstream_from = _group(downstream)
    populations = {row["basin_id"]: row for row in population}
    footprint_by_basin = {row["basin_id"]: row for row in verified_footprints}
    basin_geometries, crossing_geometries = basin_geometries or {}, crossing_geometries or {}
    source_coverage = source_coverage or {}
    output = []
    for basin_id in sorted(set(basin_ids)):
        assessment = by_basin.get(basin_id)
        impact_status = classify_assessment(assessment)
        reasons, refs = set(), []
        assessment_id = (assessment or {}).get("assessment_id")
        if assessment_id:
            refs.append(
                iceberg_ref(
                    assessment_id,
                    "DIRECT_BASIN_ASSESSMENT",
                    "gold.basin_flood_assessment",
                    input_snapshots,
                )
            )
        if impact_status == "UNKNOWN":
            reasons.add(
                "ASSESSMENT_PRIORITY_UNAVAILABLE"
                if assessment is not None and assessment.get("data_status") in _READY
                else "BASIN_ASSESSMENT_UNKNOWN"
            )
        upstream = _downstream_refs(
            downstream_from[basin_id], by_basin, graph_version, input_snapshots
        )
        footprint = footprint_by_basin.get(basin_id)
        if footprint:
            impact_status = "VERIFIED_FOOTPRINT_EXPOSURE"
            reasons.add("VERIFIED_FOOTPRINT")
            refs.append(footprint["evidence_ref"])
        elif impact_status == "POTENTIAL_EXPOSURE":
            reasons.add("DIRECT_BASIN_PRIORITY")
        elif upstream:
            impact_status = "REVIEW_DOWNSTREAM"
        if upstream:
            reasons.add("DOWNSTREAM_HYDROLOGICAL_LINK")
            refs.extend(upstream)

        population_count = population_coverage = facility_count = crossing_count = road_length = (
            None
        )
        facility_ids = None
        coverage = {
            "extent": "not_assessed",
            "population": "not_assessed",
            "facility": "not_assessed",
            "crossing": "not_assessed",
            "road": "not_assessed",
        }
        if footprint:
            coverage["extent"] = "verified_footprint"
            for key in ("population", "facility", "crossing", "road"):
                coverage[key] = footprint.get("coverage_summary", {}).get(key, "missing")
            population_count = footprint.get("population_estimate")
            population_coverage = footprint.get("population_coverage_ratio")
            facility_ids = footprint.get("facility_ids")
            facility_ids = sorted(set(facility_ids)) if facility_ids is not None else None
            facility_count = (
                len(facility_ids) if facility_ids is not None else footprint.get("facility_count")
            )
            crossing_count = footprint.get("crossing_count")
            road_length = footprint.get("road_length_m")
        elif impact_status == "POTENTIAL_EXPOSURE":
            coverage["extent"] = "basin"
            pop = populations.get(basin_id)
            coverage["population"] = "missing"
            if pop and pop.get("population_count") is not None:
                fraction = pop.get("coverage_fraction")
                if fraction is not None and isfinite(fraction) and 0 <= fraction <= 1:
                    population_count, population_coverage = (
                        float(pop["population_count"]),
                        float(fraction),
                    )
                    coverage["population"] = "complete" if fraction == 1.0 else "partial"
                    refs.append(
                        iceberg_ref(
                            basin_id,
                            "POPULATION_BY_BASIN",
                            "silver.population_by_basin",
                            input_snapshots,
                        )
                    )
            if not pop or population_count is None:
                reasons.add("POPULATION_COVERAGE_MISSING")
            records = direct[basin_id]
            basin_wkb = basin_geometries.get(basin_id)
            facilities, crossings, rejects, lengths, missing_lengths = _extent_counts(
                records,
                basin_id,
                from_wkb(basin_wkb) if basin_wkb is not None else None,
                crossing_geometries,
            )
            known_relations = {
                "facility": ({"silver.dim_facility", "silver.facility_basin"}, True),
                "crossing": ({"silver.river_crossing"}, not rejects),
                "road": ({"silver.road_basin"}, not missing_lengths),
            }
            for domain, (sources, measured) in known_relations.items():
                available = sources <= input_snapshots.keys()
                adequate = source_coverage.get(domain, available) and measured
                # Positive counts from verified links remain visible with partial coverage.
                partial = available or (domain == "facility" and facilities)
                coverage[domain] = "complete" if adequate else "partial" if partial else "missing"
            if coverage["facility"] == "complete" or facilities:
                facility_ids, facility_count = facilities, len(facilities)
            if coverage["crossing"] == "complete":
                crossing_count = len(crossings)
            if coverage["road"] == "complete":
                road_length = float(sum(lengths.values()))
            if rejects:
                reasons.add("CROSSING_LOCATION_UNVERIFIED")
            if missing_lengths:
                reasons.add("ROAD_INTERSECTION_LENGTH_MISSING")
            refs.extend(
                graph_ref(edge_id, "DIRECT_INTERSECTION", graph_version)
                for edge_id in sorted(
                    {
                        edge["edge_id"]
                        for row in records
                        for edge in row.get("path", ())
                        if edge.get("edge_id")
                    }
                )
            )
        output.append(
            {
                "release_id": release_id,
                "target_time": target_time,
                "basin_id": basin_id,
                "basin_version": basin_version,
                "assessment_id": assessment_id,
                "impact_status": impact_status,
                "population_estimate": population_count,
                "population_coverage_ratio": population_coverage,
                "facility_count": facility_count,
                "crossing_count": crossing_count,
                "road_length_m": road_length,
                "facility_ids": facility_ids,
                "coverage_summary": coverage,
                "method_version": method_version,
                "reason_codes": sorted(reasons),
                "evidence_refs": refs,
            }
        )
    return output
