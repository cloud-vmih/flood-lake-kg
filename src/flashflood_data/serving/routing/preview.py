"""Read-only, revision-bound simulation details and experimental routing."""

import json
import os
from datetime import datetime
from types import SimpleNamespace

from pyiceberg.expressions import And, EqualTo, In
from redis import Redis
from shapely import from_wkb
from shapely.geometry import mapping

from flashflood_data.live.simulation import get_frame, gold_frame
from flashflood_data.live.simulation_dispatch import gold_enabled
from flashflood_data.live.simulation_preview import preview_inputs
from flashflood_data.pipelines.gold_impact.assessment import current_assessment
from flashflood_data.pipelines.gold_impact.road_policy import (
    build_road_impacts,
    select_road_evidence,
)
from flashflood_data.pipelines.gold_impact.runtime import ROAD, ROAD_STATUS, impact_runtime
from flashflood_data.pipelines.gold_road_accessibility.runtime import make_roads
from flashflood_data.serving.impact.explain import (
    graph_links,
    graph_locations,
    graph_neighbours,
    sample_graph,
)
from flashflood_data.serving.routing.release import RoadStates
from flashflood_data.shared.release_routing import ReleaseRouteRequest
from flashflood_data.shared.routing_policy import EXPERIMENTAL_BASIN_EXCLUSION
from flashflood_data.shared.simulation_preview import PreviewRequest

_CAR = "car"
_ROAD_LIMIT = 60


def serve_preview(service, payload):
    if not gold_enabled():
        raise ValueError("Simulation is disabled")
    request = PreviewRequest.model_validate(payload)
    sid, seq = request.simulation_id, request.sequence
    with Redis.from_url(
        os.environ["LIVE_SIMULATION_REDIS_URL"], decode_responses=True, socket_timeout=5
    ) as db:
        visible = get_frame(db, sid, seq).get("preview")
        if not visible or visible["revision"] != request.revision:
            raise ValueError("Preview is no longer current")
        frame = gold_frame(db, sid, seq, request.revision)
    if (
        datetime.fromisoformat(frame["target_time"]) != request.query.target_time
        or frame["graph_version"] != visible["graph_version"]
        or set(visible["basins"]) != set(frame["basins"])
    ):
        raise ValueError("Preview scope mismatch")
    with impact_runtime() as runtime:
        return evaluate(service, runtime, request, frame, visible["basins"])


def _reports(runtime, graph, pins, as_of, road_evidence=None):
    if road_evidence is None:
        snapshot, match, facts, _ = runtime.inputs._road_evidence(as_of, as_of, graph["road_version"])
    else:
        snapshot, match, facts = road_evidence
    if snapshot is None:
        return {}
    pins[ROAD_STATUS] = snapshot
    ids = {item[3] for item in facts}
    if not ids:
        return {}
    rows = runtime.inputs.read(
        {"pins": pins},
        ROAD_STATUS,
        row_filter=And(
            EqualTo("road_version", graph["road_version"]),
            EqualTo("match_version", match),
            In("evidence_id", ids),
        ),
    )
    if {row["evidence_id"] for row in rows} != ids:
        raise ValueError("Missing road evidence")
    return select_road_evidence(
        rows,
        road_version=graph["road_version"],
        vehicle_profile_id=_CAR,
        as_of=as_of,
        road_status_time=as_of,
    )


def _decisions(rows, frame, policy):
    return [
        current_assessment(
            {**row, "run_mode": "simulation", "assessment_id": None, "assessment_type": "CURRENT"},
            allow_experimental_routing=policy == EXPERIMENTAL_BASIN_EXCLUSION,
            simulation=frame,
        )
        for row in rows
    ]


def evaluate(service, runtime, request, frame, basins, *, prepared=None, road_evidence=None):
    query = request.query
    graph, pins, rows = preview_inputs(runtime, frame) if prepared is None else prepared
    pins = dict(pins)
    kg = runtime.inputs.repository
    basin = query.basin_id
    if basin is not None and basin not in basins:
        raise ValueError("Basin outside preview scope")
    scope = SimpleNamespace(
        graph_version=graph["graph_version"], road_version=graph["road_version"]
    )
    if query.action == "graph-links":
        graph = graph_links(kg.driver, scope, query.node_kind, query.node_id, query.offset)
        return {"graph": graph, "locations": _graph_locations(runtime, graph, pins)}
    if query.action == "route-graph":
        if not query.road_edge_ids:
            raise ValueError("Road identifiers required")
        sample = (
            graph_neighbours(kg.driver, scope, basin, "nearby", 1, query.road_edge_ids)
            if basin
            else sample_graph(kg.driver, scope, query.road_edge_ids)
        )
        return {"graph": sample}

    simulation = frame if prepared is None else None
    simulation_id = simulation["simulation_id"] if simulation else None
    policy = runtime.config
    if _CAR not in policy.vehicle_profile_ids:
        raise ValueError("Car profile unavailable")
    decisions = (
        _decisions(rows, simulation, policy.routing_policy_id) if simulation
        else [
            current_assessment(row, allow_experimental_routing=policy.routing_policy_id == EXPERIMENTAL_BASIN_EXCLUSION)
            for row in rows
        ]
    )
    cutoff = datetime.fromisoformat(frame["as_of_time"])
    reports = {} if query.action == "points" else _reports(runtime, graph, pins, cutoff, road_evidence)
    inputs = {
        **graph,
        "run_mode": "simulation" if simulation else "operational",
        "simulation_id": simulation_id,
        "routing_policy_id": policy.routing_policy_id,
        "freshness_deadline": cutoff,
        "input_snapshot_refs": json.dumps(
            [
                {"table_name": table, "iceberg_snapshot_id": snapshot}
                for table, snapshot in pins.items()
            ]
        ),
    }

    def assess(roads, context):
        return build_road_impacts(
            release_id=None,
            target_time=query.target_time,
            road_version=scope.road_version,
            vehicle_profile_id=_CAR,
            roads=roads,
            road_context=context,
            assessments=decisions,
            selected_evidence=reports,
            graph_version=scope.graph_version,
            input_snapshots=pins,
            routing_policy_id=policy.routing_policy_id,
            avoid_levels=policy.avoid_levels,
        )

    if query.action == "explain":
        if not basin:
            raise ValueError("Basin required")
        return _explain(service, runtime, query, basins[basin], scope, inputs, pins, assess)

    with service._load_lock:
        if query.action == "points":
            return {"points": service.selectable_points(inputs)}
        data = service.network_for(inputs, _CAR)
        route = ReleaseRouteRequest(
            release_id=request.preview_id,
            target_time=query.target_time,
            vehicle_profile_id=_CAR,
            origin=query.origin,
            destination=query.destination,
            policy_mode=query.policy_mode,
        )
        roads = data[0].roads
        flagged = {
            row["basin_id"]: row["priority_level"]
            for row in decisions
            if row["routing_ready"] and row["priority_level"] in policy.avoid_levels
        }
        key = (request.preview_id, scope.graph_version) if prepared is not None else None
        stored = service._live_preview_roads if key else None
        if stored is not None and stored[0] == key:
            _, states, warnings, shapes = stored
        else:
            context = runtime._road_context(scope, pins[ROAD], sorted(roads))
            states = RoadStates.from_impact(assess(roads.values(), context))
            del context
            shapes = service.warning_geometries(inputs, flagged)
            if shapes.keys() != flagged.keys():
                raise ValueError("Incomplete warning geometry")
            warnings, shapes = service._route_warnings(inputs, states, query.target_time, geometries=shapes)
            if key:
                service._live_preview_roads = (key, states, warnings, shapes)
        result = service.compare_network(
            route, inputs, states, data, warnings, shapes, simulation_id=simulation_id
        )
    for field in ("release_id", "freshness_deadline", "is_stale"):
        result.pop(field, None)
    for name in ("risk_aware", "alternative", "detour"):
        if result.get(name):
            result[name]["comparison_context"] = "preview"
    return result


def _feature(row, props):
    return {
        "type": "Feature",
        "geometry": mapping(from_wkb(row["geometry_wkb"])),
        "properties": props,
    }


def _graph_locations(runtime, graph, pins):
    def read(table, id_column, version_column, pairs):
        if table not in pins:
            return []
        rows = runtime.inputs.read(
            {"pins": pins}, table, row_filter=In(id_column, {key for key, _ in pairs}),
            selected_fields=(id_column, version_column, "geometry_wkb", "crs"),
        )
        return [
            (row[id_column], row[version_column], mapping(from_wkb(row["geometry_wkb"])))
            for row in rows if row["crs"] == "EPSG:4326" and row["geometry_wkb"]
        ]
    return graph_locations(graph, read)


def _explain(service, runtime, query, impact, scope, inputs, pins, assess):
    basin = query.basin_id
    kg = runtime.inputs.repository
    graph = graph_neighbours(kg.driver, scope, basin, query.mode, query.hops)
    facilities, versions, edges = {}, {}, set()
    if impact["impact_status"] == "POTENTIAL_EXPOSURE":
        for item in kg.related_entities(scope.graph_version, [basin]):
            entity = item["entity"]
            if entity["node_type"] == "FacilityNode" and any(
                edge.get("predicate") == "LOCATED_IN" for edge in item["path"]
            ):
                key = entity["facility_id"]
                versions[key] = entity["business_version"]
                facilities[key] = entity.get("display_name") or key
            elif entity["node_type"] == "RoadEdgeNode":
                edges.add(entity["road_edge_id"])
    features, roads, warnings = [], [], []
    if facilities and "silver.dim_facility" in pins:
        records = runtime.inputs.read(
            {"pins": pins},
            "silver.dim_facility",
            row_filter=In("facility_id", facilities.keys()),
            selected_fields=("facility_id", "facility_version", "name", "geometry_wkb", "crs"),
        )
        for row in records:
            key = row["facility_id"]
            if row["facility_version"] != versions[key]:
                continue
            if row["name"]:
                facilities[key] = row["name"]
            if row["crs"] == "EPSG:4326" and row["geometry_wkb"]:
                features.append(
                    _feature(row, {"kind": "facility", "id": key, "label": facilities[key]})
                )
    if edges:
        sample = sorted(edges)[:_ROAD_LIMIT]
        road_rows, profiles = service._roads_and_profiles(
            inputs, _CAR, routing=True, edge_ids=sample
        )
        info = {row["road_edge_id"]: row for row in road_rows}
        context = kg.road_context(scope.graph_version, sample, road_version=scope.road_version)
        for row in assess(make_roads(road_rows, profiles), context).rows:
            if basin not in row["contributing_basin_ids"]:
                continue
            edge = info[row["road_edge_id"]]
            detail = {
                key: row[key]
                for key in (
                    "road_edge_id",
                    "direction",
                    "hazard_flags",
                    "reason_codes",
                    "coverage_ratio",
                    "field_status",
                )
            }
            detail["highway_class"] = edge["highway_class"]
            roads.append(detail)
            if edge["geometry_wkb"]:
                features.append(_feature(edge, {**detail, "kind": "road"}))
    return {
        "basin_id": basin,
        "graph": graph,
        "locations": _graph_locations(runtime, graph, pins),
        "impact": impact,
        "warnings": warnings,
        "facilities": [{"id": key, "label": value} for key, value in sorted(facilities.items())],
        "roads": roads,
        "total_road_edges": len(edges),
        "road_sample_limit": _ROAD_LIMIT,
        "overlay": {"type": "FeatureCollection", "features": features},
    }
