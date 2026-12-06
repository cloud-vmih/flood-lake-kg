"""Routing service over audited lakehouse scenarios."""

import json
from functools import lru_cache

from pydantic import BaseModel, ConfigDict, Field
from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.pipelines.gold_road_accessibility.runtime import (
    DISRUPTION,
    JOB,
    PROFILE,
    REACHABILITY,
    TERRAIN,
    build_road_scenario_runtime,
    point_ref,
)
from flashflood_data.serving.routing.graph import Network
from flashflood_data.shared.spark.models import PinnedSnapshot


class RouteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scenario_id: str = Field(min_length=1, max_length=150)
    origin: str = Field(min_length=1, max_length=180)
    destination: str = Field(min_length=1, max_length=180)


class RoutingService:
    def __init__(self, runtime=None):
        self.runtime = runtime or build_road_scenario_runtime()
        self._load = lru_cache(maxsize=2)(self._load_scenario)

    def scenarios(self):
        output = []
        for row in self.runtime._runs(JOB)[:100]:
            output.append({
                "scenario_id": row["pipeline_run_id"], "status": row["status"],
                "published_at": row["published_at"].isoformat(),
            })
        return output

    def _load_scenario(self, scenario_id):
        plan, outputs = self.runtime.audited_scenario(scenario_id)
        pins, request, roads, rows = self.runtime.inputs(plan)
        points = {row["access_point_id"]: point_ref(row) for row in rows}
        road_conditions = {}
        if DISRUPTION in outputs:
            for row in self.runtime.rows(
                PinnedSnapshot(DISRUPTION, int(outputs[DISRUPTION])), EqualTo("scenario_id", scenario_id),
            ):
                road_conditions[(row["road_edge_id"], row["direction"])] = row
        network = Network(roads, points.values())
        return plan, pins, network, points, request, rows, road_conditions

    def points(self, scenario_id):
        _, _, _, points, _, rows, _ = self._load(scenario_id)
        return [{
            "access_point_id": row["access_point_id"], "name": row.get("name") or row["source_feature_id"],
            "point_type": row["point_type"], "destination_group": row.get("destination_group"),
            "snap_status": row["snap_status"],
        } for row in rows if points[row["access_point_id"]].edge_id is not None
            and row["point_type"] != "external_gateway"]

    def accessibility(self, scenario_id, origin):
        _, outputs = self.runtime.audited_scenario(scenario_id)
        if REACHABILITY not in outputs:
            return []
        rows = self.runtime.rows(
            PinnedSnapshot(REACHABILITY, int(outputs[REACHABILITY])),
            And(EqualTo("scenario_id", scenario_id), EqualTo("access_point_id", origin)),
            fields=("destination_group", "access_status", "baseline_distance_m",
                    "scenario_distance_m", "baseline_travel_time_s", "scenario_travel_time_s"),
        )
        return sorted(rows, key=lambda row: row["destination_group"])

    def compare(self, body):
        query = RouteRequest.model_validate(body)
        plan, pins, network, points, request, rows, conditions = self._load(query.scenario_id)
        if query.origin not in points or query.destination not in points or query.origin == query.destination:
            raise ValueError("select two distinct road access points in this scenario")
        closed = {
            key for key, condition in conditions.items()
            if condition["passability_state"] in {"closed_confirmed", "closed_hypothetical"}
        }
        default_penalty = 1 + request.risk_factor * request.unknown_risk_weight
        penalties = {
            arc.key: conditions.get(arc.key, {}).get("risk_cost_multiplier", default_penalty)
            for outgoing in network.outgoing.values() for arc in outgoing
        }
        result = network.compare(points[query.origin], points[query.destination], closed=closed, penalties=penalties)
        if result["risk_aware"] is None:
            gateways = [point_ref(row) for row in rows if row["point_type"] == "external_gateway"]
            distance_to_gateway, _, _ = network.distances_to(gateways, closed=closed)
            if network.node(points[query.origin]) in distance_to_gateway:
                result["status"] = "UNKNOWN_SCOPE"
        result.update({
            "scenario_id": query.scenario_id, "road_version": plan["road_version"],
            "routing_profile_version": plan["routing_profile_version"], "mode": request.mode,
            "as_of": request.as_of.isoformat(), "target": (request.target or request.as_of).isoformat(),
            "accessibility": self.accessibility(query.scenario_id, query.origin),
        })
        for name in ("shortest", "fastest", "risk_aware"):
            route = result[name]
            if route:
                route["comparison_context"] = "scenario" if name == "risk_aware" else "baseline"
                route["closed_segments"] = [
                    {
                        **ref,
                        "state": conditions[(ref["edge_id"], ref["direction"])]["passability_state"],
                    }
                    for ref in route["ordered_edge_refs"] if (ref["edge_id"], ref["direction"]) in closed
                ]
                route["unknown_passability_length_m"] = self._unknown_length(route, network, conditions)
                route["terrain"] = self._summarize_terrain(route, plan, pins, request)
        return result

    @staticmethod
    def _unknown_length(route, network, conditions):
        return sum(
            network.roads[ref["edge_id"]].length_m * abs(ref["to"] - ref["from"])
            for ref in route["ordered_edge_refs"]
            if conditions.get((ref["edge_id"], ref["direction"]), {}).get(
                "passability_state", "unknown"
            ) == "unknown"
        )

    def _summarize_terrain(self, route, plan, pins, request):
        if TERRAIN not in pins or not route["edge_ids"]:
            return None
        edge_filter = In("road_edge_id", route["edge_ids"])
        road_filter = EqualTo("road_version", plan["road_version"])
        profiles = self.runtime.rows(pins[PROFILE], And(
            road_filter, edge_filter,
            EqualTo("routing_profile_version", plan["routing_profile_version"]),
            EqualTo("vehicle_profile_id", request.vehicle_profile_id),
        ), fields=("terrain_version",))
        versions = {row["terrain_version"] for row in profiles}
        if len(versions) != 1:
            return None
        rows = self.runtime.rows(pins[TERRAIN], And(
            road_filter, edge_filter, EqualTo("terrain_version", versions.pop()),
        ))
        by_edge = {row["road_edge_id"]: row for row in rows}
        covered_m = mountain_m = dem_m = traversed = 0.0
        samples = []
        for ref in route["ordered_edge_refs"]:
            partial = abs(ref["to"] - ref["from"])
            row = by_edge.get(ref["edge_id"])
            if row is None:
                # The profile has no terrain row for this traversed edge.
                samples.extend(([traversed, None], [traversed + ref["length_m"], None]))
                traversed += ref["length_m"]
                continue
            length = row["road_length_m"] * partial
            # Clip continuous elevation samples exactly. Edge aggregate fractions are
            # proportional approximations on artificial partial links.
            if row["mountain_fraction"] is not None:
                supported = length * row["mountain_coverage_fraction"]
                covered_m += supported
                mountain_m += supported * row["mountain_fraction"]
            dem_m += length * row["dem_coverage_fraction"]
            raw = row.get("profile_samples_json")
            points = json.loads(raw) if raw else []
            if ref["to"] < ref["from"]:
                points = list(reversed(points))
            for fraction, elevation in points:
                if min(ref["from"], ref["to"]) <= fraction <= max(ref["from"], ref["to"]):
                    samples.append([traversed + abs(fraction - ref["from"]) * row["road_length_m"], elevation])
            if not raw:
                samples.extend(([traversed, None], [traversed + length, None]))
            traversed += length
        total = route["length_m"]
        return {
            "mountain_fraction_of_covered": mountain_m / covered_m if covered_m else None,
            "mountain_coverage_fraction": min(1.0, covered_m / total) if total else None,
            "dem_coverage_fraction": min(1.0, dem_m / total) if total else None,
            "profile_samples": samples,
        }
