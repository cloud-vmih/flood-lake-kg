"""Routing service over audited lakehouse scenarios."""

from functools import lru_cache

from pydantic import BaseModel, ConfigDict, Field
from pyiceberg.expressions import And, EqualTo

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
from flashflood_data.serving.routing.terrain import (
    RoadTerrain,
    elevation_samples,
    less_steep_route,
    summarize_surface,
)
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
        self._terrain = lru_cache(maxsize=2)(self._load_terrain)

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

    def _load_terrain(self, scenario_id):
        plan, pins, _, _, request, _, _ = self._load(scenario_id)
        versions = set()
        if TERRAIN in pins:
            versions = {row["terrain_version"] for row in self.runtime.rows(
                pins[PROFILE], And(
                    EqualTo("road_version", plan["road_version"]),
                    EqualTo("routing_profile_version", plan["routing_profile_version"]),
                    EqualTo("vehicle_profile_id", request.vehicle_profile_id),
                ), fields=("terrain_version",),
            )}
        return RoadTerrain(
            self.runtime.rows, pins.get(TERRAIN), plan["road_version"],
            versions.pop() if len(versions) == 1 else None,
        )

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
        plan, _, network, points, request, rows, conditions = self._load(query.scenario_id)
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
        multipliers = {key: row["travel_time_multiplier"] for key, row in conditions.items()}
        start, end = points[query.origin], points[query.destination]
        routing_options = {"closed": closed, "penalties": penalties, "travel_multipliers": multipliers}
        result = network.compare(start, end, **routing_options)
        terrain = self._terrain(query.scenario_id)
        alternative, reason = less_steep_route(
            network, start, end, result["risk_aware"], terrain, **routing_options,
        )
        result.update(alternative=alternative, alternative_reason=reason)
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
        route_names = ("shortest", "fastest", "risk_aware", "alternative")
        samples = terrain.samples(result[name] for name in route_names)
        for name in route_names:
            route = result[name]
            if route:
                route["comparison_context"] = "scenario" if name in {"risk_aware", "alternative"} else "baseline"
                route["closed_segments"] = [
                    {
                        **ref,
                        "state": conditions[(ref["edge_id"], ref["direction"])]["passability_state"],
                    }
                    for ref in route["ordered_edge_refs"] if (ref["edge_id"], ref["direction"]) in closed
                ]
                route["reported_segments"] = [
                    {**ref, "state": condition["passability_state"], "evidence_id": condition["evidence_id"]}
                    for ref in route["ordered_edge_refs"]
                    if (condition := conditions.get((ref["edge_id"], ref["direction"]), {})).get("evidence_id")
                ]
                route["unknown_passability_length_m"] = self._unknown_length(route, network, conditions)
                route["terrain"] = self._summarize_terrain(route, terrain, samples)
                route["surface"] = summarize_surface(route, network.roads)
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

    @staticmethod
    def _summarize_terrain(route, terrain, samples):
        return {**terrain.summarize(route), "profile_samples": elevation_samples(route, samples)}
