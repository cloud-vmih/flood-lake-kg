"""Evaluate whole-network access with multi-destination reverse searches."""

import logging
from dataclasses import dataclass, field

from flashflood_data.pipelines.gold_impact.exposure import iceberg_ref
from flashflood_data.pipelines.gold_road_accessibility.runtime import point_ref
from flashflood_data.serving.routing.graph import Network

_ACCESS_TABLE = "silver.road_access_point"
_ROAD_TABLE = "silver.dim_road_edge"
_METRICS = {"distance_m": "distance", "travel_time_s": "time"}


def _destinations(rows, groups):
    origins, gateways = [], []
    destinations = {group: [] for group in groups}
    points = []
    for row in rows:
        point = point_ref(row)
        points.append(point)
        kind = row["point_type"]
        if kind == "settlement":
            origins.append(point)
        elif kind == "external_gateway":
            gateways.append(point)
        elif kind == "facility":
            group = row.get("destination_group") or row.get("facility_type")
            if group in destinations and (
                group not in {"shelter", "evacuation_verified"}
                or row.get("is_verified_evacuation_site")
            ):
                destinations[group].append(point)
            if (
                group != "evacuation_verified"
                and row.get("is_verified_evacuation_site")
                and ("evacuation_verified" in destinations)
            ):
                destinations["evacuation_verified"].append(point)
    return points, origins, gateways, destinations


def _route_measurements(nodes, paths, multipliers, adverse):
    """Read distance, ETA, and first excluded arc from one predecessor tree."""
    _, links, owners = paths
    measurements = {}
    for origin in nodes:
        if origin not in owners or origin in measurements:
            continue
        pending = []
        cursor = origin
        while cursor not in measurements and cursor in links:
            arc = links[cursor]
            pending.append(arc)
            cursor = arc.target
        distance, eta, first = measurements.setdefault(cursor, (0.0, 0.0, None))
        for arc in reversed(pending):
            distance += arc.distance
            eta = (
                eta + arc.seconds * multipliers.get(arc.key, 1.0)
                if eta is not None and arc.seconds is not None
                else None
            )
            if arc.key in adverse:
                first = arc.key
            measurements[arc.source] = distance, eta, first
    return measurements


def _verdict(
    node,
    baseline,
    current,
    *,
    gateway_reachable,
    uncertain,
    missing_destinations,
    excluded_arc,
):
    if node is None:
        return "UNKNOWN_SCOPE", "ORIGIN_UNSNAPPED"
    if current is None and (uncertain or gateway_reachable or missing_destinations):
        if gateway_reachable:
            return "UNKNOWN_SCOPE", "PATH_MAY_LEAVE_ROUTING_AOI"
        if missing_destinations:
            return "UNKNOWN_SCOPE", "DESTINATION_COVERAGE_INCOMPLETE"
        return "UNKNOWN_SCOPE", "UNVERIFIED_CORRIDOR"
    if baseline is None:
        return "BASELINE_DISCONNECTED", "NO_BASELINE_PATH_IN_SCOPE"
    if current is None:
        return "POTENTIAL_LOSS_OF_ACCESS", "NO_REMAINING_VERIFIED_PATH"
    if excluded_arc or current > baseline + 1e-7:
        return "DETOUR", "BASELINE_ARC_EXCLUDED" if excluded_arc else "COST_INCREASED"
    return "REACHABLE", "VERIFIED_PATH_AVAILABLE"


class RoutingCache:
    """One immutable graph per serial compute worker. Never cache incident state."""

    def __init__(self):
        self.key = self.value = None

    def get(self, key, factory):
        if self.value is None or key != self.key:
            self.value = None
            self.value = factory()
            self.key = key
        else:
            logging.getLogger(__name__).info("impact_checkpoint_hit kind=routing_network")
        return self.value


@dataclass
class PreparedNetwork:
    roads: tuple
    network: Network
    origins: list
    gateways: list
    destinations: dict
    nodes: dict
    baseline_unknown: set
    baselines: dict = field(default_factory=dict)


def prepare_network(roads, access_rows, destination_groups):
    roads = tuple(roads)
    points, origins, gateways, destinations = _destinations(access_rows, destination_groups)
    network = Network(roads, points)
    nodes = {point.point_id: network.node(point) for point in origins}
    baseline_unknown = {
        arc.key for outgoing in network.outgoing.values() for arc in outgoing if arc.access_unknown
    }
    return PreparedNetwork(roads, network, origins, gateways, destinations, nodes, baseline_unknown)


def build_accessibility(
    *,
    release_id,
    target_time,
    vehicle_profile_id,
    roads,
    access_rows,
    impact,
    destination_groups,
    comparison_metric,
    access_build_version,
    input_snapshots,
    prepared=None,
):
    """Compare the same graph, vehicle profile, and metric before and after impact."""
    metric = _METRICS[comparison_metric]
    state = prepared or prepare_network(roads, access_rows, destination_groups)
    network, nodes, origins = state.network, state.nodes, state.origins
    destinations, gateways = state.destinations, state.gateways
    baseline_unknown = state.baseline_unknown
    adverse = impact.closed_arcs | impact.avoid_arcs
    uncertainty = (impact.unknown_arcs | baseline_unknown) - adverse
    strict = adverse | uncertainty
    gateway_distances, _, _ = network.distances_to(gateways, closed=adverse)
    result = []
    # Field restrictions affect ETA and fastest routes, never geometric length.
    weights = impact.multipliers if metric == "time" else None
    for group, group_destinations in destinations.items():
        missing_destinations = not group_destinations or any(
            network.node(point) is None for point in group_destinations
        )
        key = group, metric
        if key not in state.baselines:
            paths = network.distances_to(group_destinations, metric=metric, closed=baseline_unknown)
            reachable = network.distances_to(group_destinations)[0]
            state.baselines[key] = paths, frozenset(nodes.values()).intersection(reachable)
            del reachable
        baseline, baseline_possible = state.baselines[key]
        candidate = network.distances_to(
            group_destinations,
            metric=metric,
            closed=strict,
            penalties=weights,
        )
        possible, _, _ = network.distances_to(group_destinations, closed=adverse)
        before_measures = _route_measurements(nodes.values(), baseline, {}, strict)
        after_measures = _route_measurements(nodes.values(), candidate, impact.multipliers, set())
        for origin in origins:
            node = nodes[origin.point_id]
            before_cost, after_cost = baseline[0].get(node), candidate[0].get(node)
            before_length, before_eta, excluded_arc = before_measures.get(node, (None, None, None))
            possible_unknown = node in possible or (
                before_cost is None and node in baseline_possible
            )
            access_status, reason = _verdict(
                node,
                before_cost,
                after_cost,
                gateway_reachable=node in gateway_distances,
                uncertain=possible_unknown,
                missing_destinations=missing_destinations,
                excluded_arc=excluded_arc,
            )
            after_length, after_eta, _ = after_measures.get(node, (None, None, None))
            before_destination, after_destination = baseline[2].get(node), candidate[2].get(node)
            refs = [
                {
                    **iceberg_ref(origin.point_id, "ORIGIN", _ACCESS_TABLE, input_snapshots),
                    "access_build_version": access_build_version,
                }
            ]
            for key, relation in (
                (before_destination, "BASELINE_DESTINATION"),
                (after_destination, "CANDIDATE_DESTINATION"),
            ):
                if key is not None:
                    refs.append(
                        {
                            **iceberg_ref(key, relation, _ACCESS_TABLE, input_snapshots),
                            "access_build_version": access_build_version,
                        }
                    )
            if excluded_arc:
                refs.append(
                    {
                        **iceberg_ref(
                            excluded_arc[0], "BASELINE_EXCLUDED_ARC", _ROAD_TABLE, input_snapshots
                        ),
                        "direction": excluded_arc[1],
                        "vehicle_profile_id": vehicle_profile_id,
                    }
                )
            result.append(
                {
                    "release_id": release_id,
                    "target_time": target_time,
                    "access_point_id": origin.point_id,
                    "destination_group": group,
                    "vehicle_profile_id": vehicle_profile_id,
                    "access_status": access_status,
                    "comparison_metric": comparison_metric,
                    "baseline_destination_id": before_destination,
                    "candidate_destination_id": after_destination,
                    "baseline_distance_m": before_length,
                    "candidate_distance_m": after_length,
                    "baseline_travel_time_s": before_eta,
                    "candidate_travel_time_s": after_eta,
                    "delta_travel_time_s": (
                        after_eta - before_eta
                        if before_eta is not None and after_eta is not None
                        else None
                    ),
                    "coverage_summary": {
                        "origin_snapped": node is not None,
                        "destination_coverage_complete": not missing_destinations,
                        "external_gateway_reachable": node in gateway_distances,
                        "unverified_corridor_possible": after_cost is None and possible_unknown,
                    },
                    "reason_codes": [reason],
                    "evidence_refs": refs,
                }
            )
    return result
