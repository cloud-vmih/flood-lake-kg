"""Time-aware scenario evidence and multi-destination reachability."""

from dataclasses import dataclass
from math import isfinite

_DIRECTIONS = ("forward", "reverse")
_RISK = {"PRIORITY_REVIEW": 1.0, "MONITOR": 0.5, "NOT_FLAGGED": 0.0}


@dataclass(frozen=True)
class Condition:
    state: str
    risk_penalty: float | None
    evidence_id: str | None = None
    travel_multiplier: float = 1.0


def build_conditions(evidence, *, as_of, target, vehicle, risks=None, hypothetical=(), replay=False):
    """Use available evidence, with most recent applicable versions overriding earlier reports."""
    eligible = {}
    for row in evidence:
        if (
            row["review_status"] != "matched" or not row.get("road_edge_id")
            or row.get("vehicle_profile_id") not in (None, vehicle)
            or (not replay and row["available_at"] > as_of)
            or row["valid_from"] > target
            or (row.get("valid_to") is not None and target >= row["valid_to"])
        ):
            continue
        directions = _DIRECTIONS if row.get("direction") in (None, "both") else (row["direction"],)
        for direction in directions:
            key = row["road_edge_id"], direction
            # A conflict at the same effective and publication time retains the restrictive status.
            rank = (
                row["valid_from"], row["available_at"],
                {"OPEN": 0, "RESTRICTED": 1, "CLOSED": 2}[row["status"]],
                row["evidence_id"],
            )
            if key not in eligible or rank > eligible[key][0]:
                eligible[key] = rank, row
    risk = risks or {}
    conditions = {
        (edge, direction): Condition("unknown", weight)
        for edge, weight in risk.items() for direction in _DIRECTIONS
    }
    for key, (_, row) in eligible.items():
        state = {
            "OPEN": "open_confirmed", "CLOSED": "closed_confirmed",
            "RESTRICTED": "restricted_confirmed",
        }[row["status"]]
        multiplier = row.get("travel_time_multiplier") or 1.0
        if not isfinite(multiplier) or multiplier < 1:
            raise ValueError("invalid road-status travel time multiplier")
        conditions[key] = Condition(state, risk.get(key[0]), row["evidence_id"], multiplier)
    for key in hypothetical:
        if conditions.get(key, Condition("unknown", None)).state != "closed_confirmed":
            conditions[key] = Condition("closed_hypothetical", risk.get(key[0]))
    return conditions


def basin_risks(assessments, links):
    """Return the highest comparable risk, retaining an unknown result if a linked basin is missing."""
    by_basin = {}
    for row in assessments:
        key = row["basin_id"], row["basin_version"]
        if key in by_basin:
            raise ValueError("multiple primary assessments per basin in the selected set")
        value = _RISK.get(str(row.get("priority_level", "")).upper())
        status = str(row.get("data_status", "")).upper()
        by_basin[key] = value if status in {"OK", "COMPLETE", "FULL"} else None
    by_edge = {}
    for link in links:
        by_edge.setdefault(link["road_edge_id"], set()).add((link["basin_id"], link["basin_version"]))
    return {
        edge: (max(values) if None not in values else (1.0 if 1.0 in values else None))
        for edge, basins in by_edge.items()
        if (values := {by_basin.get(basin) for basin in basins})
    }


def route_policy(conditions, *, risk_factor, unknown_weight):
    blocked = {key for key, item in conditions.items() if item.state.startswith("closed_")}
    penalties = {
        key: item.travel_multiplier * (
            1 + risk_factor * (unknown_weight if item.risk_penalty is None else item.risk_penalty)
        )
        for key, item in conditions.items()
    }
    return blocked, penalties


def evaluate_accessibility(network, origins, groups, gateways, closed, travel_multipliers=None):
    """Compare accessibility before and after closures; avoid claiming isolation at scope exits."""
    gateway_distances, _, _ = network.distances_to(gateways, closed=closed)
    unknown_access = {
        arc.key for outgoing in network.outgoing.values() for arc in outgoing if arc.access_unknown
    }
    result = []
    for group, destinations in groups.items():
        unresolved_target = any(network.node(point) is None for point in destinations)
        baseline, _, baseline_owners = network.distances_to(destinations)
        scenario, _, scenario_owners = network.distances_to(destinations, closed=closed)
        known_baseline = baseline
        known_scenario = scenario
        if unknown_access:
            known_baseline, _, _ = network.distances_to(destinations, closed=unknown_access)
            known_scenario, _, _ = network.distances_to(
                destinations, closed=set(closed) | unknown_access,
            )
        baseline_time, _, _ = network.distances_to(destinations, metric="time")
        scenario_time, _, _ = network.distances_to(
            destinations, metric="time", closed=closed, penalties=travel_multipliers,
        )
        for point in origins:
            node = network.node(point)
            prior, current = baseline.get(node), scenario.get(node)
            if node is None or not destinations:
                status = "unknown"
            elif prior is None:
                status = "unknown" if unresolved_target or node in gateway_distances else "baseline_disconnected"
            elif current is None:
                status = "unknown" if (
                    unresolved_target or node not in known_baseline or node in gateway_distances
                ) else "isolated_in_scenario"
            elif node not in known_scenario:
                status = "unknown"
            elif current > prior + 1e-7 or (
                node in baseline_time and node in scenario_time
                and scenario_time[node] > baseline_time[node] + 1e-7
            ):
                status = "detour"
            else:
                status = "reachable"
            result.append({
                "access_point_id": point.point_id, "destination_group": group,
                "access_status": status, "baseline_distance_m": prior, "scenario_distance_m": current,
                "baseline_destination_id": baseline_owners.get(node),
                "scenario_destination_id": scenario_owners.get(node),
                "baseline_travel_time_s": baseline_time.get(node),
                "scenario_travel_time_s": scenario_time.get(node),
            })
    return result
