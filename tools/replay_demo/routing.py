"""Compare directed road routes using one retrospective demo snapshot."""

import heapq
import math
from dataclasses import dataclass
from functools import cached_property
from itertools import chain

RISK_WEIGHTS = {"NOT_FLAGGED": 0.0, "MONITOR": 0.5, "PRIORITY_REVIEW": 1.0}
UNKNOWN_RISK_WEIGHT = 0.75


@dataclass(frozen=True, slots=True)
class _Road:
    edge_id: str
    length_m: float
    basin_ids: tuple[str, ...]
    lines: list


@dataclass(frozen=True, slots=True)
class _Traversal:
    node: str
    road: _Road
    reverse: bool


class RoadRouter:
    """Route between graph nodes. Input geometry follows source-to-target order."""

    def __init__(self, edges: list[dict]):
        self.nodes = tuple(sorted({edge[key] for edge in edges for key in ("source", "target")}))
        self._outgoing: dict[str, list[_Traversal]] = {node: [] for node in self.nodes}
        self._incoming: dict[str, list[_Traversal]] = {node: [] for node in self.nodes}
        self._roads = []
        for edge in sorted(edges, key=lambda edge: edge["id"]):
            length_m = float(edge["length_m"])
            if not math.isfinite(length_m) or length_m < 0:
                raise ValueError(f"Invalid length_m for edge {edge['id']!r}")
            direction = edge["direction"]
            if direction not in {"both", "forward", "reverse"}:
                raise ValueError(f"Invalid direction for edge {edge['id']!r}")
            geometry = edge["geometry"]
            coordinates = geometry["coordinates"]
            lines = [coordinates] if geometry["type"] == "LineString" else coordinates
            road = _Road(edge["id"], length_m, tuple(edge["basin_ids"]), lines)
            self._roads.append(road)
            source, target = edge["source"], edge["target"]
            if direction in {"both", "forward"}:
                self._outgoing[source].append(_Traversal(target, road, False))
                self._incoming[target].append(_Traversal(source, road, False))
            if direction in {"both", "reverse"}:
                self._outgoing[target].append(_Traversal(source, road, True))
                self._incoming[source].append(_Traversal(target, road, True))

    @cached_property
    def default_pair(self) -> tuple[str, str] | None:
        """Choose distinct, reachable nodes in the largest weakly connected component."""
        unseen = set(self.nodes)
        largest_size = 1
        seed = None
        for node in self.nodes:
            if node not in unseen:
                continue
            unseen.remove(node)
            pending = [node]
            size = 0
            while pending:
                current = pending.pop()
                size += 1
                for link in chain(self._outgoing[current], self._incoming[current]):
                    if link.node in unseen:
                        unseen.remove(link.node)
                        pending.append(link.node)
            if size > largest_size:
                largest_size = size
                seed = node
        if seed is None:
            return None

        from_seed, _ = _shortest_paths(seed, self._outgoing)
        destination = max(
            (node for node in from_seed if node != seed),
            key=lambda node: (from_seed[node], node),
            default=seed,
        )
        to_destination, _ = _shortest_paths(destination, self._incoming)
        origin = max(
            (node for node in to_destination if node != destination),
            key=lambda node: (to_destination[node], node),
        )
        return origin, destination

    def compare(
        self,
        origin: str,
        destination: str,
        levels: dict[str, str | None],
        risk_lambda: float = 4.0,
    ) -> dict:
        """Use distance for the baseline and distance with a risk penalty for its alternative."""
        if not math.isfinite(risk_lambda) or risk_lambda < 0:
            raise ValueError("risk_lambda must be finite and nonnegative")
        if not self._roads or not any(level in RISK_WEIGHTS for level in levels.values()):
            return {"status": "NO_DATA", "baseline": None, "risk_aware": None}
        if origin not in self._outgoing or destination not in self._outgoing:
            return {"status": "NO_ROUTE", "baseline": None, "risk_aware": None}
        distances, predecessors = _shortest_paths(origin, self._outgoing, destination=destination)
        if destination not in distances:
            return {"status": "NO_ROUTE", "baseline": None, "risk_aware": None}

        baseline_path = _route_path(origin, destination, predecessors)
        risk_by_edge = {road.edge_id: _road_risk(road, levels) for road in self._roads}
        risk_path = baseline_path
        risk_cost = distances[destination]
        if risk_lambda:
            weights = {}
            for road in self._roads:
                known_weight, unknown = risk_by_edge[road.edge_id]
                risk_weight = max(known_weight, UNKNOWN_RISK_WEIGHT) if unknown else known_weight
                weights[road.edge_id] = road.length_m * (1 + risk_lambda * risk_weight)
            costs, predecessors = _shortest_paths(
                origin, self._outgoing, destination=destination, weights=weights
            )
            risk_path = _route_path(origin, destination, predecessors)
            risk_cost = costs[destination]

        return {
            "status": "OK",
            "baseline": _summarize(baseline_path, distances[destination], risk_by_edge),
            "risk_aware": _summarize(risk_path, risk_cost, risk_by_edge),
        }


def _shortest_paths(
    origin: str,
    links: dict[str, list[_Traversal]],
    *,
    destination: str | None = None,
    weights: dict[str, float] | None = None,
) -> tuple[dict[str, float], dict[str, tuple[str, _Traversal]]]:
    distances = {origin: 0.0}
    predecessors = {}
    queue = [(0.0, origin)]
    while queue:
        distance, node = heapq.heappop(queue)
        if distance != distances[node]:
            continue
        if node == destination:
            break
        for link in links[node]:
            road = link.road
            cost = weights[road.edge_id] if weights is not None else road.length_m
            candidate = distance + cost
            prior = distances.get(link.node)
            if prior is None or candidate < prior:
                distances[link.node] = candidate
                predecessors[link.node] = (node, link)
                heapq.heappush(queue, (candidate, link.node))
    return distances, predecessors


def _route_path(origin: str, destination: str, predecessors: dict) -> list[_Traversal]:
    path = []
    node = destination
    while node != origin:
        node, link = predecessors[node]
        path.append(link)
    path.reverse()
    return path


def _road_risk(road: _Road, levels: dict[str, str | None]) -> tuple[float, bool]:
    known_weight = 0.0
    unknown = not road.basin_ids
    for basin_id in road.basin_ids:
        weight = RISK_WEIGHTS.get(levels.get(basin_id))
        if weight is None:
            unknown = True
        else:
            known_weight = max(known_weight, weight)
    return known_weight, unknown


def _summarize(
    path: list[_Traversal], cost: float, risk_by_edge: dict[str, tuple[float, bool]]
) -> dict:
    if not math.isfinite(cost):
        raise ValueError("Computed route cost exceeds the supported numeric range")
    edge_ids = []
    coordinates = []
    length_m = exposed_length_m = unknown_length_m = 0.0
    for link in path:
        road = link.road
        edge_ids.append(road.edge_id)
        length_m += road.length_m
        known_weight, unknown = risk_by_edge[road.edge_id]
        if known_weight > 0:
            exposed_length_m += road.length_m
        if unknown:
            unknown_length_m += road.length_m
        if link.reverse:
            coordinates.extend(
                [list(point) for point in reversed(line)] for line in reversed(road.lines)
            )
        else:
            coordinates.extend([list(point) for point in line] for line in road.lines)
    return {
        "length_m": length_m,
        "exposed_length_m": exposed_length_m,
        "unknown_length_m": unknown_length_m,
        "cost": cost,
        "edge_ids": edge_ids,
        "geometry": {"type": "MultiLineString", "coordinates": coordinates},
    }
