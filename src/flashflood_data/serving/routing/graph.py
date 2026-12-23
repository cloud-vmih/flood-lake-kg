"""Version-independent, directed road graph with precise links along an edge."""

from collections import ChainMap, defaultdict
from copy import copy
from dataclasses import dataclass
from heapq import heappop, heappush
from itertools import count, pairwise
from math import isfinite

from pyproj import Transformer
from shapely import from_wkb
from shapely.ops import substring, transform

_FOR = Transformer.from_crs(4326, 32648, always_xy=True).transform
_BACK = Transformer.from_crs(32648, 4326, always_xy=True).transform


def project_geometry(geometry):
    return transform(_FOR, geometry)


def snapped_coordinates(geometry_wkb, fraction):
    if geometry_wkb is None or fraction is None or not 0 <= fraction <= 1:
        return None
    line = project_geometry(from_wkb(geometry_wkb))
    if line.is_empty:
        return None
    location = line.interpolate(fraction, normalized=True)
    return _BACK(location.x, location.y)


@dataclass(frozen=True)
class Road:
    edge_id: str
    start: str
    end: str
    length_m: float
    forward_seconds: float | None = None
    reverse_seconds: float | None = None
    forward_allowed: bool = True
    reverse_allowed: bool = True
    geometry_wkb: bytes | None = None
    forward_unknown: bool = False
    reverse_unknown: bool = False
    surface: str | None = None


@dataclass(frozen=True)
class AccessPoint:
    point_id: str
    edge_id: str | None
    fraction: float | None


@dataclass(frozen=True)
class Arc:
    source: tuple
    target: tuple
    road: Road
    direction: str
    start: float
    end: float

    @property
    def key(self):
        return self.road.edge_id, self.direction

    @property
    def distance(self):
        return self.road.length_m * abs(self.end - self.start)

    @property
    def seconds(self):
        seconds = (
            self.road.forward_seconds if self.direction == "forward" else self.road.reverse_seconds
        )
        return None if seconds is None else seconds * abs(self.end - self.start)

    @property
    def access_unknown(self):
        return self.road.forward_unknown if self.direction == "forward" else self.road.reverse_unknown


class Network:
    def __init__(self, roads, points=()):
        roads = tuple(roads)
        self.roads = {road.edge_id: road for road in roads}
        if len(self.roads) != len(roads):
            raise ValueError("duplicate road edge in pinned graph")
        self.outgoing, self.incoming = defaultdict(list), defaultdict(list)
        interior = defaultdict(set)
        for point in points:
            if self.node(point) is not None and 0 < point.fraction < 1:
                interior[point.edge_id].add(point.fraction)
        self._interior = dict(interior)
        for edge_id, road in sorted(self.roads.items()):
            if not isfinite(road.length_m) or road.length_m <= 0:
                raise ValueError("invalid road length")
            cuts = [0.0, *sorted(interior.get(edge_id, ())), 1.0]
            for a, b in pairwise(cuts):
                left = self._node(road, a)
                right = self._node(road, b)
                if road.forward_allowed:
                    self._add(Arc(left, right, road, "forward", a, b))
                if road.reverse_allowed:
                    self._add(Arc(right, left, road, "reverse", b, a))

    def with_stops(self, stops):
        """Split only touched roads, preserving all existing cuts and the cached graph."""
        stops = tuple(stops)
        edges = {p.edge_id for p in stops}
        if not edges:
            return self
        existing = [AccessPoint("", edge, f) for edge in edges for f in self._interior.get(edge, ())]
        patch = Network((self.roads[edge] for edge in edges), [*existing, *stops])
        nodes = patch.outgoing.keys() | patch.incoming.keys()

        def overlay(base, replacement):
            changes = {
                node: [a for a in base.get(node, ()) if a.road.edge_id not in edges]
                + replacement.get(node, [])
                for node in nodes
            }
            return ChainMap(changes, base)

        local = copy(self)
        local._interior = {**self._interior, **patch._interior}
        local.outgoing = overlay(self.outgoing, patch.outgoing)
        local.incoming = overlay(self.incoming, patch.incoming)
        return local

    @staticmethod
    def _node(road, fraction):
        if fraction == 0:
            return ("node", road.start)
        if fraction == 1:
            return ("node", road.end)
        return ("edge", road.edge_id, fraction)

    def node(self, point):
        road = self.roads.get(point.edge_id)
        if road is None or point.fraction is None or not 0 <= point.fraction <= 1:
            return None
        return self._node(road, point.fraction)

    def coordinates(self, point):
        """Give the same snapped position used by the rendered route geometry."""
        road = self.roads.get(point.edge_id)
        return snapped_coordinates(road.geometry_wkb, point.fraction) if road else None

    def _add(self, arc):
        self.outgoing[arc.source].append(arc)
        self.incoming[arc.target].append(arc)

    def _paths(self, starts, *, metric, reverse=False, goal=None, closed=(), penalties=None,
               arc_cost=None, arc_exposure=None):
        blocked = set(closed)
        weights = penalties or {}
        graph = self.incoming if reverse else self.outgoing
        best, links, owners = {}, {}, {}
        queue, sequence = [], count()
        zero = (0.0, 0.0, 0.0) if arc_exposure is not None else 0.0
        for node, owner in sorted(starts, key=lambda item: item[1]):
            if node is not None and node not in best:
                best[node], owners[node] = zero, owner
                heappush(queue, (zero, next(sequence), node))
        while queue:
            current, _, node = heappop(queue)
            if current != best[node]:
                continue
            if node == goal:
                break
            for arc in graph.get(node, ()):
                if arc.key in blocked:
                    continue
                price = arc.distance if metric == "distance" else arc.seconds
                if price is None:
                    continue
                factor = weights.get(arc.key, 1.0)
                if not isfinite(factor) or factor < 1:
                    raise ValueError("invalid route cost multiplier")
                previous = arc.source if reverse else arc.target
                price *= factor
                if arc_cost is not None:
                    price = arc_cost(arc, price)
                    if not isfinite(price) or price < 0:
                        raise ValueError("invalid route arc cost")
                if arc_exposure is None:
                    candidate = current + price
                else:
                    exposure = arc_exposure(arc)
                    if exposure is None:
                        continue
                    priority_m, warning_m = exposure
                    candidate = (current[0] + priority_m, current[1] + warning_m, current[2] + price)
                if previous not in best or candidate < best[previous]:
                    best[previous], links[previous], owners[previous] = candidate, arc, owners[node]
                    heappush(queue, (candidate, next(sequence), previous))
        return best, links, owners

    def distances_to(self, points, *, metric="distance", closed=(), penalties=None):
        starts = [(self.node(point), point.point_id) for point in points]
        return self._paths(starts, metric=metric, closed=closed, penalties=penalties, reverse=True)

    def route(self, start, end, *, metric, closed=(), penalties=None, arc_cost=None,
              travel_multipliers=None, arc_exposure=None):
        origin, target = self.node(start), self.node(end)
        if origin is None or target is None:
            return None
        best, links, _ = self._paths(
            [(origin, start.point_id)], metric=metric, goal=target, closed=closed, penalties=penalties,
            arc_cost=arc_cost, arc_exposure=arc_exposure,
        )
        if target not in best:
            return None
        arcs = []
        while target != origin:
            arc = links[target]
            arcs.append(arc)
            target = arc.source
        arcs.reverse()
        travel_multipliers = travel_multipliers or {}
        seconds = [
            arc.seconds * travel_multipliers.get(arc.key, 1.0) if arc.seconds is not None else None
            for arc in arcs
        ]
        geometries = []
        for arc in arcs:
            if arc.road.geometry_wkb is not None:
                geometry = from_wkb(arc.road.geometry_wkb, on_invalid="ignore")
                if geometry is None or geometry.geom_type != "LineString" or geometry.is_empty:
                    continue
                line = project_geometry(geometry)
                part = substring(line, arc.start, arc.end, normalized=True)
                if part.geom_type == "LineString":
                    geometries.append(list(transform(_BACK, part).coords))
        cost = best[self.node(end)]
        result = {
            "edge_ids": list(dict.fromkeys(arc.road.edge_id for arc in arcs)),
            "ordered_edge_refs": [
                {"edge_id": a.road.edge_id, "direction": a.direction, "from": a.start,
                 "to": a.end, "length_m": a.distance}
                for a in arcs
            ],
            "length_m": sum(arc.distance for arc in arcs),
            "travel_time_s": None if any(value is None for value in seconds) else sum(seconds),
            "cost": cost if arc_exposure is None else cost[2],
            "cost_unit": "m" if metric == "distance" else "s",
            "unknown_access_length_m": sum(a.distance for a in arcs if a.access_unknown),
            "geometry": {"type": "MultiLineString", "coordinates": geometries},
        }
        if arc_exposure is not None:
            result["priority_review_distance_m"], result["warning_distance_m"] = cost[:2]
        return result

    def compare(self, start, end, *, closed=(), penalties=None, travel_multipliers=None):
        shortest = self.route(start, end, metric="distance")
        fastest = self.route(start, end, metric="time")
        risk_aware = self.route(
            start, end, metric="time", closed=closed, penalties=penalties,
            travel_multipliers=travel_multipliers,
        )
        if risk_aware is None:
            risk_aware = self.route(
                start, end, metric="distance", closed=closed, penalties=penalties,
                travel_multipliers=travel_multipliers,
            )
        return {
            "status": "OK" if risk_aware else ("NO_ROUTE" if shortest else "NO_BASELINE_ROUTE"),
            "shortest": shortest,
            "fastest": fastest,
            "risk_aware": risk_aware,
        }
