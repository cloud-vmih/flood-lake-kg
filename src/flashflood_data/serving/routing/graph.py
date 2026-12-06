"""Version-independent, directed road graph with precise links along an edge."""

from collections import defaultdict
from dataclasses import dataclass
from heapq import heappop, heappush
from itertools import count, pairwise
from math import isfinite

from pyproj import Transformer
from shapely import from_wkb
from shapely.ops import substring, transform

_FOR = Transformer.from_crs(4326, 32648, always_xy=True).transform
_BACK = Transformer.from_crs(32648, 4326, always_xy=True).transform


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
        for edge_id, road in sorted(self.roads.items()):
            if not isfinite(road.length_m) or road.length_m <= 0:
                raise ValueError("invalid road length")
            cuts = [0.0, *sorted(interior[edge_id]), 1.0]
            for a, b in pairwise(cuts):
                left = self._node(road, a)
                right = self._node(road, b)
                if road.forward_allowed:
                    self._add(Arc(left, right, road, "forward", a, b))
                if road.reverse_allowed:
                    self._add(Arc(right, left, road, "reverse", b, a))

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

    def _add(self, arc):
        self.outgoing[arc.source].append(arc)
        self.incoming[arc.target].append(arc)

    def _paths(self, starts, *, metric, reverse=False, goal=None, closed=(), penalties=None):
        blocked = set(closed)
        weights = penalties or {}
        graph = self.incoming if reverse else self.outgoing
        best, links, owners = {}, {}, {}
        queue, sequence = [], count()
        for node, owner in sorted(starts, key=lambda item: item[1]):
            if node is not None and node not in best:
                best[node], owners[node] = 0.0, owner
                heappush(queue, (0.0, next(sequence), node))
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
                candidate = current + price * factor
                if candidate < best.get(previous, float("inf")):
                    best[previous], links[previous], owners[previous] = candidate, arc, owners[node]
                    heappush(queue, (candidate, next(sequence), previous))
        return best, links, owners

    def distances_to(self, points, *, metric="distance", closed=(), penalties=None):
        starts = [(self.node(point), point.point_id) for point in points]
        return self._paths(starts, metric=metric, closed=closed, penalties=penalties, reverse=True)

    def route(self, start, end, *, metric, closed=(), penalties=None):
        origin, target = self.node(start), self.node(end)
        if origin is None or target is None:
            return None
        best, links, _ = self._paths(
            [(origin, start.point_id)], metric=metric, goal=target, closed=closed, penalties=penalties,
        )
        if target not in best:
            return None
        arcs = []
        while target != origin:
            arc = links[target]
            arcs.append(arc)
            target = arc.source
        arcs.reverse()
        seconds = [arc.seconds for arc in arcs]
        geometries = []
        for arc in arcs:
            if arc.road.geometry_wkb is not None:
                line = transform(_FOR, from_wkb(arc.road.geometry_wkb))
                part = substring(line, arc.start, arc.end, normalized=True)
                if part.geom_type == "LineString":
                    geometries.append(list(transform(_BACK, part).coords))
        return {
            "edge_ids": list(dict.fromkeys(arc.road.edge_id for arc in arcs)),
            "ordered_edge_refs": [
                {"edge_id": a.road.edge_id, "direction": a.direction, "from": a.start,
                 "to": a.end, "length_m": a.distance}
                for a in arcs
            ],
            "length_m": sum(arc.distance for arc in arcs),
            "travel_time_s": None if any(value is None for value in seconds) else sum(seconds),
            "cost": best[self.node(end)],
            "cost_unit": "m" if metric == "distance" else "s",
            "unknown_access_length_m": sum(a.distance for a in arcs if a.access_unknown),
            "geometry": {"type": "MultiLineString", "coordinates": geometries},
        }

    def compare(self, start, end, *, closed=(), penalties=None):
        shortest = self.route(start, end, metric="distance")
        fastest = self.route(start, end, metric="time")
        risk_aware = self.route(start, end, metric="time", closed=closed, penalties=penalties)
        if risk_aware is None:
            risk_aware = self.route(start, end, metric="distance", closed=closed, penalties=penalties)
        return {
            "status": "OK" if risk_aware else ("NO_ROUTE" if shortest else "NO_BASELINE_ROUTE"),
            "shortest": shortest,
            "fastest": fastest,
            "risk_aware": risk_aware,
        }
