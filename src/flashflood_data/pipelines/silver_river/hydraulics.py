"""Bounded, component-wide topology matching on an immutable DEM routing grid.

Candidate pruning never establishes uniqueness: exhausting any search budget returns
nullable diagnostics. Source geometry, node identities and reach lengths are untouched.
"""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from itertools import pairwise
from pathlib import Path

import numpy as np
from pyproj import CRS, Transformer
from pyproj.exceptions import CRSError
from shapely import wkb
from shapely.geometry import LineString, MultiLineString, Point
from shapely.ops import linemerge
from shapely.ops import transform as transform_geometry

_METHOD = "dem_d8_topology_snap_v1"


@dataclass(frozen=True)
class HydraulicPolicy:
    """Pinned matching and QA thresholds; these defaults do not approve a rollout."""

    source_crs: str = "EPSG:4326"
    search_radius_m: float = 100.0
    min_contributing_area_km2: float = 0.1
    max_candidates_per_node: int = 64
    max_candidate_cells: int = 1_000_000
    max_assignment_states: int = 100_000
    max_trace_steps: int = 100_000
    max_total_trace_cells: int = 1_000_000
    max_corridor_deviation_m: float = 100.0
    max_conditioning_delta_m: float = 10.0
    max_profile_ascent_m: float = 5.0
    max_profile_rise_m: float = 2.0
    ambiguity_margin: float = 0.01
    distance_weight: float = 1.0
    corridor_weight: float = 1.0
    algorithm_version: str = "topology_match_v1"
    allow_local_domain_metrics: bool = False
    min_path_length_ratio: float = 0.5
    max_path_length_ratio: float = 2.0
    max_shared_confluence_length_m: float = 0.0

    def __post_init__(self):
        if not isinstance(self.allow_local_domain_metrics, bool):
            raise TypeError("allow_local_domain_metrics must be boolean")
        try:
            CRS.from_user_input(self.source_crs)
        except CRSError as exc:
            raise ValueError("invalid source CRS") from exc
        for name in (
            "search_radius_m",
            "min_contributing_area_km2",
            "max_corridor_deviation_m",
            "max_conditioning_delta_m",
            "max_profile_ascent_m",
            "max_profile_rise_m",
            "ambiguity_margin",
            "distance_weight",
            "corridor_weight",
            "min_path_length_ratio",
            "max_path_length_ratio",
            "max_shared_confluence_length_m",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not math.isfinite(value) or value < 0:
                raise ValueError(f"{name} must be finite and nonnegative")
        if self.search_radius_m <= 0 or self.distance_weight + self.corridor_weight <= 0:
            raise ValueError("search radius and combined score weights must be positive")
        if not 0 < self.min_path_length_ratio <= self.max_path_length_ratio:
            raise ValueError("path length ratios must be positive and ordered")
        for name in (
            "max_candidates_per_node",
            "max_candidate_cells",
            "max_assignment_states",
            "max_trace_steps",
            "max_total_trace_cells",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if not isinstance(self.algorithm_version, str) or not self.algorithm_version.strip():
            raise ValueError("algorithm_version must be pinned")


def _grid(value):
    if isinstance(value, (dict, str, Path)):
        from flashflood_data.shared.geospatial.hydrology import load_routing_artifact

        value = load_routing_artifact(value)
    raw = np.asarray(value.original_dem)
    if raw.ndim != 2 or not raw.size:
        raise ValueError("routing grid must be a nonempty 2D DEM")
    for name in ("conditioned_dem", "flow_direction", "flow_accumulation", "valid_mask"):
        if np.asarray(getattr(value, name)).shape != raw.shape:
            raise ValueError("routing grid shapes differ")
    crs = CRS.from_user_input(value.crs)
    if not crs.is_projected or any(
        abs(a.unit_conversion_factor - 1) > 1e-9 for a in crs.axis_info[:2]
    ):
        raise ValueError("routing grid requires a projected metric CRS")
    manifest = getattr(value, "manifest", None) or {}
    vertical_unit = manifest.get(
        "vertical_unit", manifest.get("policy", {}).get("vertical_unit", "m")
    )
    if vertical_unit not in ("m", "metre", "meter"):
        raise ValueError("routing DEM vertical unit must be metres")
    return value


def _affine(g):
    from affine import Affine

    return g.transform if isinstance(g.transform, Affine) else Affine(*g.transform[:6])


def _xy(g, cell):
    row, col = cell
    x, y = _affine(g) * (col + 0.5, row + 0.5)
    return float(x), float(y)


def _line(reach):
    geom = reach.get("geometry")
    if geom is None and reach.get("geometry_wkb") is not None:
        geom = wkb.loads(bytes(reach["geometry_wkb"]))
    if geom is None:
        coords = reach.get("source_coordinates", reach.get("coordinates"))
        if coords is None:
            raise ValueError("reach requires source geometry or coordinates")
        geom = LineString(coords)
    if isinstance(geom, MultiLineString):
        geom = linemerge(geom)
    if not isinstance(geom, LineString) or geom.is_empty:
        raise ValueError("reach geometry must be a connected line")
    return geom


def _reaches(reaches):
    rows = sorted((dict(r) for r in reaches), key=lambda r: str(r["river_reach_id"]))
    ids = [r["river_reach_id"] for r in rows]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate river reach business key")
    adjacency = {}
    for r in rows:
        u, d = r["upstream_node_id"], r["downstream_node_id"]
        if u == d:
            raise ValueError("invalid topology: self loop")
        adjacency.setdefault(u, set()).add(d)
        adjacency.setdefault(d, set())
    # Kahn traversal avoids recursion limits on long river components.
    indegree = dict.fromkeys(adjacency, 0)
    for targets in adjacency.values():
        for d in targets:
            indegree[d] += 1
    queue = [n for n, count in indegree.items() if count == 0]
    seen = 0
    while queue:
        u = queue.pop()
        seen += 1
        for d in adjacency[u]:
            indegree[d] -= 1
            if indegree[d] == 0:
                queue.append(d)
    if seen != len(adjacency):
        raise ValueError("invalid topology: directed cycle")
    return rows


def _nodes_from_reaches(reaches):
    coords = {}
    for r in reaches:
        line = _line(r)
        for node, point in (
            (r["upstream_node_id"], line.coords[0]),
            (r["downstream_node_id"], line.coords[-1]),
        ):
            point = tuple(float(v) for v in point[:2])
            if node in coords and not np.allclose(coords[node], point, rtol=0, atol=1e-9):
                raise ValueError(f"inconsistent node coordinates: {node}")
            coords[node] = point
    return [{"node_id": n, "coordinates": c} for n, c in coords.items()]


def _manifest(g):
    return getattr(g, "manifest", None) or {}


def _domain_complete(g):
    manifest = _manifest(g)
    return manifest.get("domain_complete", manifest.get("accumulation_scope") == "complete_domain")


def _trace(g, start, target, policy):
    """Return target-proven D8 cells, stopping on coverage, loops and budgets."""
    from flashflood_data.shared.geospatial.hydrology import trace_flow_path

    trace = trace_flow_path(g, start, target, max_steps=policy.max_trace_steps)
    cells = list(trace.cells)
    reason = {
        "flow_cycle": "path_loop",
        "no_flow": "wrong_branch",
        "max_steps": "trace_budget_exceeded",
    }.get(trace.reason_code, trace.reason_code)
    if any(not np.isfinite(g.original_dem[c]) for c in cells):
        reason = "nodata"
    elif trace.reached:
        if len(cells) == 1:
            reason = "node_collapse"
        elif trace.boundary_touched or (
            not _domain_complete(g) and not policy.allow_local_domain_metrics
        ):
            reason = "boundary_hit"
        else:
            reason = None
    return cells, trace.length_m, reason


def _components(nodes, reaches):
    adjacency = {n: set() for n in nodes}
    for r in reaches:
        u, d = r["upstream_node_id"], r["downstream_node_id"]
        adjacency[u].add(d)
        adjacency[d].add(u)
    pending = set(nodes)
    while pending:
        todo, component = [min(pending, key=str)], set()
        while todo:
            n = todo.pop()
            if n not in component:
                component.add(n)
                todo.extend(adjacency[n] - component)
        pending -= component
        yield sorted(component, key=str)


def _candidates(g, point, policy):
    affine = _affine(g)
    x, y = point
    col, row = (~affine) * (x, y)
    h, w = g.original_dem.shape
    if not (0 <= row < h and 0 <= col < w):
        return [], "outside_coverage"
    area = abs(affine.a * affine.e - affine.b * affine.d)
    if not math.isfinite(area) or area <= 0:
        raise ValueError("invalid routing grid transform")
    # Inverse affine norm bounds the disk even on a rotated/sheared grid.
    inverse = ~affine
    dc = math.ceil(policy.search_radius_m * math.hypot(inverse.a, inverse.b)) + 1
    dr = math.ceil(policy.search_radius_m * math.hypot(inverse.d, inverse.e)) + 1
    rows = range(max(0, int(row) - dr), min(h, int(row) + dr + 1))
    cols = range(max(0, int(col) - dc), min(w, int(col) + dc + 1))
    if len(rows) * len(cols) > policy.max_candidate_cells:
        return [], "candidate_budget_exceeded"
    candidates, any_valid = [], False
    for r in rows:
        for c in cols:
            cell = (r, c)
            px, py = _xy(g, cell)
            distance = math.hypot(px - x, py - y)
            if distance > policy.search_radius_m:
                continue
            if not g.valid_mask[cell] or not np.isfinite(g.original_dem[cell]):
                continue
            any_valid = True
            accumulation = float(g.flow_accumulation[cell])
            if (
                not math.isfinite(accumulation)
                or accumulation * area / 1e6 < policy.min_contributing_area_km2
            ):
                continue
            candidates.append((cell, distance))
            if len(candidates) > policy.max_candidates_per_node:
                return [], "candidate_budget_exceeded"
    candidates.sort(key=lambda c: (c[1], c[0]))
    return candidates, None if candidates else ("no_channel_candidate" if any_valid else "nodata")


def _path_length_ratio(length, source_length):
    return length / source_length if math.isfinite(source_length) and source_length > 0 else None


def _acceptable_path_length(ratio, policy):
    return (
        ratio is not None and policy.min_path_length_ratio <= ratio <= policy.max_path_length_ratio
    )


def _path_overlap(left, right, grid, policy):
    """Allow only a bounded shared suffix for incoming reaches at the same junction."""
    u, d, cells = left
    other_u, other_d, other_cells = right
    overlap = set(cells).intersection(other_cells)
    if not overlap:
        return None
    endpoints = {u: cells[0], d: cells[-1]}
    other_endpoints = {other_u: other_cells[0], other_d: other_cells[-1]}
    overlap.difference_update(
        endpoints[key]
        for key in endpoints.keys() & other_endpoints.keys()
        if endpoints[key] == other_endpoints[key]
    )
    if not overlap:
        return None
    if d == other_d and policy.max_shared_confluence_length_m > 0:
        last = cells[-1]
        length = 0.0
        for a, b in zip(reversed(cells[1:-1]), reversed(other_cells[1:-1])):
            if a != b:
                break
            length += math.dist(_xy(grid, a), _xy(grid, last))
            if length > policy.max_shared_confluence_length_m:
                break
            overlap.discard(a)
            if not overlap:
                return "split_confluence"
            last = a
    return "wrong_branch"


def _solve_component(component, edges, candidates, g, lines, policy):
    from flashflood_data.shared.geospatial.hydrology import trace_flow_path

    order = sorted(component, key=lambda n: (len(candidates[n]), str(n)))
    assignment, solutions, cache, failures = {}, [], {}, set()
    states, exhausted, traced_cells = 0, False, 0
    trace_exhausted = False
    routes = {}
    source_lengths = {reach_id: line.length for reach_id, line in lines.items()}
    neighbors = {n: set() for n in component}
    for r in edges:
        u, d = r["upstream_node_id"], r["downstream_node_id"]
        neighbors[u].add(d)
        neighbors[d].add(u)

    def pair(r, a, b):
        nonlocal traced_cells, trace_exhausted
        key = (r["river_reach_id"], a, b)
        if key not in cache:
            if a not in routes:
                remaining = policy.max_total_trace_cells - traced_cells
                if remaining <= 0:
                    trace_exhausted = True
                    return [], 0.0, "trace_budget_exceeded", 0.0
                # D8 has one successor per cell. Index this route once instead of
                # walking it again for every candidate downstream cell.
                route = trace_flow_path(
                    g, a, (-1, -1), max_steps=min(policy.max_trace_steps, remaining)
                )
                traced_cells += len(route.cells)
                if traced_cells > policy.max_total_trace_cells:
                    trace_exhausted = True
                    return [], 0.0, "trace_budget_exceeded", 0.0
                routes[a] = set(route.cells), route.reason_code
            reachable, terminal = routes[a]
            if b not in reachable:
                reason = {
                    "flow_cycle": "path_loop",
                    "no_flow": "wrong_branch",
                    "max_steps": "trace_budget_exceeded",
                }.get(terminal, terminal)
                return [], 0.0, reason, 0.0
            if (
                traced_cells >= policy.max_total_trace_cells
                or len(cache) >= policy.max_assignment_states
            ):
                trace_exhausted = True
                return [], 0.0, "trace_budget_exceeded", 0.0
            cells, length, error = _trace(g, a, b, policy)
            traced_cells += len(cells)
            if traced_cells > policy.max_total_trace_cells:
                trace_exhausted = True
                return [], 0.0, "trace_budget_exceeded", 0.0
            deviation = (
                max(lines[r["river_reach_id"]].distance(Point(_xy(g, c))) for c in cells)
                if error is None
                else 0.0
            )
            if error is None and deviation > policy.max_corridor_deviation_m:
                error = "wrong_branch"
            if error is None and not _acceptable_path_length(
                _path_length_ratio(length, source_lengths[r["river_reach_id"]]), policy
            ):
                error = "path_length_out_of_range"
            cache[key] = cells, length, error, deviation
        return cache[key]

    def visit(index, score, completed, interior):
        nonlocal states, exhausted
        if len(solutions) == 2 and score > solutions[-1][0]:
            return
        states += 1
        if states > policy.max_assignment_states:
            exhausted = True
            return
        if index == len(order):
            solutions.append((score, dict(assignment)))
            solutions.sort(key=lambda s: (s[0], tuple(s[1][n][0] for n in order)))
            del solutions[2:]
            return
        n = min(
            (node for node in order if node not in assignment),
            key=lambda node: (
                -len(neighbors[node] & assignment.keys()),
                -len(neighbors[node]),
                len(candidates[node]),
                str(node),
            ),
        )
        branches = []
        for cell, distance in candidates[n]:
            if exhausted or trace_exhausted:
                return
            extra = policy.distance_weight * distance / policy.search_radius_m
            if len(solutions) == 2 and score + extra > solutions[-1][0]:
                break  # candidates are ordered by distance
            if any(v[0] == cell for v in assignment.values()):
                failures.add("node_collapse")
                continue
            if cell in interior:
                failures.add("wrong_branch")
                continue
            assignment[n] = (cell, distance)
            valid, new_paths, new_interior = True, [], set()
            for r in edges:
                u, d = r["upstream_node_id"], r["downstream_node_id"]
                if n not in (u, d) or u not in assignment or d not in assignment:
                    continue
                cells, _, error, deviation = pair(r, assignment[u][0], assignment[d][0])
                if error:
                    failures.add(error)
                    valid = False
                    break
                path = (u, d, cells)
                path_interior = set(cells[1:-1])
                if any(value[0] in path_interior for value in assignment.values()) or any(
                    _path_overlap(path, previous, g, policy) == "wrong_branch"
                    for previous in (*completed, *new_paths)
                ):
                    failures.add("wrong_branch")
                    valid = False
                    break
                new_paths.append(path)
                new_interior.update(path_interior)
                extra += policy.corridor_weight * deviation / policy.search_radius_m
            if valid:
                branches.append((extra, cell, distance, new_paths, new_interior))
            del assignment[n]

        # Explore the cheapest compatible branch first so the two best complete
        # scores can bound the remaining search earlier.
        for extra, cell, distance, new_paths, new_interior in sorted(branches):
            if exhausted or trace_exhausted:
                return
            if len(solutions) == 2 and score + extra > solutions[-1][0]:
                break
            assignment[n] = (cell, distance)
            visit(index + 1, score + extra, (*completed, *new_paths), interior | new_interior)
            del assignment[n]

    visit(0, 0.0, (), set())
    if trace_exhausted:
        reason = "trace_budget_exceeded"
    elif exhausted:
        reason = "assignment_budget_exceeded"
    elif not solutions:
        reason = next(
            (
                r
                for r in (
                    "trace_budget_exceeded",
                    "nodata",
                    "path_loop",
                    "boundary_hit",
                    "node_collapse",
                    "wrong_branch",
                    "path_length_out_of_range",
                )
                if r in failures
            ),
            "ambiguous_snap",
        )
    elif len(solutions) > 1 and solutions[1][0] - solutions[0][0] <= policy.ambiguity_margin:
        reason = "ambiguous_snap"
    else:
        reason = None
    return reason, solutions


def match_nodes(nodes, reaches, routing_manifest, policy):
    """Solve each connected component jointly; return deterministic node diagnostics.

    All candidate assignments are considered within explicit budgets. The best and
    runner-up *complete* assignments establish ambiguity, never accumulation alone.
    """
    g, rows = _grid(routing_manifest), _reaches(reaches)
    transformer = Transformer.from_crs(policy.source_crs, g.crs, always_xy=True)
    original, points = {}, {}
    for node in nodes:
        node_id = node.get("node_id", node.get("river_node_id"))
        coord = node.get("coordinates", node.get("original_coordinates"))
        if coord is None:
            coord = (node.get("longitude", node.get("x")), node.get("latitude", node.get("y")))
        coord = tuple(float(v) for v in coord[:2])
        if not all(math.isfinite(v) for v in coord):
            raise ValueError("node coordinates must be finite")
        if node_id in original and original[node_id] != coord:
            raise ValueError(f"inconsistent node coordinates: {node_id}")
        original[node_id] = coord
        points[node_id] = transformer.transform(*coord)
    source_nodes = _nodes_from_reaches(rows)
    for node in source_nodes:
        node_id, coords = node["node_id"], node["coordinates"]
        if node_id in original and not np.allclose(original[node_id], coords, rtol=0, atol=1e-9):
            raise ValueError(f"inconsistent node coordinates: {node_id}")
    for r in rows:
        if r["upstream_node_id"] not in points or r["downstream_node_id"] not in points:
            raise ValueError("reach references missing node")
    lines = {r["river_reach_id"]: transform_geometry(transformer.transform, _line(r)) for r in rows}
    candidates, errors, diagnostics = {}, {}, {}
    for n in sorted(points, key=str):
        candidates[n], errors[n] = _candidates(g, points[n], policy)
        diagnostics[n] = {
            "node_id": n,
            "original_coordinates": original[n],
            "snapped_coordinates": None,
            "cell": None,
            "snap_distance_m": None,
            "candidate_count": len(candidates[n]),
            "score": None,
            "quality_status": "unavailable",
            "reason_code": errors[n],
            "hydrology_artifact_id": _manifest(g).get("artifact_id", _manifest(g).get("signature")),
            "matching_policy": asdict(policy),
            "accumulation_scope": _manifest(g).get(
                "accumulation_scope",
                "complete_domain" if _domain_complete(g) else "local_to_domain",
            ),
        }
    for component in _components(points, rows):
        edges = [r for r in rows if r["upstream_node_id"] in component]
        reason = next((errors[n] for n in component if errors[n]), None)
        if reason:
            for n in component:
                diagnostics[n]["reason_code"] = reason
            continue
        # A component too deep for a safe native recursion is unresolved, never greedy.
        if len(component) > 200:
            for n in component:
                diagnostics[n]["reason_code"] = "assignment_budget_exceeded"
            continue
        reason, solutions = _solve_component(component, edges, candidates, g, lines, policy)
        for n in component:
            diag = diagnostics[n]
            diag["reason_code"] = reason
            diag["quality_status"] = "warning" if reason else "passed"
            if not reason:
                cell, distance = solutions[0][1][n]
                diag.update(
                    cell=cell,
                    snapped_coordinates=_xy(g, cell),
                    snap_distance_m=distance,
                    score=solutions[0][0],
                )
    return [diagnostics[n] for n in sorted(diagnostics, key=str)]


def trace_reaches(reaches, node_diagnostics, routing_manifest, policy):
    """Measure elevations on raw DEM and lengths along verified metric D8 paths."""
    g = _grid(routing_manifest)
    nodes = {n["node_id"]: n for n in node_diagnostics}
    transformer = Transformer.from_crs(policy.source_crs, g.crs, always_xy=True)
    result = []
    for r in _reaches(reaches):
        u, d = nodes[r["upstream_node_id"]], nodes[r["downstream_node_id"]]
        diagnostic = {
            "river_reach_id": r["river_reach_id"],
            "upstream_node_id": r["upstream_node_id"],
            "downstream_node_id": r["downstream_node_id"],
            "hydraulic_method": _METHOD,
            "hydraulic_quality_status": "warning",
            "hydraulic_reason_code": None,
            "elevation_drop_m": None,
            "channel_slope_m_m": None,
            "dem_path_length_m": None,
            "path_length_ratio": None,
            "raw_elevation_drop_m": None,
            "routing_elevation_drop_m": None,
            "path_cells": [],
            "path_coordinates": [],
            "original_profile_m": [],
            "conditioned_profile_m": [],
            "hydrology_artifact_id": _manifest(g).get("artifact_id", _manifest(g).get("signature")),
            "matching_policy": asdict(policy),
            "accumulation_scope": _manifest(g).get(
                "accumulation_scope",
                "complete_domain" if _domain_complete(g) else "local_to_domain",
            ),
        }
        reason = u.get("reason_code") or d.get("reason_code")
        if reason or u.get("cell") is None or d.get("cell") is None:
            diagnostic["hydraulic_reason_code"] = reason or "ambiguous_snap"
            result.append(diagnostic)
            continue
        cells, length, reason = _trace(g, tuple(u["cell"]), tuple(d["cell"]), policy)
        line = transform_geometry(transformer.transform, _line(r))
        deviation = max((line.distance(Point(_xy(g, c))) for c in cells), default=0.0)
        if reason is None and deviation > policy.max_corridor_deviation_m:
            reason = "wrong_branch"
        ratio = _path_length_ratio(length, line.length) if reason is None else None
        if reason is None and not _acceptable_path_length(ratio, policy):
            reason = "path_length_out_of_range"
        if reason is None and any(
            tuple(n["cell"]) in cells[1:-1]
            for key, n in nodes.items()
            if key not in (u["node_id"], d["node_id"]) and n.get("cell") is not None
        ):
            reason = "wrong_branch"
        raw = [float(g.original_dem[c]) for c in cells]
        conditioned = [float(g.conditioned_dem[c]) for c in cells]
        diagnostic.update(
            path_cells=cells,
            path_coordinates=[_xy(g, c) for c in cells],
            original_profile_m=raw,
            conditioned_profile_m=conditioned,
            max_corridor_deviation_m=deviation,
            path_length_ratio=ratio,
        )
        if reason:
            diagnostic["hydraulic_reason_code"] = reason
            result.append(diagnostic)
            continue
        drop, routing_drop = raw[0] - raw[-1], conditioned[0] - conditioned[-1]
        ascent = sum(max(b - a, 0.0) for a, b in pairwise(raw))
        rise = max((max(b - a, 0.0) for a, b in pairwise(raw)), default=0.0)
        delta = max(abs(a - b) for a, b in zip(raw, conditioned))
        diagnostic.update(
            dem_path_length_m=length,
            raw_elevation_drop_m=drop,
            routing_elevation_drop_m=routing_drop,
            max_conditioning_delta_m=delta,
            profile_total_ascent_m=ascent,
            profile_max_rise_m=rise,
        )
        if drop < 0:
            reason = "negative_physical_drop"
        elif not all(math.isfinite(v) for v in conditioned):
            reason = "nodata"
        elif delta > policy.max_conditioning_delta_m:
            reason = "excessive_conditioning"
        elif ascent > policy.max_profile_ascent_m or rise > policy.max_profile_rise_m:
            reason = "original_profile_anomaly"
        elif length <= 0:
            reason = "node_collapse"
        elif drop == 0:
            reason = "flat_or_waterbody"
        if reason is None or reason == "flat_or_waterbody":
            diagnostic.update(elevation_drop_m=drop, channel_slope_m_m=drop / length)
        if reason is None and not _domain_complete(g):
            reason = "boundary_limited_accumulation"
        diagnostic["hydraulic_reason_code"] = reason
        diagnostic["hydraulic_quality_status"] = "warning" if reason else "passed"
        result.append(diagnostic)
    # Independently guard topology when diagnostics came from an external caller.
    completed, occupied, conflicts, split = {}, {}, set(), set()
    for diagnostic in result:
        if diagnostic["dem_path_length_m"] is None:
            continue
        cells = diagnostic["path_cells"]
        reach_id = diagnostic["river_reach_id"]
        path = (diagnostic["upstream_node_id"], diagnostic["downstream_node_id"], cells)
        other_ids = {other_id for cell in cells for other_id in occupied.get(cell, ())}
        for other_id in other_ids:
            overlap = _path_overlap(path, completed[other_id], g, policy)
            if overlap == "wrong_branch":
                conflicts.update((reach_id, other_id))
            elif overlap == "split_confluence":
                split.update((reach_id, other_id))
        completed[reach_id] = path
        for cell in cells:
            occupied.setdefault(cell, []).append(reach_id)
    for diagnostic in result:
        reach_id = diagnostic["river_reach_id"]
        if reach_id in conflicts or reach_id in split:
            diagnostic.update(
                hydraulic_reason_code="wrong_branch"
                if reach_id in conflicts
                else "split_confluence",
                hydraulic_quality_status="warning",
                elevation_drop_m=None,
                channel_slope_m_m=None,
            )
    return result


def derive_hydraulics(reaches, grid, policy):
    """Convenience adapter for a complete topology component in source coordinates."""
    reaches = _reaches(reaches)
    nodes = match_nodes(_nodes_from_reaches(reaches), reaches, grid, policy)
    return {"nodes": nodes, "reaches": trace_reaches(reaches, nodes, grid, policy)}
