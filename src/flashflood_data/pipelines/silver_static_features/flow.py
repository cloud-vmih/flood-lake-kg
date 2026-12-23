"""Priority-flood/D8 routing on a metric DEM with context outside the basin.

Flats route toward the priority-flood parent. Only the catchment reaching the
selected boundary outlet contributes to longest path, HAND and concentration time.
This method reports routed coverage; incomplete catchments must fail production DQ.
"""

import heapq
from collections import deque
from pathlib import Path

import numpy as np
import rasterio
from pyproj import CRS
from rasterio.features import geometry_mask
from rasterio.warp import transform as transform_coordinates
from shapely.geometry import mapping

from flashflood_data.pipelines.silver_static_features.routing_diagnostics import routing_budget
from flashflood_data.shared.geospatial.zonal import geometry_in_dataset_crs

# Clockwise from east, with conventional power-of-two D8 codes.
NEIGHBORS = ((0, 1, 1), (1, 1, 2), (1, 0, 4), (1, -1, 8),
             (0, -1, 16), (-1, -1, 32), (-1, 0, 64), (-1, 1, 128))


def flow_arrays(elevation, valid, resolution, *, protected_sinks=()):
    """Condition depressions; return acyclic downstream indices and accumulation."""
    if elevation.ndim != 2 or valid.shape != elevation.shape or not np.isfinite(resolution) or resolution <= 0:
        raise ValueError("routing requires matching 2D arrays and a positive finite resolution")
    valid = valid.astype(bool, copy=False)
    if np.any(valid & ~np.isfinite(elevation)):
        raise ValueError("valid routing cells must have finite elevations")
    height, width = elevation.shape
    protected = set(protected_sinks)
    if any(not isinstance(i, (int, np.integer)) or not 0 <= i < elevation.size or not valid.ravel()[i]
           for i in protected):
        raise ValueError("protected sinks must be valid cell indices")
    filled = elevation.copy().astype("float64")
    parent = np.full(elevation.shape, -1, dtype="int64")
    padded = np.pad(valid, 1, constant_values=False)
    edge = np.zeros_like(valid)
    for dr, dc, _ in NEIGHBORS:
        edge |= ~padded[1+dr:1+dr+height, 1+dc:1+dc+width]
    seeds = valid & edge
    seeds.ravel()[list(protected)] = True
    visited = bytearray(seeds.tobytes())
    valid_cells = valid.tobytes()
    filled_cells = filled.ravel()
    parent_cells = parent.ravel()
    heap = [(float(filled_cells[index]), int(index)) for index in np.flatnonzero(seeds)]
    heapq.heapify(heap)
    while heap:
        level, index = heapq.heappop(heap)
        r, c = divmod(index, width)
        for dr, dc, _ in NEIGHBORS:
            rr, cc = r + dr, c + dc
            if 0 <= rr < height and 0 <= cc < width:
                neighbor = rr * width + cc
                if valid_cells[neighbor] and not visited[neighbor]:
                    visited[neighbor] = True
                    filled_cells[neighbor] = max(level, filled_cells[neighbor])
                    parent_cells[neighbor] = index
                    heapq.heappush(heap, (float(filled_cells[neighbor]), neighbor))
    downstream, distance, codes = _routes(filled, valid, parent, resolution, protected)
    indegree = np.bincount(downstream[downstream >= 0], minlength=elevation.size)
    queue = deque(int(i) for i in np.flatnonzero(valid) if indegree[i] == 0)
    accumulation = valid.ravel().astype("float64")
    longest = np.zeros(elevation.size)
    source = np.arange(elevation.size)
    topological = []
    while queue:
        index = queue.popleft()
        topological.append(index)
        target = downstream[index]
        if target >= 0:
            accumulation[target] += accumulation[index]
            if longest[index] + distance[index] > longest[target]:
                longest[target] = longest[index] + distance[index]
                source[target] = source[index]
            indegree[target] -= 1
            if indegree[target] == 0:
                queue.append(int(target))
    if len(topological) != int(valid.sum()):
        raise ValueError("hydrology routing contains a cycle")
    return downstream, accumulation, longest, source, topological, codes, filled


def _routes(filled, valid, parent, resolution, protected):
    """Select the steepest positive D8 drop with the original ordered tie break."""
    height, width = filled.shape
    eligible = valid.copy()
    eligible.ravel()[list(protected)] = False
    # The priority-flood parent is the fallback on flats and precedes the cell.
    targets = np.where(eligible, parent, -1)
    best = np.zeros(filled.shape)
    indices = np.arange(filled.size).reshape(filled.shape)
    for dr, dc, _ in NEIGHBORS:
        r0, r1 = max(0, -dr), min(height, height-dr)
        c0, c1 = max(0, -dc), min(width, width-dc)
        origin = np.s_[r0:r1, c0:c1]
        neighbor = np.s_[r0+dr:r1+dr, c0+dc:c1+dc]
        usable = eligible[origin] & valid[neighbor]
        drop = np.zeros_like(best[origin])
        np.subtract(filled[origin], filled[neighbor], out=drop, where=usable)
        drop /= resolution * np.hypot(dr, dc)
        improves = usable & (drop > best[origin])
        best[origin][improves] = drop[improves]
        targets[origin][improves] = indices[neighbor][improves]

    downstream = targets.ravel()
    origin = np.flatnonzero(downstream >= 0)
    neighbor = downstream[origin]
    r, c = np.divmod(origin, width)
    rr, cc = np.divmod(neighbor, width)
    dr, dc = rr-r, cc-c
    distance = np.zeros(filled.size)
    distance[origin] = resolution * np.hypot(dr, dc)
    codes = np.zeros(filled.size, dtype="uint8")
    for row_offset, col_offset, code in NEIGHBORS:
        codes[origin[(dr == row_offset) & (dc == col_offset)]] = code
    return downstream, distance, codes.reshape(filled.shape)


def basin_flow_metrics(downstream, order, elevation, inside, resolution):
    """Accumulate only basin cells while retaining routing through the context grid.

    Context inflow must not count toward basin coverage or choose the source of
    the longest basin flow path. An outlet candidate is an in-basin cell whose
    downstream cell lies outside the basin, or a terminal in-basin cell.
    """
    flat_inside = inside.ravel()
    count = flat_inside.astype("int64")
    longest = np.where(flat_inside, 0.0, -np.inf)
    source = np.where(flat_inside, np.arange(elevation.size), -1)
    width = elevation.shape[1]
    origins = np.flatnonzero(downstream >= 0)
    targets = downstream[origins]
    r, c = np.divmod(origins, width)
    rr, cc = np.divmod(targets, width)
    distance = np.zeros(elevation.size)
    distance[origins] = resolution * np.hypot(rr-r, cc-c)
    for index in order:
        target = downstream[index]
        if target < 0:
            continue
        count[target] += count[index]
        length = longest[index] + distance[index]
        if length > longest[target]:
            longest[target] = length
            source[target] = source[index]
    exits = np.flatnonzero(flat_inside & ((downstream < 0) | ~flat_inside[np.maximum(downstream, 0)]))
    return count, longest, source, exits


def concentration_time_hours(length, slope):
    """Kirpich with L in metres, S in m/m; invalid inputs never become zero Tc."""
    if length is None or slope is None or not np.isfinite(length) or not np.isfinite(slope):
        return None
    if length <= 0 or slope <= 0:
        return None
    return float(0.0195 * length ** .77 * slope ** -.385 / 60)


def compute_flow(
    dem_path: Path, geometry, work: Path, *, stream_threshold_cells=100,
    min_coverage=0.99, outlet_hint=None, snap_tolerance_m=500.0,
    require_outlet_reference=False, basin_is_endorheic=False, sink_references=None,
):
    """Route the full context DEM, then measure only basin contributions.

    Optional outlet_hint is (longitude, latitude). Snap only to stream exit cells
    within the declared tolerance. Never force all cells toward a chosen outlet.
    Tc/Kb stay null when routed coverage or outlet validation fails.
    """
    if not 0 < min_coverage <= 1 or stream_threshold_cells < 1 or snap_tolerance_m < 0:
        raise ValueError("invalid hydrology coverage, stream threshold or snap tolerance")
    if basin_is_endorheic:
        if not sink_references or any(item.get("point") is None for item in sink_references):
            return {"hydrology_coverage_fraction": None, "tc_hours": None,
                    "kb_fast_hours": None, "kb_central_hours": None, "kb_slow_hours": None,
                    "hydrology_status": "unsupported", "hydrology_reasons": ["unresolved_internal_sink_reference"]}, []
        from flashflood_data.pipelines.silver_static_features.sinks import compute_sink_flow
        return compute_sink_flow(
            dem_path, geometry, work, sink_references=sink_references,
            snap_tolerance_m=snap_tolerance_m, min_coverage=min_coverage,
            stream_threshold_cells=stream_threshold_cells,
        )
    with rasterio.open(dem_path) as dem:
        crs = CRS.from_user_input(dem.crs)
        if not crs.is_projected or any(axis.unit_conversion_factor != 1 for axis in crs.axis_info[:2]):
            raise ValueError("hydrology requires a projected CRS in metres")
        if abs(dem.res[0] - dem.res[1]) > 1e-9 or dem.transform.b or dem.transform.d:
            raise ValueError("hydrology requires a north-up square metric grid")
        elevation = dem.read(1).astype("float64")
        polygon = geometry_in_dataset_crs(geometry, "EPSG:4326", dem.crs)
        inside = geometry_mask([mapping(polygon)], out_shape=elevation.shape, transform=dem.transform, invert=True)
        valid = (dem.read_masks(1) > 0) & np.isfinite(elevation)
        basin_valid = inside & valid
        if not basin_valid.any():
            return {"hydrology_coverage_fraction": 0.0, "tc_hours": None,
                    "hydrology_status": "rejected", "hydrology_reasons": ["no_valid_basin_dem"]}, []
        resolution = dem.res[0]
        downstream, accumulation, _, _, order, codes, filled = flow_arrays(elevation, valid, resolution)
        contribution, longest, source, exits = basin_flow_metrics(
            downstream, order, elevation, basin_valid, resolution,
        )
        # A stream is defined on the context grid; coverage uses basin-only weights.
        candidates = exits[accumulation[exits] >= stream_threshold_cells]
        snap_distance = None
        if outlet_hint is not None:
            # An independent topology reference permits snapping across the coarse
            # polygon boundary, within tolerance; it does not force drainage.
            near_boundary = geometry_mask(
                [mapping(polygon.boundary.buffer(snap_tolerance_m))],
                out_shape=elevation.shape, transform=dem.transform, invert=True,
            )
            candidates = np.flatnonzero(
                valid.ravel() & near_boundary.ravel() & (accumulation >= stream_threshold_cells)
                & (contribution > 0)
            )
            if len(outlet_hint) != 2 or not np.isfinite(outlet_hint).all():
                raise ValueError("outlet hint must contain finite longitude and latitude")
            hx, hy = transform_coordinates("EPSG:4326", dem.crs, [outlet_hint[0]], [outlet_hint[1]])
            rr, cc = np.divmod(candidates, elevation.shape[1])
            xx, yy = rasterio.transform.xy(dem.transform, rr, cc)
            distances = np.hypot(np.asarray(xx) - hx[0], np.asarray(yy) - hy[0])
            within = distances <= snap_tolerance_m
            candidates, distances = candidates[within], distances[within]
            if candidates.size:
                selected = max(range(len(candidates)), key=lambda i: (contribution[candidates[i]], -distances[i], -int(candidates[i])))
                outlet = int(candidates[selected])
                snap_distance = float(distances[selected])
        elif candidates.size:
            outlet = int(max(candidates, key=lambda index: (contribution[index], -index)))
        if not candidates.size:
            return {"hydrology_coverage_fraction": 0.0, "tc_hours": None,
                    "hydrology_status": "rejected", "hydrology_reasons": ["no_stream_outlet_in_tolerance"]}, []
        reaches_outlet = np.zeros(elevation.size, dtype=bool)
        reaches_outlet[outlet] = True
        for index in reversed(order):
            if index != outlet and downstream[index] >= 0:
                reaches_outlet[index] = reaches_outlet[downstream[index]]
        basin_catchment = reaches_outlet & basin_valid.ravel()
        coverage = float(basin_catchment.sum()) / inside.sum()
        length = float(longest[outlet])
        start = int(source[outlet])
        channel_slope = float((elevation.ravel()[start] - elevation.ravel()[outlet]) / length) if length > 0 else None
        r, c = divmod(outlet, elevation.shape[1])
        budget = routing_budget(downstream, order, inside, valid, [outlet])
        outlet_data_edge = next(item["at_valid_data_edge"] for item in budget["partitions"] if item["is_reference"])
        # Exiting the raster itself is not evidence of a real basin pour point.
        edge_outlet = r in (0, dem.height - 1) or c in (0, dem.width - 1)
        reasons = []
        if require_outlet_reference and outlet_hint is None:
            reasons.append("missing_outlet_reference")
        if coverage < min_coverage:
            reasons.append("insufficient_routed_basin_coverage")
        if edge_outlet:
            reasons.append("outlet_at_context_edge")
        elif outlet_data_edge:
            reasons.append("outlet_at_dem_data_edge")
        tc = concentration_time_hours(length, channel_slope) if not reasons else None
        if tc is None and not reasons:
            reasons.append("invalid_channel_length_or_slope")
        x, y = rasterio.transform.xy(dem.transform, r, c)
        lon, lat = transform_coordinates(dem.crs, "EPSG:4326", [x], [y])
        streams = valid.ravel() & (accumulation >= stream_threshold_cells)
        drain_elevation = np.full(elevation.size, np.nan)
        for index in reversed(order):
            if streams[index]:
                drain_elevation[index] = elevation.ravel()[index]
            elif downstream[index] >= 0:
                drain_elevation[index] = drain_elevation[downstream[index]]
        hand = elevation.ravel() - drain_elevation
        hand = hand[basin_catchment & np.isfinite(hand)]
        # Negative HAND is excluded, not silently clamped into a valid zero.
        hand = hand[hand >= 0]
        gy, gx = np.gradient(np.where(valid, filled, np.nan), resolution, resolution)
        gradient = np.hypot(gx, gy).ravel()
        twi_mask = basin_catchment & np.isfinite(gradient) & (gradient > 0)
        twi = np.log(accumulation[twi_mask] * resolution / gradient[twi_mask])
        core_polygon = polygon.buffer(-snap_tolerance_m)
        core = geometry_mask(
            [mapping(core_polygon)],
            out_shape=elevation.shape, transform=dem.transform, invert=True,
        ) if not core_polygon.is_empty else np.zeros_like(inside)
        core_count = int(core.sum())
        core_routed = int((reaches_outlet & core.ravel() & valid.ravel()).sum())
        result = {
            "outlet_lon": lon[0], "outlet_lat": lat[0], "outlet_elevation_m": float(elevation.ravel()[outlet]),
            "source_elevation_m": float(elevation.ravel()[start]), "longest_flow_path_m": length,
            "main_channel_slope_m_m": channel_slope, "tc_hours": tc,
            "kb_fast_hours": tc * .5 if tc else None, "kb_central_hours": tc,
            "kb_slow_hours": tc * 2 if tc else None,
            "hand_mean_m": float(hand.mean()) if hand.size else None,
            "hand_p10_m": float(np.percentile(hand, 10)) if hand.size else None,
            "twi_mean": float(twi.mean()) if twi.size else None,
            "twi_p90": float(np.percentile(twi, 90)) if twi.size else None,
            "hydrology_coverage_fraction": coverage,
            "core_routed_fraction": core_routed / core_count if core_count else None,
            "core_pixel_count": core_count,
            "boundary_diagnostic_tolerance_m": snap_tolerance_m,
            "dem_valid_basin_fraction": float(basin_valid.sum()) / inside.sum(),
            "outlet_basin_cell_count": int(contribution[outlet]),
            "outlet_context_cell_count": float(accumulation[outlet]),
            "outlet_snap_distance_m": snap_distance, "outlet_at_context_edge": edge_outlet,
            "outlet_at_dem_data_edge": outlet_data_edge,
            "outlet_candidate_count": int(candidates.size),
            "hydrology_status": "passed" if not reasons else "rejected", "hydrology_reasons": reasons,
            "routing_budget": budget,
        }
        paths = []
        for name, array in (("flow_direction", codes.astype("float64")), ("flow_accumulation", accumulation.reshape(elevation.shape))):
            path = work / f"{name}.tif"
            profile = dem.profile.copy()
            profile.update(dtype="float64", nodata=-9999, compress="deflate")
            with rasterio.open(path, "w", **profile) as target:
                target.write(np.where(valid, array, -9999), 1)
            paths.append((name, path))
        return result, paths
