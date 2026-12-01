"""Reference-constrained internal-sink routing; no artificial outlet at the divide."""

import json
from pathlib import Path

import numpy as np
import rasterio
from pyproj import CRS, Transformer
from rasterio.features import geometry_mask
from rasterio.warp import transform as transform_coordinates
from shapely.geometry import mapping

from flashflood_data.pipelines.silver_static_features.flow import (
    NEIGHBORS,
    basin_flow_metrics,
    concentration_time_hours,
    flow_arrays,
)
from flashflood_data.pipelines.silver_static_features.routing_diagnostics import routing_budget
from flashflood_data.shared.geospatial.zonal import geometry_in_dataset_crs


def _reject(reason):
    return {"hydrology_status": "rejected", "hydrology_reasons": [reason],
            "hydrology_coverage_fraction": None, "tc_hours": None,
            "kb_fast_hours": None, "kb_central_hours": None, "kb_slow_hours": None}, []


def sink_receptors(references, processing_crs):
    """Group coincident source points, never merely coincident DEM snap results."""
    project = Transformer.from_crs("EPSG:4326", processing_crs, always_xy=True).transform
    groups = []
    for reference in sorted(references, key=lambda item: item["reach_id"]):
        point = reference.get("point")
        if point is None or len(point) != 2 or not np.isfinite(point).all():
            raise ValueError("unresolved internal sink reference")
        xy = np.asarray(project(*point))
        matches = [group for group in groups if all(np.linalg.norm(xy - other) <= 2 for other in group["points"])]
        if len(matches) > 1:
            raise ValueError("ambiguous coincident sink references")
        if matches:
            group = matches[0]
            group["points"].append(xy)
            group["reference"]["reach_ids"].append(reference["reach_id"])
            group["reference"]["object_ids"] = sorted(set(group["reference"].get("object_ids", [])) | set(reference.get("object_ids", [])))
        else:
            groups.append({"points": [xy], "reference": {**reference, "reach_ids": [reference["reach_id"]]}})
    return [group["reference"] for group in groups]


def compute_sink_flow(
    dem_path: Path, geometry, work: Path, *, sink_references, snap_tolerance_m,
    min_coverage, stream_threshold_cells,
):
    """Preserve every resolved reference sink while conditioning other depressions.

    Snap to a DEM local minimum inside the basin and within the reference radius.
    Coincident source points denote one receptor with multiple contributing
    reaches. Distinct source points that collide only after DEM snapping block
    the method. Basin-wide Tc remains null until the endorheic model is validated.
    """
    with rasterio.open(dem_path) as dem:
        crs = CRS.from_user_input(dem.crs)
        if not crs.is_projected or any(axis.unit_conversion_factor != 1 for axis in crs.axis_info[:2]):
            raise ValueError("internal-sink routing requires a projected CRS in metres")
        if abs(dem.res[0] - dem.res[1]) > 1e-9 or dem.transform.b or dem.transform.d:
            raise ValueError("internal-sink routing requires a north-up square metric grid")
        elevation = dem.read(1).astype("float64")
        if min(elevation.shape) < 2:
            return _reject("insufficient_dem_context")
        polygon = geometry_in_dataset_crs(geometry, "EPSG:4326", dem.crs)
        inside = geometry_mask([mapping(polygon)], out_shape=elevation.shape,
                               transform=dem.transform, invert=True)
        valid = (dem.read_masks(1) > 0) & np.isfinite(elevation)
        basin_valid = inside & valid
        if not basin_valid.any():
            return _reject("no_valid_basin_dem")
        padded = np.pad(np.where(valid, elevation, np.inf), 1, constant_values=np.inf)
        neighbor_min = np.full(elevation.shape, np.inf)
        for dr, dc, _ in NEIGHBORS:
            neighbor_min = np.minimum(neighbor_min, padded[
                1 + dr:1 + dr + dem.height, 1 + dc:1 + dc + dem.width,
            ])
        minima = np.flatnonzero(basin_valid & (elevation <= neighbor_min))
        source_reference_count = len(sink_references)
        sink_references = sink_receptors(sink_references, dem.crs)
        rr, cc = np.divmod(minima, dem.width)
        xx, yy = rasterio.transform.xy(dem.transform, rr, cc)
        xx, yy = np.asarray(xx), np.asarray(yy)
        selected, distances = [], []
        for reference in sink_references:
            point = reference.get("point")
            if point is None or len(point) != 2 or not np.isfinite(point).all():
                return _reject("unresolved_internal_sink_reference")
            hx, hy = transform_coordinates("EPSG:4326", dem.crs, [point[0]], [point[1]])
            distance = np.hypot(xx - hx[0], yy - hy[0])
            candidates = np.flatnonzero(distance <= snap_tolerance_m)
            if not candidates.size:
                return _reject("no_internal_minimum_in_reference_tolerance")
            choice = min(candidates, key=lambda i: (elevation.ravel()[minima[i]], distance[i], int(minima[i])))
            selected.append(int(minima[choice]))
            distances.append(float(distance[choice]))
        if len(set(selected)) != len(selected):
            return _reject("distinct_sink_references_snap_to_same_cell")
        resolution = dem.res[0]
        downstream, accumulation, _, _, order, codes, filled = flow_arrays(
            elevation, valid, resolution, protected_sinks=selected,
        )
        count, longest, source, _ = basin_flow_metrics(downstream, order, elevation, basin_valid, resolution)
        labels = np.full(elevation.size, -1, dtype="int32")
        for label, index in enumerate(selected):
            labels[index] = label
        for index in reversed(order):
            if downstream[index] >= 0:
                labels[index] = labels[downstream[index]]
        assigned = (labels >= 0) & basin_valid.ravel()
        total = int(inside.sum())
        coverage = int(assigned.sum()) / total
        budget = routing_budget(downstream, order, inside, valid, selected)
        for partition in budget["partitions"]:
            r, c = divmod(partition["cell_index"], dem.width)
            x, y = rasterio.transform.xy(dem.transform, r, c)
            lon, lat = transform_coordinates(dem.crs, "EPSG:4326", [x], [y])
            partition.update(lon=lon[0], lat=lat[0], inside_basin=bool(inside[r, c]),
                             at_context_edge=r in (0, dem.height - 1) or c in (0, dem.width - 1))
        components = []
        for label, (reference, index, distance) in enumerate(zip(sink_references, selected, distances, strict=True)):
            r, c = divmod(index, dem.width)
            x, y = rasterio.transform.xy(dem.transform, r, c)
            lon, lat = transform_coordinates(dem.crs, "EPSG:4326", [x], [y])
            start = int(source[index])
            length = float(longest[index])
            slope = float((elevation.ravel()[start] - elevation.ravel()[index]) / length) if length > 0 else None
            components.append({
                "sink_id": reference["reach_id"], "label": label,
                "source_reach_ids": reference["reach_ids"],
                "outlet_lon": lon[0], "outlet_lat": lat[0],
                "outlet_elevation_m": float(elevation.ravel()[index]),
                "source_elevation_m": float(elevation.ravel()[start]),
                "longest_flow_path_m": length, "main_channel_slope_m_m": slope,
                "basin_cell_count": int(count[index]), "basin_fraction": int(count[index]) / total,
                "snap_distance_m": distance,
                "surface_path_tc_proxy_hours": concentration_time_hours(length, slope),
            })
        streams = valid.ravel() & (accumulation >= stream_threshold_cells)
        streams[selected] = True
        drain = np.full(elevation.size, np.nan)
        for index in reversed(order):
            if streams[index]:
                drain[index] = elevation.ravel()[index]
            elif downstream[index] >= 0:
                drain[index] = drain[downstream[index]]
        hand = elevation.ravel() - drain
        hand = hand[assigned & np.isfinite(hand) & (hand >= 0)]
        gy, gx = np.gradient(np.where(valid, filled, np.nan), resolution, resolution)
        gradient = np.hypot(gx, gy).ravel()
        twi_mask = assigned & np.isfinite(gradient) & (gradient > 0)
        twi = np.log(accumulation[twi_mask] * resolution / gradient[twi_mask])
        reasons = []
        if coverage < min_coverage:
            reasons.append("insufficient_internal_sink_coverage")
        if len(selected) > 1:
            reasons.append("multiple_independent_sinks_no_basin_tc")
        # Endorheic surface paths do not establish an external runoff response.
        # Keep Kirpich proxies in the component report until that model is specified.
        reasons.append("endorheic_tc_model_not_validated")
        result = {
            "hydrology_status": "partial", "hydrology_reasons": reasons,
            "hydrology_coverage_fraction": coverage,
            "dem_valid_basin_fraction": int(basin_valid.sum()) / total,
            "internal_sink_count": len(selected), "hydrology_components": components,
            "terminal_reach_count": source_reference_count,
            "routing_budget": budget,
            "tc_hours": None, "kb_fast_hours": None, "kb_central_hours": None, "kb_slow_hours": None,
            "hand_mean_m": float(hand.mean()) if hand.size else None,
            "hand_p10_m": float(np.percentile(hand, 10)) if hand.size else None,
            "twi_mean": float(twi.mean()) if twi.size else None,
            "twi_p90": float(np.percentile(twi, 90)) if twi.size else None,
        }
        if len(components) == 1:
            result.update({key: components[0][key] for key in (
                "outlet_lon", "outlet_lat", "outlet_elevation_m", "source_elevation_m",
                "longest_flow_path_m", "main_channel_slope_m_m",
            )})
        paths = []
        for name, values in (
            ("flow_direction", codes), ("flow_accumulation", accumulation.reshape(elevation.shape)),
            ("sink_catchment", labels.reshape(elevation.shape)),
        ):
            path = work / f"{name}.tif"
            profile = dem.profile.copy()
            profile.update(dtype="float64", nodata=-9999, compress="deflate")
            with rasterio.open(path, "w", **profile) as out:
                mask = valid & ((values >= 0) if name == "sink_catchment" else True)
                out.write(np.where(mask, values, -9999).astype("float64"), 1)
            paths.append((name, path))
        report = work / "sink_components.json"
        report.write_text(json.dumps({"method": "protected-reference-sinks-v1", **result},
                                     sort_keys=True, allow_nan=False), encoding="utf-8")
        paths.append(("sink_components", report))
        return result, paths
