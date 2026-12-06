"""Metric HydroRIVERS and BasinATLAS static basin predictors."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from pyproj import CRS, Transformer
from pyproj.exceptions import CRSError
from rasterio.warp import transform
from shapely.geometry import LineString, Point
from shapely.ops import transform as transform_geometry

from flashflood_data.pipelines.silver_static_features.config import load_feature_config
from flashflood_data.shared.geospatial.hydrology import load_routing_artifact
from flashflood_data.shared.geospatial.zonal import checked_basins

PROCESSING_CRS = "EPSG:32648"
LEGACY_GRADIENT_METHOD = "legacy_endpoint_abs_v1"
ROUTED_GRADIENT_METHOD = "dem_d8_topology_snap_v1"


def _routed_gradients(
    metric_rivers,
    clipped,
    basin_geometry,
    diagnostics,
    grid,
    matching_signature,
    allow_flat_gradients,
):
    """Whole-reach metrics only: clipped endpoints are not globally matched nodes."""
    gradients = []
    reversed_count = flat_count = nodata_count = boundary_count = 0
    projection = Transformer.from_crs(grid.crs, PROCESSING_CRS, always_xy=True).transform
    for index in clipped.index:
        reach = metric_rivers.loc[index]
        if not basin_geometry.covers(reach.geometry):
            boundary_count += 1
            continue
        diagnostic = diagnostics.get(reach.river_reach_id)
        if diagnostic is None:
            nodata_count += 1
            continue
        try:
            drop = float(diagnostic["elevation_drop_m"])
            length = float(diagnostic["dem_path_length_m"])
        except (KeyError, TypeError, ValueError):
            nodata_count += 1
            continue
        if not np.isfinite(drop) or not np.isfinite(length) or length <= 0:
            nodata_count += 1
            continue
        if drop < 0:
            reversed_count += 1
            continue
        if drop == 0:
            flat_count += 1
        status = diagnostic.get("hydraulic_quality_status")
        flat_allowed = (
            allow_flat_gradients
            and drop == 0
            and status == "warning"
            and diagnostic.get("hydraulic_reason_code") == "flat_or_waterbody"
        )
        if drop == 0 and not flat_allowed:
            continue
        if (
            diagnostic.get("matching_signature") != matching_signature
            or diagnostic.get("source_geometry_sha256") != reach["__source_geometry_sha256"]
        ):
            continue
        try:
            if CRS.from_user_input(diagnostic.get("source_geometry_crs")) != CRS.from_user_input(
                reach["__source_geometry_crs"]
            ):
                continue
        except (CRSError, ValueError, TypeError):
            continue
        if (
            diagnostic.get("hydraulic_method") != ROUTED_GRADIENT_METHOD
            or (status != "passed" and not flat_allowed)
            or diagnostic.get("hydrology_artifact_id") != grid.manifest["artifact_id"]
        ):
            continue
        try:
            coordinates = np.asarray(diagnostic["path_coordinates"], dtype="float64")
            if (
                coordinates.ndim != 2
                or coordinates.shape[0] < 2
                or coordinates.shape[1] != 2
                or not np.isfinite(coordinates).all()
            ):
                raise ValueError("invalid path coordinates")
            path = LineString(coordinates)
        except (KeyError, TypeError, ValueError):
            nodata_count += 1
            continue
        if not np.isclose(path.length, length, rtol=1e-6, atol=1e-6):
            nodata_count += 1
            continue
        if not basin_geometry.covers(transform_geometry(projection, path)):
            boundary_count += 1
            continue
        gradients.append((drop / length, length))
    return gradients, reversed_count, flat_count, nodata_count, boundary_count


def _sample_endpoint(dataset: rasterio.io.DatasetReader, point: Point) -> float | None:
    if dataset.crs is None:
        raise ValueError("DEM must have a CRS")
    x, y = transform(PROCESSING_CRS, dataset.crs, [point.x], [point.y])
    value = next(dataset.sample([(x[0], y[0])], masked=True))[0]
    if np.ma.is_masked(value) or not np.isfinite(value):
        return None
    return float(value)


def _basinatlas_values(basinatlas: gpd.GeoDataFrame | None) -> pd.DataFrame | None:
    if basinatlas is None:
        return None
    fields = load_feature_config().basinatlas_fields
    required = {"HYBAS_ID", *fields}
    missing = sorted(required - set(basinatlas.columns))
    if missing:
        raise ValueError(f"BasinATLAS is missing required fields: {', '.join(missing)}")
    atlas = checked_basins(basinatlas)
    values = pd.DataFrame(atlas[["HYBAS_ID", *fields]])
    numeric = values.loc[:, fields].apply(pd.to_numeric, errors="raise")
    if not np.isfinite(numeric.to_numpy(dtype="float64")).all():
        raise ValueError("nonfinite BasinATLAS values are not allowed")
    return values


def derive_hydrology_features(
    rivers: gpd.GeoDataFrame,
    basins: gpd.GeoDataFrame,
    dem_path: Path | None = None,
    basinatlas: gpd.GeoDataFrame | None = None,
    *,
    dem: Path | None = None,
    gradient_method: str = LEGACY_GRADIENT_METHOD,
    routing_artifact: Path | str | Mapping | None = None,
    expected_routing_signature: str | None = None,
    reach_diagnostics: pd.DataFrame | None = None,
    expected_matching_signature: str | None = None,
    allow_flat_gradients: bool = False,
) -> pd.DataFrame:
    """Aggregate basin rivers with explicit legacy or physical routed gradients.

    Routed mode requires a consumer-selected artifact signature and independently
    computed matcher diagnostics. It never depends on a published River table.
    """
    if dem_path is not None and dem is not None:
        raise ValueError("provide only one of dem_path or dem")
    if gradient_method not in (LEGACY_GRADIENT_METHOD, ROUTED_GRADIENT_METHOD):
        raise ValueError("unsupported stream gradient method")
    grid = None
    diagnostics = {}
    if gradient_method == ROUTED_GRADIENT_METHOD:
        if routing_artifact is None or not expected_routing_signature:
            raise ValueError("routed gradients require artifact and expected routing signature")
        if dem_path is not None or dem is not None:
            raise ValueError("routed gradients use the artifact DEM, not endpoint DEM sampling")
        grid = load_routing_artifact(
            routing_artifact, expected_signature=expected_routing_signature
        )
        if not expected_matching_signature:
            raise ValueError("routed gradients require expected matching signature")
        if reach_diagnostics is None:
            raise ValueError("routed gradients require reach diagnostics")
        if not reach_diagnostics.empty:
            if "river_reach_id" not in reach_diagnostics:
                raise ValueError("reach diagnostics require river_reach_id")
            if (
                reach_diagnostics.river_reach_id.isna().any()
                or reach_diagnostics.river_reach_id.duplicated().any()
            ):
                raise ValueError("reach diagnostics require unique nonnull river_reach_id")
            diagnostics = reach_diagnostics.set_index("river_reach_id").to_dict("index")
        if "river_reach_id" not in rivers or rivers.river_reach_id.isna().any():
            raise ValueError("routed rivers require nonnull river_reach_id")
        if rivers.river_reach_id.duplicated().any():
            raise ValueError("routed rivers require unique river_reach_id")
    elif any(
        value is not None
        for value in (
            routing_artifact,
            expected_routing_signature,
            reach_diagnostics,
            expected_matching_signature,
        )
    ):
        raise ValueError("routing inputs require the routed gradient method")
    selected = checked_basins(basins).to_crs(PROCESSING_CRS)
    if rivers.crs is None:
        raise ValueError("rivers must have a CRS")
    metric_rivers = rivers.to_crs(PROCESSING_CRS).reset_index(drop=True)
    if grid is not None:
        metric_rivers["__source_geometry_sha256"] = [
            hashlib.sha256(geometry.wkb).hexdigest() if geometry is not None else None
            for geometry in rivers.geometry
        ]
        metric_rivers["__source_geometry_crs"] = rivers.crs.to_string()
    atlas = _basinatlas_values(basinatlas)
    rows: list[dict[str, object]] = []
    dem_source = dem_path if dem_path is not None else dem
    with rasterio.open(dem_source) if dem_source is not None else _NoDem() as dataset:
        for basin in selected.itertuples(index=False):
            clipped = metric_rivers.geometry.intersection(basin.geometry)
            clipped = clipped.loc[
                [geometry is not None and not geometry.is_empty for geometry in clipped]
            ]
            lengths = clipped.length
            total_length_m = float(lengths.sum())
            area_km2 = float(basin.geometry.area / 1_000_000)
            gradients: list[tuple[float, float]] = []
            reversed_count = flat_count = nodata_count = boundary_count = 0
            if grid is not None:
                (gradients, reversed_count, flat_count, nodata_count, boundary_count) = (
                    _routed_gradients(
                        metric_rivers,
                        clipped,
                        basin.geometry,
                        diagnostics,
                        grid,
                        expected_matching_signature,
                        allow_flat_gradients,
                    )
                )
            elif dataset is not None:
                for reach in clipped:
                    if reach.geom_type != "LineString" or reach.length == 0:
                        nodata_count += 1
                        continue
                    start = _sample_endpoint(dataset, Point(reach.coords[0]))
                    end = _sample_endpoint(dataset, Point(reach.coords[-1]))
                    if start is None or end is None:
                        nodata_count += 1
                    elif end > start:
                        reversed_count += 1
                        gradients.append((abs(end - start) / reach.length, reach.length))
                    elif end == start:
                        flat_count += 1
                        gradients.append((0.0, reach.length))
                    else:
                        gradients.append(((start - end) / reach.length, reach.length))
            length_weight = sum(length for _, length in gradients)
            rows.append(
                {
                    "HYBAS_ID": int(basin.HYBAS_ID),
                    "basin_area_km2": area_km2,
                    "river_length_km": total_length_m / 1_000,
                    "river_reach_count": len(clipped),
                    "drainage_density_km_per_km2": total_length_m / 1_000 / area_km2
                    if area_km2 > 0
                    else float("nan"),
                    "stream_gradient_m_per_m": sum(value * length for value, length in gradients)
                    / length_weight
                    if length_weight
                    else float("nan"),
                    "stream_gradient_method": gradient_method,
                    "stream_gradient_matching_signature": expected_matching_signature,
                    "stream_gradient_flat_policy": (
                        "legacy_includes_sampled_flat_v1"
                        if grid is None
                        else "include_approved_zero_warning_v1"
                        if allow_flat_gradients
                        else "exclude_zero_warning_v1"
                    ),
                    "stream_gradient_abs_applied_reach_count": reversed_count
                    if gradient_method == LEGACY_GRADIENT_METHOD
                    else 0,
                    "stream_gradient_rejected_reach_count": len(clipped) - len(gradients),
                    "stream_gradient_boundary_rejected_reach_count": boundary_count,
                    "stream_gradient_hydrology_artifact_id": grid.manifest["artifact_id"]
                    if grid is not None
                    else None,
                    "stream_gradient_valid_reach_count": len(gradients),
                    "stream_gradient_reversed_reach_count": reversed_count,
                    "stream_gradient_flat_reach_count": flat_count,
                    "stream_gradient_nodata_reach_count": nodata_count,
                }
            )
    result = pd.DataFrame(rows)
    if atlas is not None:
        result = result.merge(atlas, on="HYBAS_ID", how="left", validate="one_to_one")
    return result


class _NoDem:
    """Context manager that presents no raster when stream-gradient sampling is disabled."""

    def __enter__(self) -> None:
        return None

    def __exit__(self, *_: object) -> None:
        return None
