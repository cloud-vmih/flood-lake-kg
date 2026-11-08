"""Reusable bounded DEM reading and terrain computation for static feature jobs."""

from __future__ import annotations

import shutil
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import ZipFile, is_zipfile

import geopandas as gpd
import numpy as np
import rasterio
from rasterio.merge import merge
from rasterio.vrt import WarpedVRT
from shapely import from_wkb

from flashflood_data.pipelines.silver_static_features.terrain import (
    derive_terrain_features,
    validate_terrain_grid,
)


def _key(uri: str, bucket: str) -> str:
    parsed = urlsplit(uri)
    if (
        parsed.scheme != "s3" or parsed.netloc != bucket
        or parsed.query or parsed.fragment
        or any(part in {"", ".", ".."} for part in parsed.path.lstrip("/").split("/"))
    ):
        raise ValueError("preview object URI is outside its bucket or unsafe")
    return f"{bucket}/{parsed.path.lstrip('/')}"


def _digest(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compute_basin_terrain(
    basin: dict, dem_paths: list[Path], work: Path, *,
    processing_crs: str, terrain_resolution_m: int, max_pixels: int = 4_000_000,
    context_buffer_m: float | None = None,
    extracted_tiles: dict | None = None,
) -> dict:
    """Mosaic a bounded basin window on the configured metric grid, with a two-cell halo."""
    validate_terrain_grid(processing_crs, terrain_resolution_m)
    geometry = from_wkb(bytes.fromhex(basin["geometry_hex"]))
    basins = gpd.GeoDataFrame(
        {"HYBAS_ID": [int(basin["basin_id"])]}, geometry=[geometry], crs="EPSG:4326",
    )
    metric = basins.to_crs(processing_crs).geometry.iloc[0]
    if context_buffer_m is not None and (not np.isfinite(context_buffer_m) or context_buffer_m < 0):
        raise ValueError("DEM context buffer must be finite and nonnegative")
    halo = max(2 * terrain_resolution_m, context_buffer_m or 0)
    bounds = metric.buffer(halo).bounds
    width = int(np.ceil((bounds[2] - bounds[0]) / terrain_resolution_m)) + 1
    height = int(np.ceil((bounds[3] - bounds[1]) / terrain_resolution_m)) + 1
    if width * height > max_pixels:
        raise ValueError("basin window exceeds terrain preview memory limit")
    with ExitStack() as stack:
        vrts = []
        for index, path in enumerate(dem_paths):
            source_path = str(path)
            if is_zipfile(path):
                cache_key = str(path.resolve())
                cached_tile = (extracted_tiles or {}).get(cache_key)
                if cached_tile is not None and cached_tile.is_file():
                    source_path = str(cached_tile)
                else:
                    source_path = str(_extract_dem(path, work / f"tile-{index}.tif"))
                    if extracted_tiles is not None:
                        extracted_tiles[cache_key] = Path(source_path)
            source = stack.enter_context(rasterio.open(source_path))
            vrt = stack.enter_context(WarpedVRT(
                source, crs=processing_crs, resolution=terrain_resolution_m,
                dtype="float32", nodata=float("nan"),
                resampling=rasterio.enums.Resampling.bilinear,
            ))
            vrts.append(vrt)
        if not vrts:
            raise ValueError("no DEM tiles cover the selected basin")
        data, transform = merge(
            vrts, bounds=bounds, res=terrain_resolution_m, nodata=float("nan"), dtype="float32",
        )
        mosaic = work / "basin-dem.tif"
        with rasterio.open(
            mosaic, "w", driver="GTiff", width=data.shape[2], height=data.shape[1],
            count=1, dtype="float32", crs=processing_crs, transform=transform,
            nodata=float("nan"),
        ) as target:
            target.write(data)
    row = derive_terrain_features(
        mosaic, basins, processing_crs, terrain_resolution_m=terrain_resolution_m,
        retain_metric_dem=False,
    ).iloc[0].to_dict()
    # Data-quality failures must reach Spark DQ/quarantine rather than abort staging.
    def nullable_metric(name: str) -> float | None:
        value = float(row[name])
        return value if np.isfinite(value) else None

    return {
        "basin_id": basin["basin_id"], "basin_version": basin["basin_version"],
        "elevation_min_m": nullable_metric("elevation_min_m"),
        "elevation_mean_m": nullable_metric("elevation_mean_m"),
        "elevation_max_m": nullable_metric("elevation_max_m"),
        "relief_m": nullable_metric("elevation_relief_m"),
        "slope_mean_deg": nullable_metric("slope_deg_mean"),
        "slope_p90_deg": nullable_metric("slope_deg_p90"),
        "dem_coverage_fraction": float(row["dem_coverage_fraction"]),
        "quality_status": "pending",
    }


def _extract_dem(path, destination):
    """Extract one verified archive member to our own name, once per run/tile."""
    with ZipFile(path) as archive:
        members = [name for name in archive.namelist() if name.lower().endswith("_dem.tif")]
        if len(members) != 1:
            raise ValueError("DEM archive must contain exactly one DEM raster")
        with archive.open(members[0]) as raw, destination.open("wb") as target:
            shutil.copyfileobj(raw, target)
    return destination

