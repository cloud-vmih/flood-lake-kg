"""Construction and persistence of the canonical study-area geometries."""

from __future__ import annotations

import fcntl
import json
from dataclasses import dataclass
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

import geopandas as gpd
from shapely.geometry.base import BaseGeometry

from flashflood_data.catalog import sha256_file
from flashflood_data.core.config import StudyAreaConfig
from flashflood_data.pipelines.study_area.diagnostics import (
    AOI_NAMES,
    BUNDLE_MANIFEST,
    BUNDLE_PENDING,
    bundle_identity,
    canonical_polygon,
    inspect_aoi_coverage,
    require_aoi_coverage,
    semantic_geometry_hash,
    validate_aoi_bundle,
)
from flashflood_data.pipelines.study_area.hydro import merge_required_basins
from flashflood_data.shared.geospatial.vector import write_geoparquet
from flashflood_data.storage.atomic import atomic_target


@dataclass(frozen=True)
class StudyAreas:
    """Canonical AOIs, stored as geometries in the configured storage CRS."""

    core: BaseGeometry
    hydrological: BaseGeometry
    environmental: BaseGeometry
    exposure: BaseGeometry
    vietnam: BaseGeometry
    vietnam_hydrological: BaseGeometry


def _project_geometry(geometry: BaseGeometry, source_crs: str, target_crs: str) -> BaseGeometry:
    return gpd.GeoSeries([geometry], crs=source_crs).to_crs(target_crs).iloc[0]


def build_study_areas(
    core: BaseGeometry,
    selected_basins: gpd.GeoDataFrame,
    vietnam: BaseGeometry,
    vietnam_selected_basins: gpd.GeoDataFrame,
    config: StudyAreaConfig,
) -> StudyAreas:
    """Build Son La AOIs and the national hydrological AOI in the storage CRS."""
    if selected_basins.empty:
        raise ValueError("cannot construct study areas from an empty basin selection")
    if vietnam_selected_basins.empty:
        raise ValueError("cannot construct national hydrological AOI from an empty selection")
    if selected_basins.crs is None:
        raise ValueError("selected basins must have a CRS")
    if vietnam_selected_basins.crs is None:
        raise ValueError("nationally selected basins must have a CRS")

    source_crs = selected_basins.crs.to_string()
    core_metric = _project_geometry(core, source_crs, config.processing_crs)
    vietnam_metric = _project_geometry(vietnam, source_crs, config.processing_crs)
    selected_metric = selected_basins.to_crs(config.processing_crs)
    vietnam_selected_metric = merge_required_basins(
        vietnam_selected_basins, selected_basins
    ).to_crs(config.processing_crs)
    hydrological_metric = canonical_polygon(
        selected_metric.geometry.map(canonical_polygon).union_all()
    )
    vietnam_hydrological_metric = canonical_polygon(
        vietnam_selected_metric.geometry.map(canonical_polygon).union_all()
    )
    environmental_metric = hydrological_metric.buffer(config.raster_buffer_km * 1_000)
    exposure_metric = core_metric.buffer(config.exposure_buffer_km * 1_000).intersection(
        vietnam_metric
    )

    return StudyAreas(
        core=_project_geometry(core, source_crs, config.storage_crs),
        hydrological=canonical_polygon(
            _project_geometry(hydrological_metric, config.processing_crs, config.storage_crs)
        ),
        environmental=canonical_polygon(
            _project_geometry(environmental_metric, config.processing_crs, config.storage_crs)
        ),
        exposure=canonical_polygon(
            _project_geometry(exposure_metric, config.processing_crs, config.storage_crs)
        ),
        vietnam=_project_geometry(vietnam, source_crs, config.storage_crs),
        vietnam_hydrological=canonical_polygon(
            _project_geometry(
                vietnam_hydrological_metric, config.processing_crs, config.storage_crs
            )
        ),
    )


def write_study_areas(
    areas: StudyAreas,
    output_dir: Path,
    storage_crs: str = "EPSG:4326",
    *,
    include_core: bool = True,
    local_basin_ids: tuple[int, ...] = (),
    national_basin_ids: tuple[int, ...] = (),
) -> list[Path]:
    """Stage and validate all members, atomically publish files, commit manifest last.

    A pending marker and checksum validation block consumers across the multi-file
    publication window. An interrupted publication remains blocked until a retry.
    """
    layers = {
        "core_aoi": areas.core,
        "hydrological_aoi": areas.hydrological,
        "environmental_aoi": areas.environmental,
        "exposure_aoi": areas.exposure,
        "vietnam_hydrological_aoi": areas.vietnam_hydrological,
    }
    output_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".aoi-stage-", dir=output_dir) as temporary:
        staging = Path(temporary)
        for name in AOI_NAMES:
            path = staging / f"{name}.geoparquet"
            if name == "core_aoi" and not include_core:
                # Preserve the original administrative input byte for byte.
                copyfile(output_dir / path.name, path)
                continue
            geometry = canonical_polygon(layers[name])
            layer = gpd.GeoDataFrame({"aoi": [name]}, geometry=[geometry], crs=storage_crs)
            write_geoparquet(layer, path, storage_crs)
            # Spark reads these bind-mounted AOIs under a different UID.
            path.chmod(0o644)
        staged = {name: gpd.read_parquet(staging / f"{name}.geoparquet") for name in AOI_NAMES}
        report = inspect_aoi_coverage(
            staged["hydrological_aoi"],
            staged["vietnam_hydrological_aoi"],
            local_basin_ids,
            national_basin_ids,
        )
        require_aoi_coverage(report)
        manifest = {
            "schema_version": "aoi-bundle-v1",
            "status": "committed",
            "local_basin_ids": sorted(set(map(int, local_basin_ids))),
            "national_basin_ids": sorted(set(map(int, national_basin_ids))),
            "coverage": report.to_document(),
            "members": {
                f"{name}.geoparquet": {
                    "checksum": sha256_file(staging / f"{name}.geoparquet"),
                    "geometry_hash": semantic_geometry_hash(layer),
                }
                for name, layer in staged.items()
            },
        }
        manifest["bundle_id"] = bundle_identity(manifest)
        (staging / BUNDLE_MANIFEST).write_text(json.dumps(manifest, sort_keys=True, indent=2))
        validate_aoi_bundle(staging)
        with (output_dir / ".aoi_bundle.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with atomic_target(output_dir / BUNDLE_PENDING) as partial:
                partial.write_text(json.dumps({"bundle_id": manifest["bundle_id"]}))
            for name in AOI_NAMES:
                if name == "core_aoi" and not include_core:
                    if (
                        sha256_file(output_dir / f"{name}.geoparquet")
                        != manifest["members"][f"{name}.geoparquet"]["checksum"]
                    ):
                        raise ValueError("administrative core changed during AOI publication")
                    continue
                (staging / f"{name}.geoparquet").replace(output_dir / f"{name}.geoparquet")
            (staging / BUNDLE_MANIFEST).replace(output_dir / BUNDLE_MANIFEST)
            (output_dir / BUNDLE_PENDING).unlink()
    validate_aoi_bundle(output_dir)
    return [
        output_dir / f"{name}.geoparquet"
        for name in AOI_NAMES
        if include_core or name != "core_aoi"
    ]
