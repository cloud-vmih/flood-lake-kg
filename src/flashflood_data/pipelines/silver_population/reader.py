"""Read only the raster object and Meta revision pinned by the execution plan."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from flashflood_data.pipelines.silver_population.config import PopulationConfig
from flashflood_data.pipelines.silver_population.models import PopulationRasterInput


@dataclass(frozen=True)
class PopulationCoverage:
    object_id: str
    object_uri: str
    checksum: str
    crs: str
    nodata: float | None
    resolution_x: float
    resolution_y: float
    reference_year: int
    source_id: str
    available_at: datetime


def population_raster_input(coverage: PopulationCoverage, path: Path,
                            config: PopulationConfig) -> PopulationRasterInput:
    """Resolve a cropped file to the configured provider-global pixel indices."""
    import rasterio
    from affine import Affine

    grid = config.parent_grid
    parent = Affine(*grid.transform)
    with rasterio.open(path) as dataset:
        if dataset.count != 1 or dataset.crs is None:
            raise ValueError("WorldPop source must be a single-band georeferenced raster")
        if dataset.crs.to_string() != coverage.crs:
            raise ValueError("WorldPop CRS differs from the pinned Bronze raster coverage")
        if dataset.crs.to_epsg() != 4326 or grid.crs != "EPSG:4326":
            raise ValueError("configured WorldPop global grid requires EPSG:4326 source data")
        if (abs(dataset.transform.a - coverage.resolution_x) > 1e-12
            or abs(abs(dataset.transform.e) - coverage.resolution_y) > 1e-12
            or dataset.nodata != coverage.nodata):
            raise ValueError("WorldPop raster metadata differs from pinned Bronze coverage")
        if abs(dataset.transform.a - parent.a) > 1e-9 or abs(dataset.transform.e - parent.e) > 1e-9:
            raise ValueError("WorldPop resolution does not align with the configured parent grid")
        column_offset = round((dataset.transform.c - parent.c) / parent.a)
        row_offset = round((dataset.transform.f - parent.f) / parent.e)
        expected = parent * Affine.translation(column_offset, row_offset)
        if any(abs(actual - wanted) > 1e-7 for actual, wanted in zip(
            tuple(dataset.transform)[:6], tuple(expected)[:6], strict=True
        )):
            raise ValueError("WorldPop crop origin cannot be located on the configured parent grid")
        if (row_offset < 0 or column_offset < 0
            or row_offset + dataset.height > grid.height
            or column_offset + dataset.width > grid.width):
            raise ValueError("WorldPop raster extent exceeds the configured parent grid")
        return PopulationRasterInput(
            source_id=config.source_id, object_id=coverage.object_id,
            object_uri=coverage.object_uri, checksum=coverage.checksum,
            reference_year=coverage.reference_year,
            available_at=coverage.available_at,
            semantics=config.population_semantics,
            parent_transform=grid.transform, parent_width=grid.width,
            parent_height=grid.height, row_offset=row_offset,
            column_offset=column_offset, crs=grid.crs,
            population_unit=config.population_unit,
        )
