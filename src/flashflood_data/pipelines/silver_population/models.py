"""Small immutable records for Population planning and raster staging."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class PopulationRasterInput:
    source_id: str
    object_id: str
    object_uri: str
    checksum: str
    reference_year: int
    available_at: datetime
    semantics: str
    # Parent affine and global dimensions are required even when the object is a crop.
    parent_transform: tuple[float, float, float, float, float, float]
    parent_width: int
    parent_height: int
    row_offset: int
    column_offset: int
    crs: str
    population_unit: str


@dataclass(frozen=True)
class PopulationStagingResult:
    uri: str
    checksum: str
    row_count: int
    grid_version: str
    population_version: str
    object_id: str
    reference_year: int
    boundaries_hash: str = ""
