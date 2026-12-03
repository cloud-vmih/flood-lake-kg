"""Pure, stable spatial grid identities shared by Silver pipelines."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from hashlib import sha256

import shapely
from affine import Affine
from shapely.geometry import box
from shapely.geometry.base import BaseGeometry


@dataclass(frozen=True)
class GridDefinition:
    """Globally anchored regular grid whose identity is independent of an AOI."""

    source_id: str
    source_grid_version: str
    resolution_x: float
    resolution_y: float
    north: float
    west: float
    width: int
    height: int
    crs: str

    @classmethod
    def create(cls, *, source_id: str, resolution_x: float, resolution_y: float,
               north: float, west: float, width: int, height: int,
               crs: str = "EPSG:4326") -> GridDefinition:
        values = {"source_id": source_id, "resolution_x": resolution_x,
                  "resolution_y": resolution_y, "north": north, "west": west,
                  "width": width, "height": height, "crs": crs}
        canonical = json.dumps(values, sort_keys=True, separators=(",", ":"))
        version = f"regular-grid-{sha256(canonical.encode()).hexdigest()[:16]}"
        return cls(source_grid_version=version, **values)


@dataclass(frozen=True)
class AffineGridDefinition:
    """A north-up raster grid identified by its full parent affine and dimensions."""

    source_id: str
    source_grid_version: str
    transform: tuple[float, float, float, float, float, float]
    width: int
    height: int
    crs: str

    @classmethod
    def create(cls, *, source_id: str, transform: Affine | tuple[float, ...],
               width: int, height: int, crs: str) -> AffineGridDefinition:
        affine = transform if isinstance(transform, Affine) else Affine(*transform[:6])
        if not math.isclose(affine.b, 0.0, abs_tol=1e-12) or not math.isclose(affine.d, 0.0, abs_tol=1e-12):
            raise ValueError("rotated or skewed population rasters are not supported")
        if affine.a <= 0 or affine.e >= 0 or width < 1 or height < 1 or not crs:
            raise ValueError("population grid must be north-up with positive dimensions and CRS")
        values = {"source_id": source_id,
                  "transform": (affine.a, affine.b, affine.c, affine.d, affine.e, affine.f),
                  "width": int(width), "height": int(height), "crs": crs}
        canonical = json.dumps(values, sort_keys=True, separators=(",", ":"))
        version = f"affine-grid-{sha256(canonical.encode()).hexdigest()[:20]}"
        return cls(source_grid_version=version, **values)


def _candidate_range(low: float, high: float, origin: float, step: float, count: int) -> range:
    start = max(0, math.floor((low - origin) / step))
    stop = min(count - 1, math.floor((high - origin) / step))
    return range(start, stop + 1)


def build_grid_rows(definition: GridDefinition, geometry: BaseGeometry,
                    scope_id: str) -> list[dict[str, object]]:
    """Build intersecting regular-grid cells while retaining global indices."""
    if geometry.is_empty:
        raise ValueError("grid scope geometry cannot be empty")
    if not geometry.is_valid:
        raise ValueError("grid scope geometry must be valid")
    west, south, east, north = geometry.bounds
    columns = _candidate_range(west, east, definition.west,
                               definition.resolution_x, definition.width)
    first_row = max(0, math.floor((definition.north - north) / definition.resolution_y))
    last_row = min(definition.height - 1,
                   math.floor((definition.north - south) / definition.resolution_y))
    result = []
    for row in range(first_row, last_row + 1):
        top = definition.north - row * definition.resolution_y
        bottom = top - definition.resolution_y
        for column in columns:
            left = definition.west + column * definition.resolution_x
            right = left + definition.resolution_x
            if not box(left, bottom, right, top).intersects(geometry):
                continue
            cell_index = row * definition.width + column
            result.append({"source_id": definition.source_id,
                "source_grid_version": definition.source_grid_version,
                "source_grid_id": f"row={row},col={column}", "cell_index": cell_index,
                "row_index": row, "column_index": column,
                "geometry_wkb": shapely.to_wkb(box(left, bottom, right, top), byte_order=1, output_dimension=2),
                "bbox_wgs84": [left, bottom, right, top],
                "centroid_lon": round((left + right) / 2, 10),
                "centroid_lat": round((bottom + top) / 2, 10),
                "resolution_x": definition.resolution_x, "resolution_y": definition.resolution_y,
                "crs": definition.crs, "scope_ids": [scope_id]})
    return sorted(result, key=lambda item: int(item["cell_index"]))


def grid_cell_center(definition: GridDefinition, source_grid_id: str) -> tuple[float, float]:
    """Return (latitude, longitude) for a stable row/column grid cell ID."""
    try:
        row_text, column_text = source_grid_id.split(",")
        row, column = int(row_text.removeprefix("row=")), int(column_text.removeprefix("col="))
    except (ValueError, AttributeError) as error:
        raise ValueError(f"invalid source grid ID: {source_grid_id}") from error
    if not 0 <= row < definition.height or not 0 <= column < definition.width:
        raise ValueError(f"source grid ID is outside its definition: {source_grid_id}")
    return (round(definition.north - (row + .5) * definition.resolution_y, 10),
            round(definition.west + (column + .5) * definition.resolution_x, 10))


def affine_cell_id(row: int, column: int) -> str:
    if row < 0 or column < 0:
        raise ValueError("global raster row and column must be nonnegative")
    return f"row={row},col={column}"
