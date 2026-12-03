"""Measure joint native-grid WorldCover and HYSOGs250m classes by basin."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass
from itertools import combinations
from math import ceil, floor, fsum, isclose, isfinite
from pathlib import Path

import numpy as np
import rasterio
import shapely
from pyproj import Transformer
from rasterio.crs import CRS
from rasterio.features import geometry_mask
from rasterio.io import DatasetReader
from rasterio.windows import Window, from_bounds
from shapely.geometry.base import BaseGeometry

from flashflood_data.pipelines.silver_curve_number.config import PERMANENT_WATER_CLASS

_WGS84 = CRS.from_epsg(4326)
_TO_EQUAL_AREA = Transformer.from_crs(4326, 6933, always_xy=True)
_MAX_BLOCK_SIZE = 1024
_MAX_SEGMENT_DEGREES = 0.00025


@dataclass(frozen=True)
class BasinComposition:
    basin_area_m2: float
    area_by_class_m2: dict[tuple[int, int | None], float]


def _validate_raster(dataset: DatasetReader) -> None:
    if dataset.crs != _WGS84:
        raise ValueError(f"{dataset.name} requires EPSG:4326")
    transform = dataset.transform
    if (
        not all(isfinite(value) for value in transform[:6])
        or transform.b != 0
        or transform.d != 0
        or transform.a <= 0
        or transform.e >= 0
    ):
        raise ValueError(f"{dataset.name} requires a north-up grid")
    if dataset.count != 1 or not np.issubdtype(dataset.dtypes[0], np.integer):
        raise ValueError(f"{dataset.name} requires a single band of integer class codes")


def _validate_tiles(tiles: list[DatasetReader], soil: DatasetReader) -> None:
    for tile in tiles:
        if tile.transform.a > soil.transform.a or -tile.transform.e > -soil.transform.e:
            raise ValueError("WorldCover must be at least as fine as HYSOGs250m")
    for left, right in combinations(tiles, 2):
        if not (
            isclose(left.transform.a, right.transform.a, rel_tol=1e-10)
            and isclose(left.transform.e, right.transform.e, rel_tol=1e-10)
        ):
            raise ValueError("WorldCover tiles must share the same grid resolution")
        a, b = left.bounds, right.bounds
        x_overlap = min(a.right, b.right) - max(a.left, b.left)
        y_overlap = min(a.top, b.top) - max(a.bottom, b.bottom)
        if min(x_overlap, y_overlap) > 1e-10:
            raise ValueError(f"WorldCover tiles overlap: {left.name}, {right.name}")


def _windows(dataset: DatasetReader, basin: BaseGeometry) -> Iterator[Window]:
    extent = from_bounds(*basin.bounds, transform=dataset.transform)
    left = max(0, floor(extent.col_off))
    top = max(0, floor(extent.row_off))
    right = min(dataset.width, ceil(extent.col_off + extent.width))
    bottom = min(dataset.height, ceil(extent.row_off + extent.height))
    if left >= right or top >= bottom:
        return

    block_rows, block_cols = (min(size, _MAX_BLOCK_SIZE) for size in dataset.block_shapes[0])
    for row in range(top // block_rows * block_rows, bottom, block_rows):
        start_row = max(row, top)
        stop_row = min(row + block_rows, bottom)
        for col in range(left // block_cols * block_cols, right, block_cols):
            start_col = max(col, left)
            stop_col = min(col + block_cols, right)
            yield Window(start_col, start_row, stop_col - start_col, stop_row - start_row)


def _project_coordinates(coordinates: np.ndarray) -> np.ndarray:
    x, y = _TO_EQUAL_AREA.transform(coordinates[:, 0], coordinates[:, 1])
    return np.column_stack((x, y))


def _equal_area(geometry: BaseGeometry | np.ndarray) -> float | np.ndarray:
    # Parallel and meridian edges remain straight in EPSG:6933. Segmentize
    # oblique geographic basin edges before approximating their projected curves.
    dense = shapely.segmentize(geometry, _MAX_SEGMENT_DEGREES)
    return shapely.area(shapely.transform(dense, _project_coordinates))


def _pixel_areas(
    x: np.ndarray, y: np.ndarray, transform, basin: BaseGeometry
) -> tuple[np.ndarray, np.ndarray | None] | None:
    height, width = len(y) - 1, len(x) - 1
    rectangle = shapely.box(x[0], y[-1], x[-1], y[0])
    if not shapely.intersects(basin, rectangle):
        return None

    eastings, _ = _TO_EQUAL_AREA.transform(x, np.zeros_like(x))
    _, northings = _TO_EQUAL_AREA.transform(np.zeros_like(y), y)
    full_pixel_areas = -np.diff(northings)[:, None] * np.diff(eastings)
    if shapely.covers(basin, rectangle):
        return full_pixel_areas, None

    clipped_basin = shapely.intersection(basin, rectangle)
    if clipped_basin.area == 0:
        return None

    shape = (height, width)
    centers = geometry_mask([clipped_basin], shape, transform, invert=True)
    areas = np.where(centers, full_pixel_areas, 0)
    edge_pixels = geometry_mask(
        [clipped_basin.boundary], shape, transform, all_touched=True, invert=True
    )
    rows, cols = np.nonzero(edge_pixels)
    cells = shapely.box(x[cols], y[rows + 1], x[cols + 1], y[rows])
    intersections = shapely.intersection(clipped_basin, cells)
    areas[rows, cols] = _equal_area(intersections)
    return areas, edge_pixels


def _soil_indices(edges: np.ndarray, origin: float, step: float) -> tuple[np.ndarray, np.ndarray]:
    positions = (edges - origin) / step
    # Endpoints on a grid line have zero area in the neighboring cell. The
    # tolerance removes round-off from nominally coincident geographic edges.
    start = np.floor(positions[:-1] + 1e-9).astype(int)
    end = np.floor(positions[1:] - 1e-9).astype(int)
    return start, end


def _paired_class_areas(
    covers: np.ma.MaskedArray,
    soil: DatasetReader,
    basin: BaseGeometry,
    x: np.ndarray,
    y: np.ndarray,
    pixel_areas: np.ndarray,
    edges: np.ndarray | None,
) -> Iterator[tuple[tuple[int, int], float]]:
    soil_transform = soil.transform
    first_col, last_col = _soil_indices(x, soil_transform.c, soil_transform.a)
    first_row, last_row = _soil_indices(y, soil_transform.f, soil_transform.e)
    col_start, col_stop = max(0, first_col[0]), min(soil.width, last_col[-1] + 1)
    row_start, row_stop = max(0, first_row[0]), min(soil.height, last_row[-1] + 1)
    if col_start >= col_stop or row_start >= row_stop:
        return
    soils = soil.read(
        1, window=Window(col_start, row_start, col_stop - col_start, row_stop - row_start),
        masked=True,
    )
    row_split = first_row != last_row
    col_split = first_col != last_col
    split = row_split[:, None] | col_split
    inside = (
        (first_row[:, None] >= row_start) & (first_row[:, None] < row_stop)
        & (first_col >= col_start) & (first_col < col_stop)
    )
    native = soils[np.ix_(
        np.clip(first_row - row_start, 0, soils.shape[0] - 1),
        np.clip(first_col - col_start, 0, soils.shape[1] - 1),
    )]
    yield from _class_areas(covers, native, np.where(inside & ~split, pixel_areas, 0))

    rows, cols = np.nonzero(split & (pixel_areas > 0) & ~np.ma.getmaskarray(covers))
    if not len(rows):
        return
    # A WorldCover cell overlaps at most two coarse HSG cells per axis.
    # Process only the strips crossed by a coarse boundary.
    for row_index, selected_rows in ((first_row, True), (last_row, row_split)):
        for col_index, selected_cols in ((first_col, True), (last_col, col_split)):
            hsg_rows, hsg_cols = row_index[rows], col_index[cols]
            valid = (
                (hsg_rows >= row_start) & (hsg_rows < row_stop)
                & (hsg_cols >= col_start) & (hsg_cols < col_stop)
            )
            if selected_rows is not True:
                valid &= selected_rows[rows]
            if selected_cols is not True:
                valid &= selected_cols[cols]
            sy, sx = hsg_rows[valid], hsg_cols[valid]
            cy, cx = rows[valid], cols[valid]
            if not len(cy):
                continue
            west = np.maximum(x[cx], soil_transform.c + sx * soil_transform.a)
            east = np.minimum(x[cx + 1], soil_transform.c + (sx + 1) * soil_transform.a)
            north = np.minimum(y[cy], soil_transform.f + sy * soil_transform.e)
            south = np.maximum(y[cy + 1], soil_transform.f + (sy + 1) * soil_transform.e)
            min_x, min_y = _TO_EQUAL_AREA.transform(west, south)
            max_x, max_y = _TO_EQUAL_AREA.transform(east, north)
            weights = (max_x - min_x) * (max_y - min_y)
            if edges is not None:
                boundary = edges[cy, cx]
                boxes = shapely.box(west[boundary], south[boundary], east[boundary], north[boundary])
                weights[boundary] = _equal_area(shapely.intersection(basin, boxes))
            yield from _class_areas(covers[cy, cx], soils[sy - row_start, sx - col_start], weights)


def _class_areas(
    covers: np.ma.MaskedArray, soils: np.ma.MaskedArray, pixel_areas: np.ndarray
) -> Iterator[tuple[tuple[int, int], float]]:
    valid = (pixel_areas > 0) & ~np.ma.getmaskarray(covers) & ~np.ma.getmaskarray(soils)
    cover_codes = covers.data[valid]
    soil_codes = soils.data[valid]
    weights = pixel_areas[valid]
    if covers.dtype == soils.dtype == np.uint8:
        # Both official products are bytes. One histogram avoids sorting millions
        # of identical pixel pairs and has at most 65,536 bins.
        pairs = (cover_codes.astype(np.uint16) << 8) | soil_codes
        areas = np.bincount(pairs, weights=weights)
        for key in np.flatnonzero(areas):
            yield divmod(int(key), 256), float(areas[key])
        return

    classes = np.empty(len(weights), [("cover", covers.dtype), ("soil", soils.dtype)])
    classes["cover"] = cover_codes
    classes["soil"] = soil_codes
    keys, indices = np.unique(classes, return_inverse=True)
    areas = np.bincount(indices, weights=weights)
    for (cover, hsg), area in zip(keys, areas, strict=True):
        yield (int(cover), int(hsg)), float(area)


def overlay_basin(
    basin_geometry: BaseGeometry,
    hsg_path: Path | str,
    worldcover_paths: Iterable[Path | str],
) -> BasinComposition:
    """Compute square metres per raw class pair and the full WGS84 basin area."""
    basin = shapely.force_2d(basin_geometry)
    if basin.geom_type not in {"Polygon", "MultiPolygon"} or basin.is_empty or not basin.is_valid:
        raise ValueError("Curve-number overlay requires a valid polygonal basin")
    west, south, east, north = basin.bounds
    if not (-180 <= west <= east <= 180 and -86 <= south <= north <= 86 and east - west < 180):
        raise ValueError("Basin lies outside the supported EPSG:6933 overlay extent")
    basin_area = float(_equal_area(basin))
    if not isfinite(basin_area) or basin_area <= 0:
        raise ValueError("Basin must have positive equal-area geometry")
    shapely.prepare(basin)
    totals: dict[tuple[int, int | None], float] = defaultdict(float)
    water_areas = []
    with ExitStack() as stack:
        soil = stack.enter_context(rasterio.open(hsg_path))
        _validate_raster(soil)
        tiles = []
        for path in sorted(worldcover_paths, key=str):
            cover = stack.enter_context(rasterio.open(path))
            _validate_raster(cover)
            tiles.append(cover)
        _validate_tiles(tiles, soil)

        for cover in tiles:
            for window in _windows(cover, basin):
                transform = cover.window_transform(window)
                x = transform.c + np.arange(int(window.width) + 1) * transform.a
                y = transform.f + np.arange(int(window.height) + 1) * transform.e
                areas = _pixel_areas(x, y, transform, basin)
                if areas is None:
                    continue
                pixel_areas, edges = areas
                covers = cover.read(1, window=window, masked=True)
                water = (covers.data == PERMANENT_WATER_CLASS) & ~np.ma.getmaskarray(covers)
                water_areas.append(float(np.sum(pixel_areas, where=water)))
                for class_codes, area in _paired_class_areas(
                    covers, soil, basin, x, y, pixel_areas, edges,
                ):
                    totals[class_codes] += area
    water_area = fsum(water_areas)
    paired_water = fsum(area for (cover, _), area in totals.items()
                        if cover == PERMANENT_WATER_CLASS)
    # The basin-clipped water area includes its soil-paired part. Only the
    # residual is eligible for the HSG-independent mapping.
    if water_area > paired_water and not isclose(water_area, paired_water, rel_tol=1e-9):
        totals[(PERMANENT_WATER_CLASS, None)] = water_area - paired_water
    return BasinComposition(basin_area, dict(totals))
