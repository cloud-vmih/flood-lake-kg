"""Windowed raster staging; keeps only cells intersecting the selected AOI."""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import rasterio
import shapely
from affine import Affine
from pyproj import Transformer
from rasterio.errors import WindowError
from rasterio.features import geometry_window
from rasterio.windows import Window
from shapely.geometry import Polygon, mapping
from shapely.geometry.base import BaseGeometry
from shapely.ops import transform as transform_geometry

from flashflood_data.pipelines.silver_population.models import PopulationRasterInput
from flashflood_data.shared.spatial_grid import AffineGridDefinition, affine_cell_id


def population_version(*, source_id: str, object_id: str, checksum: str, semantics: str,
                       reference_year: int, scope_hash: str, policy_version: str) -> str:
    payload = json.dumps({"source_id": source_id, "object_id": object_id,
                          "checksum": checksum, "semantics": semantics,
                          "reference_year": reference_year,
                          "scope_hash": scope_hash, "policy_version": policy_version},
                         sort_keys=True, separators=(",", ":"))
    return "population-" + hashlib.sha256(payload.encode()).hexdigest()[:24]


def _transform_polygon(polygon: BaseGeometry, transformer: Transformer) -> BaseGeometry:
    return transform_geometry(transformer.transform, polygon)


def stage_population_raster(*, raster_path: Path, output_path: Path,
                            raster_input: PopulationRasterInput, aoi_wgs84: BaseGeometry,
                            scope_hash: str, block_size: int,
                            metric_crs: str = "EPSG:6933",
                            policy_version: str = "population-v1") -> dict[str, object]:
    """Stream AOI-intersecting native cells to Parquet without resampling values.

    Parent affine/dimensions and offsets are explicit to prevent a crop from silently
    becoming a new grid. The AOI controls membership only; a cell's value stays whole.
    """
    if aoi_wgs84.is_empty or not aoi_wgs84.is_valid:
        raise ValueError("population AOI must be non-empty and valid")
    if block_size < 1:
        raise ValueError("block_size must be positive")
    affine = Affine(*raster_input.parent_transform)
    grid = AffineGridDefinition.create(
        source_id=raster_input.source_id,
        transform=affine,
        width=raster_input.parent_width,
        height=raster_input.parent_height,
        crs=raster_input.crs,
    )
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.unlink(missing_ok=True)
    writer = None
    row_count = 0
    scope_id = f"exposure-aoi-{scope_hash[:16]}"
    pop_version = population_version(source_id=grid.source_id, object_id=raster_input.object_id,
        checksum=raster_input.checksum, semantics=raster_input.semantics,
        reference_year=raster_input.reference_year,
        scope_hash=scope_hash, policy_version=policy_version)
    try:
        with rasterio.open(raster_path) as dataset:
            if dataset.count != 1 or dataset.crs is None:
                raise ValueError("WorldPop must be a georeferenced single-band raster")
            if not np.allclose(tuple(dataset.transform)[:6], raster_input.parent_transform, rtol=0, atol=1e-9):
                expected_crop = affine * Affine.translation(raster_input.column_offset, raster_input.row_offset)
                if not np.allclose(tuple(dataset.transform)[:6], tuple(expected_crop)[:6], rtol=0, atol=1e-7):
                    raise ValueError("raster affine does not match its pinned parent grid and offsets")
            if raster_input.row_offset + dataset.height > raster_input.parent_height or raster_input.column_offset + dataset.width > raster_input.parent_width:
                raise ValueError("raster crop exceeds pinned parent-grid dimensions")
            transformer = Transformer.from_crs(dataset.crs, "EPSG:4326", always_xy=True)
            metric_transformer = Transformer.from_crs(dataset.crs, metric_crs, always_xy=True)
            aoi_native = _transform_polygon(
                aoi_wgs84, Transformer.from_crs("EPSG:4326", dataset.crs, always_xy=True)
            )
            try:
                selected_window = geometry_window(dataset, [mapping(aoi_native)]).round_offsets().round_lengths()
                row_start = max(0, int(selected_window.row_off))
                col_start = max(0, int(selected_window.col_off))
                row_stop = min(dataset.height, int(selected_window.row_off + selected_window.height))
                col_stop = min(dataset.width, int(selected_window.col_off + selected_window.width))
            except WindowError:
                row_start = col_start = row_stop = col_stop = 0
            nodata = dataset.nodata
            for row0 in range(row_start, row_stop, block_size):
                for col0 in range(col_start, col_stop, block_size):
                    window = Window(col0, row0, min(block_size, col_stop-col0),
                                    min(block_size, row_stop-row0))
                    values = dataset.read(1, window=window)
                    mask = dataset.read_masks(1, window=window) > 0
                    records = []
                    for local_row in range(values.shape[0]):
                        source_row = row0 + local_row
                        global_row = raster_input.row_offset + source_row
                        for local_col in range(values.shape[1]):
                            source_col = col0 + local_col
                            global_col = raster_input.column_offset + source_col
                            cell_native = Polygon([
                                dataset.transform * (source_col, source_row),
                                dataset.transform * (source_col + 1, source_row),
                                dataset.transform * (source_col + 1, source_row + 1),
                                dataset.transform * (source_col, source_row + 1),
                            ])
                            cell_wgs = _transform_polygon(cell_native, transformer)
                            if not cell_wgs.intersects(aoi_wgs84):
                                continue
                            val = float(values[local_row, local_col])
                            valid = bool(mask[local_row, local_col]) and math.isfinite(val) and (nodata is None or val != nodata)
                            count = val if valid and raster_input.semantics == "count_per_cell" else None
                            density = val if valid and raster_input.semantics == "density_per_area" else None
                            if density is not None:
                                metric_cell = _transform_polygon(cell_native, metric_transformer)
                                area = float(metric_cell.area)
                                if raster_input.population_unit == "persons_per_square_kilometer":
                                    area /= 1_000_000.0
                                elif raster_input.population_unit != "persons_per_square_meter":
                                    raise ValueError("density population unit must name square meters or kilometers")
                                density *= area
                                count, density = density, None
                            bbox = cell_wgs.bounds
                            records.append({
                                "source_id": grid.source_id,
                                "source_grid_version": grid.source_grid_version,
                                "source_grid_id": affine_cell_id(global_row, global_col),
                                "cell_index": global_row * grid.width + global_col,
                                "row_index": global_row, "column_index": global_col,
                                "geometry_wkb": shapely.to_wkb(cell_wgs, byte_order=1, output_dimension=2),
                                "bbox_wgs84": [float(item) for item in bbox],
                                "centroid_lon": float(cell_wgs.centroid.x),
                                "centroid_lat": float(cell_wgs.centroid.y),
                                "resolution_x": float(dataset.transform.a),
                                "resolution_y": float(abs(dataset.transform.e)),
                                "crs": "EPSG:4326", "scope_ids": [scope_id],
                                "population_version": pop_version,
                                "reference_year": raster_input.reference_year,
                                "population_count": count, "population_density": density,
                                "population_unit": "persons",
                                "children_population": None, "elderly_population": None,
                                "available_at": raster_input.available_at,
                                "source_object_id": raster_input.object_id,
                                "source_checksum": raster_input.checksum,
                                "quality_status": ("reject" if count is not None and
                                    (not math.isfinite(count) or count < 0) else
                                    "passed" if valid and count is not None else "warning"),
                            })
                    if records:
                        table = pa.Table.from_pylist(records)
                        if writer is None:
                            writer = pq.ParquetWriter(output_path, table.schema, compression="zstd")
                        writer.write_table(table)
                        row_count += len(records)
    finally:
        if writer is not None:
            writer.close()
    if row_count == 0:
        return {"row_count": 0, "grid_version": grid.source_grid_version,
                "population_version": pop_version, "checksum": None}
    digest = hashlib.sha256()
    with output_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    checksum = digest.hexdigest()
    return {"row_count": row_count, "grid_version": grid.source_grid_version,
            "population_version": pop_version, "checksum": checksum,
            "uri": str(output_path), "scope_id": scope_id}
