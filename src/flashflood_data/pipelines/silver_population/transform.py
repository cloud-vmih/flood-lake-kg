"""Spark frame construction for the population cell and value tables."""

from __future__ import annotations

from typing import Any

SOURCE_GRID_COLUMNS = (
    "source_id", "source_grid_version", "source_grid_id", "cell_index", "row_index",
    "column_index", "geometry_wkb", "bbox_wgs84", "centroid_lon", "centroid_lat",
    "resolution_x", "resolution_y", "crs", "scope_ids",
)
POPULATION_COLUMNS = (
    "source_id", "source_grid_version", "source_grid_id", "population_version",
    "reference_year", "population_count", "population_density",
    "children_population", "elderly_population", "population_unit", "available_at",
    "source_object_id", "source_checksum", "quality_status",
)


def build_population_frames(staged_uri: str, spark: Any) -> tuple[Any, Any]:
    """Read staged windows and return deduplicated grid/value frames in contract order."""
    from pyspark.sql import functions as F

    staged = spark.read.parquet(staged_uri)
    # Raster staging emits exactly one record per parent-grid pixel, so these
    # projections are already unique. Avoid a wide hash aggregation over WKB.
    grid = staged.select(*SOURCE_GRID_COLUMNS).withColumn("row_index", F.col("row_index").cast("int")) \
     .withColumn("column_index", F.col("column_index").cast("int"))
    values = staged.select(*POPULATION_COLUMNS, "geometry_wkb", "crs").withColumn(
        "reference_year", F.col("reference_year").cast("int")
    ) \
     .withColumn("population_count", F.col("population_count").cast("double")) \
     .withColumn("population_density", F.col("population_density").cast("double")) \
     .withColumn("children_population", F.col("children_population").cast("double")) \
     .withColumn("elderly_population", F.col("elderly_population").cast("double")) \
     .withColumn("available_at", F.col("available_at").cast("timestamp"))
    return grid, values
