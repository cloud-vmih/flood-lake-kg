"""Compute and materialize area-weighted WorldPop totals by region."""

from typing import Any

from flashflood_data.shared.spark.models import SparkApplicationRequest
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_SOURCE_COLUMNS = ("source_id", "source_grid_version", "population_version", "reference_year")
_ADMIN_COLUMNS = (
    "boundary_set", "boundary_version", "admin_level", "admin_id", "admin_name", "parent_admin_id",
)
_ADMIN_KEYS = _ADMIN_COLUMNS[:4]
_BASIN_KEYS = ("basin_id", "basin_version")


def _summarize(
    cells: Any, regions: Any, columns: tuple[str, ...], keys: tuple[str, ...],
    source: Any, build_signature: str,
) -> Any:
    from pyspark.sql import functions as F

    # Subdivide detailed province boundaries so each cell intersects small pieces.
    pieces = regions.select(*keys, F.expr("ST_SubDivideExplode(_region_geom, 256)").alias("_piece"))
    overlaps = cells.join(
        F.broadcast(pieces),
        F.expr("ST_Intersects(_cell_geom, _piece)"),
    ).select(
        *keys, "population_count", "_cell_area",
        F.expr("ST_Area(ST_Intersection(_cell_geom, _piece))").alias("_area"),
    ).where(F.col("_area") > 0)

    totals = overlaps.groupBy(*keys).agg(
        F.sum(
            F.col("population_count") * (F.col("_area") / F.col("_cell_area"))
        ).alias("population_count"),
        F.sum("_area").alias("grid_covered_area_m2"),
        F.sum(F.when(F.col("population_count").isNotNull(), F.col("_area"))
              .otherwise(0.0)).alias("valid_population_area_m2"),
    )
    return regions.select(*columns, "region_area_m2").join(
        totals, list(keys), "left",
    ).fillna(0.0, subset=["grid_covered_area_m2", "valid_population_area_m2"]).select(
        *columns,
        F.lit(build_signature).alias("build_signature"),
        *(F.lit(source[name]).cast("int" if name == "reference_year" else "string").alias(name)
          for name in _SOURCE_COLUMNS),
        F.round("population_count").cast("long").alias("population_count"),
        "region_area_m2", "grid_covered_area_m2", "valid_population_area_m2",
        F.least(F.lit(1.0), F.col("valid_population_area_m2") / F.col("region_area_m2"))
        .alias("coverage_fraction"),
    )


def population_rollups(
    spark: Any, values: Any, *, boundaries_uri: str,
    catalog: str, metric_crs: str, request: SparkApplicationRequest,
) -> tuple[tuple[str, Any, tuple[str, ...]], ...]:
    from pyspark.sql import functions as F

    sources = values.select(*_SOURCE_COLUMNS).distinct().take(2)
    if len(sources) != 1:
        raise ValueError("population rollup expects exactly one WorldPop revision per build")

    target = F.lit(metric_crs)

    def project(wkb: Any, crs: Any) -> Any:
        return F.call_function("ST_Transform", F.call_function("ST_GeomFromWKB", wkb), crs, target)

    boundaries = spark.read.parquet(boundaries_uri)
    geographic = F.lit("EPSG:4326")
    aoi_rows = boundaries.where(F.col("admin_level") == "__aoi").select("geometry_wkb").take(2)
    if len(aoi_rows) != 1:
        raise ValueError("population rollup expects exactly one exposure AOI")
    aoi = project(F.lit(bytes(aoi_rows[0]["geometry_wkb"])), geographic)
    admins = boundaries.where(F.col("admin_level") != "__aoi").withColumn(
        "_full_geom", project(F.col("geometry_wkb"), geographic),
    ).select(*_ADMIN_COLUMNS, "_full_geom")

    basin_snapshot = next(pin for pin in request.snapshots if pin.table == "silver.dim_basin")
    basins = SparkSnapshotManager(catalog).read(spark, basin_snapshot).where(
        (F.col("hydrobasins_level") == 12) & F.col("valid_to").isNull()
    ).withColumn(
        "_full_geom", project(F.col("geometry_wkb"), F.col("crs")),
    ).select(*_BASIN_KEYS, "_full_geom")

    # The staged row already pairs the value and geometry from the same native pixel.
    cells = values.select(
        "population_count", project(F.col("geometry_wkb"), F.col("crs")).alias("_cell_geom"),
    ).withColumn(
        "_cell_area", F.expr("ST_Area(_cell_geom)"),
    )

    outputs = []
    for table, regions, columns, keys in (
        ("silver.population_by_admin", admins, _ADMIN_COLUMNS, _ADMIN_KEYS),
        ("silver.population_by_basin", basins, _BASIN_KEYS, _BASIN_KEYS),
    ):
        scoped = regions.withColumn("region_area_m2", F.expr("ST_Area(_full_geom)")).withColumn(
            "_region_geom", F.call_function("ST_Intersection", F.col("_full_geom"), aoi),
        ).where(F.expr("ST_Area(_region_geom) > 0")).drop("_full_geom")
        frame = _summarize(cells, scoped, columns, keys, sources[0], request.build_signature)
        outputs.append((table, frame, (*keys, "build_signature")))
    return tuple(outputs)
