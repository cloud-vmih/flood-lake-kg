"""Spatially join full national reaches to selected local basins with Sedona."""

from __future__ import annotations

from typing import Any


def scope_reaches_to_basins(reaches: Any, relations: Any) -> Any:
    """Keep complete HydroRIVERS reaches with a nonzero segment in the selected basins."""
    keys = ["river_reach_id", "river_version"]
    members = relations.filter("length_inside_km > 0").select(*keys).distinct()
    return reaches.join(members, keys, "left_semi")


def overlay_reaches_with_basins(reaches: Any, basins: Any, config: Any) -> Any:
    from pyspark.sql import functions as F

    r = reaches.select(
        "river_reach_id",
        "river_version",
        "length_km",
        F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_reach_geom"),
    ).alias("r")
    b = basins.select(
        "basin_id", "basin_version", F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_basin_geom")
    ).alias("b")
    frame = r.join(b, F.expr("ST_Intersects(r._reach_geom,b._basin_geom)"), "inner")
    # Intersect in the same metric CRS as the full length. This retains a
    # point-only boundary touch as zero length and avoids double-counting pieces.
    frame = frame.withColumn(
        "_intersection",
        F.expr(
            f"ST_Intersection(ST_Transform(_reach_geom,'{config.target_crs}','{config.measurement_crs}'),"
            f"ST_Transform(_basin_geom,'{config.target_crs}','{config.measurement_crs}'))"
        ),
    ).withColumn("length_inside_km", F.expr("ST_Length(_intersection) / 1000.0"))
    return frame.select(
        "river_reach_id",
        "river_version",
        "basin_id",
        "basin_version",
        F.lit(config.geometry_processing_version).alias("geometry_processing_version"),
        "length_inside_km",
        (F.col("length_inside_km") / F.col("length_km")).alias("intersection_ratio"),
        F.when(F.col("length_inside_km") == 0, "touches")
        .when(F.expr("ST_Covers(_basin_geom,_reach_geom)"), "within")
        .otherwise("intersects")
        .alias("spatial_relation"),
        F.when(F.col("length_inside_km") == 0, "warning")
        .otherwise("passed")
        .alias("quality_status"),
    )
