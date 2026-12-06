"""Lazy Sedona normalization; retain full provider reaches and direction."""

from __future__ import annotations

from typing import Any

from flashflood_data.pipelines.silver_river.config import RiverNetworkConfig


def numeric_identifier_sql(expression: str) -> str:
    """Match integral numeric provider IDs without rounding fractional values."""
    return (
        f"CASE WHEN trim({expression}) RLIKE '^[+]?[0-9]+([.]0+)?$' "
        f"THEN CAST(try_cast({expression} AS DECIMAL(38,0)) AS STRING) END"
    )


def normalize_reaches(bronze: Any, config: RiverNetworkConfig, *, river_version: str) -> Any:
    """Parse JSON once and retain reject evidence beside exact output columns.

    Endpoint hashes describe exact coordinates only: provider links are authoritative
    and snap_tolerance_m is reserved for a future, separately versioned fallback.
    ST_Normalize is deliberately omitted because it can reverse line direction.
    """
    from pyspark.sql import functions as F

    if not river_version.strip():
        raise ValueError("river_version must not be empty")
    frame = bronze.withColumn("_fields", F.from_json("source_fields_json", "MAP<STRING,STRING>"))
    for target, source in config.field_map.items():
        frame = frame.withColumn("_source_" + target, F.col("_fields").getItem(source))
    frame = frame.withColumn(
        "hydrorivers_id", F.expr(numeric_identifier_sql("_source_river_reach_id"))
    )
    frame = frame.withColumn(
        "_next_down_id", F.expr(numeric_identifier_sql("_source_next_down_id"))
    )
    frame = frame.withColumn(
        "_raw_geometry",
        F.when(F.length("geometry_wkb") > 0, F.expr("ST_GeomFromWKB(geometry_wkb)")),
    )
    # Missing CRS and non-line source geometries remain row rejects. All spatial
    # work stays in JVM Sedona; no Python geometry row UDFs.
    frame = frame.withColumn(
        "_line_geometry",
        F.when(
            F.expr(
                "ST_GeometryType(_raw_geometry) IN ('ST_LineString','ST_MultiLineString','LineString','MultiLineString')"
            )
            & F.col("crs").isNotNull()
            & (F.trim("crs") != ""),
            F.expr("ST_Force_2D(ST_MakeValid(_raw_geometry))"),
        ),
    )
    frame = frame.withColumn(
        "_geom",
        F.when(F.upper("crs") == config.target_crs, F.col("_line_geometry")).otherwise(
            F.expr(f"ST_Transform(_line_geometry, crs, '{config.target_crs}')")
        ),
    )
    frame = frame.withColumn(
        "_geometry_usable",
        F.coalesce(
            F.expr(
                "_geom IS NOT NULL AND NOT ST_IsEmpty(_geom) AND ST_GeometryType(_geom) IN "
                "('ST_LineString','ST_MultiLineString','LineString','MultiLineString')"
            ),
            F.lit(False),
        ),
    )
    frame = frame.withColumn(
        "_metric_geom",
        F.expr(f"ST_Transform(_geom, '{config.target_crs}', '{config.measurement_crs}')"),
    )
    frame = frame.withColumn(
        "_first_line",
        F.expr(
            "CASE WHEN ST_GeometryType(_geom) IN ('ST_MultiLineString','MultiLineString') THEN ST_GeometryN(_geom,0) ELSE _geom END"
        ),
    ).withColumn(
        "_last_line",
        F.expr(
            "CASE WHEN ST_GeometryType(_geom) IN ('ST_MultiLineString','MultiLineString') THEN ST_GeometryN(_geom,ST_NumGeometries(_geom)-1) ELSE _geom END"
        ),
    )
    name = (
        F.col("_source_river_name")
        if "river_name" in config.field_map
        else F.lit(None).cast("string")
    )
    return frame.select(
        F.concat(F.lit(config.source_id + ":"), F.col("hydrorivers_id")).alias("river_reach_id"),
        F.lit(river_version).alias("river_version"),
        F.expr("ST_AsBinary(_geom)").alias("geometry_wkb"),
        F.lit(config.target_crs).alias("crs"),
        "hydrorivers_id",
        F.lit(None).cast("string").alias("osm_way_id"),
        name.alias("river_name"),
        F.expr("try_cast(_source_stream_order AS INT)").alias("stream_order"),
        F.expr("ST_Length(_metric_geom) / 1000.0").alias("length_km"),
        F.expr("sha2(ST_AsBinary(ST_StartPoint(_first_line)),256)").alias("upstream_node_id"),
        F.expr("sha2(ST_AsBinary(ST_EndPoint(_last_line)),256)").alias("downstream_node_id"),
        F.col("object_id").alias("source_object_id"),
        "_next_down_id",
        "_geometry_usable",
        F.col("source_feature_id").alias("_source_feature_id"),
    )
