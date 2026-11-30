"""Spark/Sedona transformations for facility normalization and basin relations."""

from __future__ import annotations

import struct
from typing import Any

from flashflood_data.pipelines.silver_facilities.config import FacilitiesConfig


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _facility_type_expression(config: FacilitiesConfig) -> str:
    # Config insertion order is the documented precedence when one OSM feature
    # happens to carry more than one approved facility tag.
    branches = []
    for tag_key, mapping in config.tag_mapping.items():
        key = _sql_literal(tag_key)
        for tag_value, facility_type in mapping.items():
            branches.append(
                f"WHEN element_at(_tags, {key}) = {_sql_literal(tag_value)} "
                f"THEN {_sql_literal(facility_type)}"
            )
    return "CASE " + " ".join(branches) + " ELSE NULL END"


def _wkb_geometry_end(data: bytes, offset: int = 0, depth: int = 0) -> int:
    """Return the end offset of one structurally valid OGC/EWKB geometry."""
    if depth > 64 or offset + 5 > len(data):
        raise ValueError("truncated or excessively nested WKB")
    byte_order = data[offset]
    if byte_order not in (0, 1):
        raise ValueError("invalid WKB byte order")
    endian = "<" if byte_order == 1 else ">"
    type_word = struct.unpack_from(endian + "I", data, offset + 1)[0]
    cursor = offset + 5
    has_srid = bool(type_word & 0x20000000)
    has_z = bool(type_word & 0x80000000)
    has_m = bool(type_word & 0x40000000)
    base_type = type_word & 0x1FFFFFFF
    if base_type >= 3000:
        base_type -= 3000
        has_z = has_m = True
    elif base_type >= 2000:
        base_type -= 2000
        has_m = True
    elif base_type >= 1000:
        base_type -= 1000
        has_z = True
    if has_srid:
        cursor += 4
    dimensions = 2 + int(has_z) + int(has_m)
    if cursor > len(data):
        raise ValueError("truncated WKB SRID")

    def count_at(position: int) -> tuple[int, int]:
        if position + 4 > len(data):
            raise ValueError("truncated WKB count")
        count = struct.unpack_from(endian + "I", data, position)[0]
        return count, position + 4

    def coordinates(position: int, count: int) -> int:
        end = position + count * dimensions * 8
        if count > len(data) or end > len(data):
            raise ValueError("truncated WKB coordinates")
        return end

    if base_type == 1:
        return coordinates(cursor, 1)
    if base_type == 2:
        count, cursor = count_at(cursor)
        return coordinates(cursor, count)
    if base_type == 3:
        rings, cursor = count_at(cursor)
        for _ in range(rings):
            points, cursor = count_at(cursor)
            cursor = coordinates(cursor, points)
        return cursor
    if base_type in {4, 5, 6, 7}:
        children, cursor = count_at(cursor)
        for _ in range(children):
            cursor = _wkb_geometry_end(data, cursor, depth + 1)
        return cursor
    raise ValueError("unsupported WKB geometry type")


def _wkb_is_well_formed(value: bytes | bytearray | memoryview | None) -> bool:
    """Validate WKB framing without asking Sedona to parse untrusted bytes."""
    if value is None:
        return False
    try:
        data = bytes(value)
        return _wkb_geometry_end(data) == len(data)
    except (ValueError, struct.error, OverflowError):
        return False


def _aoi_frame(osm: Any, config: FacilitiesConfig, aoi: Any | None) -> Any:
    if aoi is not None:
        return aoi
    return osm.sparkSession.read.parquet(config.aoi_path)


def _validate_input_contract(osm: Any, config: FacilitiesConfig) -> None:
    required = {
        "object_id", "osm_type", "osm_id", "tags_json", "geometry_wkb", "crs",
        "bbox_wgs84", "source_retrieved_at",
    }
    missing = required - set(osm.columns)
    if missing:
        raise ValueError(f"OSM facilities input schema is missing columns: {sorted(missing)}")

    from pyspark.sql import functions as F

    tagged = osm.withColumn("_tags", F.from_json("tags_json", "map<string,string>"))
    mapped = tagged.where(F.expr(_facility_type_expression(config)).isNotNull())
    crs_rows = mapped.select("crs").distinct().collect()
    crs_values = {row["crs"] for row in crs_rows}
    if not crs_values:
        return
    if None in crs_values or any(not str(value).strip() for value in crs_values):
        raise ValueError("mapped OSM facilities contain a missing CRS")
    geotools_crs = osm.sparkSession._jvm.org.geotools.referencing.CRS
    for value in crs_values:
        try:
            geotools_crs.decode(str(value).strip())
        except Exception as error:  # noqa: BLE001 - JVM CRS errors cross the Spark boundary.
            raise ValueError(f"mapped OSM facilities contain an unknown CRS: {value!r}") from error


def build_facilities(
    osm: Any,
    config: FacilitiesConfig,
    *,
    aoi: Any | None = None,
    policy_id: str,
) -> Any:
    """Normalize approved OSM features and retain bad geometry rows for DQ reject."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BooleanType

    if not policy_id.strip():
        raise ValueError("facility version requires the quality policy ID")
    _validate_input_contract(osm, config)

    well_formed_wkb = F.udf(_wkb_is_well_formed, BooleanType())
    area = _aoi_frame(osm, config, aoi).select(
        F.expr("ST_GeomFromWKB(geometry)").alias("_aoi_geom")
    )
    aoi_prepared = area.select(
        "_aoi_geom",
        F.expr("ST_XMin(_aoi_geom)").alias("_aoi_min_x"),
        F.expr("ST_YMin(_aoi_geom)").alias("_aoi_min_y"),
        F.expr("ST_XMax(_aoi_geom)").alias("_aoi_max_x"),
        F.expr("ST_YMax(_aoi_geom)").alias("_aoi_max_y"),
    )
    tags = osm.withColumn("_tags", F.from_json("tags_json", "map<string,string>"))
    categorized = tags.withColumn("_facility_type", F.expr(_facility_type_expression(config)))
    prepared = categorized.withColumn(
        "_wkb_well_formed", well_formed_wkb(F.col("geometry_wkb"))
    )
    source_geom = F.when(
        F.col("_wkb_well_formed"), F.expr("ST_GeomFromWKB(geometry_wkb)")
    )
    canonical_geom = F.when(
        F.upper(F.col("crs")) == "EPSG:4326", source_geom
    ).otherwise(
        F.when(
            F.col("_wkb_well_formed"),
            F.expr("ST_Transform(ST_GeomFromWKB(geometry_wkb), crs, 'EPSG:4326')"),
        )
    )
    prepared = prepared.withColumn("_facility_geom", canonical_geom)

    candidates = prepared.where(
        F.col("_facility_type").isNotNull()
        & F.col("source_retrieved_at").isNotNull()
    )
    # Bounding boxes prune valid geometries. Invalid/malformed rows in the
    # candidate bbox are kept so the quality plan can reject and quarantine them.
    bbox_overlaps = (
        F.col("bbox_wgs84").isNull()
        | (
            (F.element_at(F.col("bbox_wgs84"), 1) <= F.col("_aoi_max_x"))
            & (F.element_at(F.col("bbox_wgs84"), 2) <= F.col("_aoi_max_y"))
            & (F.element_at(F.col("bbox_wgs84"), 3) >= F.col("_aoi_min_x"))
            & (F.element_at(F.col("bbox_wgs84"), 4) >= F.col("_aoi_min_y"))
        )
    )
    candidates = candidates.crossJoin(F.broadcast(aoi_prepared)).where(bbox_overlaps)
    geometry_valid = F.coalesce(
        F.expr("ST_IsValid(_facility_geom) AND NOT ST_IsEmpty(_facility_geom)"),
        F.lit(False),
    )
    in_aoi_or_rejected = F.when(
        ~geometry_valid, F.lit(True)
    ).otherwise(F.expr("ST_Intersects(_facility_geom, _aoi_geom)"))
    joined = candidates.withColumn("_dq_geometry_valid", geometry_valid).where(in_aoi_or_rejected)

    identity = F.concat_ws("|", "osm_type", "osm_id", "_facility_type")
    version_material = F.concat_ws(
        "|",
        "object_id",
        F.lit(config.mapping_version),
        F.lit(config.algorithm_version),
        F.lit(config.geometry_processing_version),
        F.lit(config.aoi_hash),
        F.lit(config.revision_policy_version),
        F.lit(config.contract_version),
        F.lit(policy_id),
    )
    return joined.select(
        F.sha2(identity, 256).alias("facility_id"),
        F.sha2(version_material, 256).alias("facility_version"),
        F.col("_facility_type").alias("facility_type"),
        F.element_at("_tags", F.lit("name")).alias("name"),
        F.when(
            F.col("_wkb_well_formed"),
            F.expr("ST_AsBinary(ST_Normalize(ST_Force_2D(_facility_geom)))"),
        ).otherwise(F.lit(None).cast("binary")).alias("geometry_wkb"),
        F.lit("EPSG:4326").alias("crs"),
        F.expr(
            "try_cast(coalesce(element_at(_tags, 'capacity'), element_at(_tags, 'beds')) AS INT)"
        ).alias("capacity"),
        F.lit(None).cast("int").alias("criticality_level"),
        F.col("object_id").alias("source_object_id"),
        F.col("source_retrieved_at").alias("valid_from"),
        F.lit(None).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
        F.col("osm_type").alias("_source_osm_type"),
        F.col("_dq_geometry_valid"),
    )


def mark_duplicate_candidates(facilities: Any) -> Any:
    """Flag same-name/type features from different OSM geometry types; never merge."""
    from pyspark.sql import functions as F

    named = facilities.withColumn("_duplicate_name", F.lower(F.trim(F.col("name"))))
    duplicate_keys = (
        named.where(F.col("_duplicate_name").isNotNull() & (F.col("_duplicate_name") != ""))
        .groupBy("_duplicate_name", "facility_type")
        .agg(F.countDistinct("_source_osm_type").alias("_osm_type_count"))
        .where(F.col("_osm_type_count") > 1)
        .select(
            "_duplicate_name",
            "facility_type",
            F.lit(True).alias("_dq_duplicate_candidate"),
        )
    )
    return (
        named.join(duplicate_keys, ["_duplicate_name", "facility_type"], "left")
        .withColumn(
            "_dq_duplicate_candidate",
            F.coalesce(F.col("_dq_duplicate_candidate"), F.lit(False)),
        )
        .drop("_duplicate_name")
    )


def link_facilities(facilities: Any, basins: Any, config: FacilitiesConfig) -> Any:
    """Create one relation per facility/basin intersection, preserving boundary cases."""
    from pyspark.sql import functions as F

    facility_frame = facilities.withColumn(
        "_facility_geom", F.expr("ST_GeomFromWKB(geometry_wkb)")
    ).withColumn(
        "_facility_bbox",
        F.array(
            F.expr("ST_XMin(_facility_geom)"),
            F.expr("ST_YMin(_facility_geom)"),
            F.expr("ST_XMax(_facility_geom)"),
            F.expr("ST_YMax(_facility_geom)"),
        ),
    )
    basin_frame = basins.select(
        "basin_id",
        "basin_version",
        "geometry_wkb",
        "bbox_wgs84",
    ).withColumn("_basin_geom", F.expr("ST_GeomFromWKB(geometry_wkb)"))

    linked = facility_frame.alias("f").join(
        F.broadcast(basin_frame).alias("b"),
        (F.element_at(F.col("f._facility_bbox"), 1) <= F.element_at(F.col("b.bbox_wgs84"), 3))
        & (F.element_at(F.col("f._facility_bbox"), 2) <= F.element_at(F.col("b.bbox_wgs84"), 4))
        & (F.element_at(F.col("f._facility_bbox"), 3) >= F.element_at(F.col("b.bbox_wgs84"), 1))
        & (F.element_at(F.col("f._facility_bbox"), 4) >= F.element_at(F.col("b.bbox_wgs84"), 2)),
        "inner",
    ).where(F.expr("ST_Intersects(f._facility_geom, b._basin_geom)"))

    within = F.expr("ST_Within(f._facility_geom, b._basin_geom)")
    return linked.select(
        F.col("f.facility_id").alias("facility_id"),
        F.col("f.facility_version").alias("facility_version"),
        F.col("b.basin_id").alias("basin_id"),
        F.col("b.basin_version").alias("basin_version"),
        F.lit(config.geometry_processing_version).alias("geometry_processing_version"),
        F.when(within, F.lit("within")).otherwise(F.lit("intersects")).alias("spatial_relation"),
        F.lit(None).cast("double").alias("distance_to_stream_m"),
        F.lit(None).cast("double").alias("distance_to_outlet_m"),
        F.when(within, F.lit("passed")).otherwise(F.lit("warning")).alias("quality_status"),
    )
