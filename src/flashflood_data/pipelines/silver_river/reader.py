"""Validate selected pinned inputs without importing Arrow or catalog clients."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class RiverInputs:
    reaches: Any
    basins: Any


def select_river_inputs(
    bronze: Any,
    basins: Any,
    source_objects: Any,
    config: Any,
    *,
    source_object_id: str,
    basin_version: str,
) -> RiverInputs:
    from pyspark.sql import functions as F

    objects = (
        source_objects.filter(F.col("object_id") == source_object_id)
        .select("source_id", "status")
        .collect()
    )
    if (
        len(objects) != 1
        or objects[0]["source_id"] != config.source_id
        or objects[0]["status"] != "available"
    ):
        raise ValueError("selected river source object must be unique, available HydroRIVERS")
    reaches = bronze.filter(F.col("object_id") == source_object_id)
    selected = basins.filter((F.col("basin_version") == basin_version) & F.col("valid_to").isNull())
    if selected.limit(1).count() == 0:
        raise ValueError("selected basin version has no current rows")
    if selected.groupBy("basin_id").count().filter("count <> 1").limit(1).count():
        raise ValueError("selected current basin IDs must be unique")
    invalid = selected.filter(
        F.expr(
            "crs <> 'EPSG:4326' OR geometry_wkb IS NULL OR NOT ST_IsValid(ST_GeomFromWKB(geometry_wkb)) OR ST_IsEmpty(ST_GeomFromWKB(geometry_wkb))"
        )
        | F.col("crs").isNull()
    )
    if invalid.limit(1).count():
        raise ValueError("selected current basin geometry must be valid WGS84")
    a = selected.select("basin_id", F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_a")).alias("a")
    b = selected.select("basin_id", F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_b")).alias("b")
    overlap = a.join(
        b, (F.col("a.basin_id") < F.col("b.basin_id")) & F.expr("ST_Intersects(_a,_b)"), "inner"
    ).filter(F.expr("ST_Area(ST_Intersection(_a,_b)) > 0"))
    if overlap.limit(1).count():
        raise ValueError("selected current basins must not overlap")
    return RiverInputs(reaches=reaches, basins=selected)
