"""Read the audited Crossing inputs through Spark time travel."""

from __future__ import annotations

from typing import TYPE_CHECKING

from flashflood_data.pipelines.silver_crossings.models import (
    BASIN_INPUT,
    INPUT_FIELDS,
    OSM_INPUT,
    RIVER_INPUT,
    ROAD_INPUT,
    VERSION_FIELDS,
    validate_input_schema,
)
from flashflood_data.pipelines.silver_crossings.pipeline import CrossingsBuildPlan
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

_SPARK_TYPES = {"bigint": "long"}


def read_crossing_inputs(
    spark: SparkSession,
    plan: CrossingsBuildPlan,
    catalog: str,
) -> tuple[DataFrame, DataFrame, DataFrame] | tuple[DataFrame, DataFrame, DataFrame, DataFrame]:
    from pyspark.errors import AnalysisException
    from pyspark.sql import functions as F

    versions = {
        ROAD_INPUT: plan.bundle.road_version,
        RIVER_INPUT: plan.bundle.river_version,
        BASIN_INPUT: plan.bundle.basin_version,
    }
    inputs = {}
    snapshots = SparkSnapshotManager(catalog)
    for pin in plan.bundle.snapshots:
        try:
            raw = snapshots.read(spark, pin)
            types = {name: _SPARK_TYPES.get(kind, kind) for name, kind in raw.dtypes}
        except AnalysisException as error:
            raise ValueError(
                f"cannot read Crossing input {pin.table} at pinned snapshot {pin.snapshot_id}"
            ) from error
        validate_input_schema(pin.table, types)
        if pin.table == OSM_INPUT:
            road_objects = inputs[ROAD_INPUT].select(F.col("source_object_id").alias("object_id"))
            tags = F.from_json("tags_json", "map<string,string>")
            waterway = F.lower(F.trim(tags.getItem("waterway")))
            inputs[OSM_INPUT] = (
                raw.filter(
                    (F.col("osm_type") == "way")
                    & F.col("quality_status").isin("passed", "warning")
                    & waterway.isin("river", "stream")
                )
                .join(road_objects, "object_id", "left_semi")
                .select(
                    F.col("osm_id").alias("waterway_osm_id"),
                    F.col("object_id").alias("waterway_object_id"),
                    "geometry_wkb",
                    "crs",
                )
            )
            continue
        version = versions[pin.table]
        selected = raw.filter(F.col(VERSION_FIELDS[pin.table]) == version)
        if pin.table == BASIN_INPUT:
            selected = selected.filter(F.col("valid_to").isNull())
        if selected.limit(1).count() == 0:
            raise ValueError(
                f"{pin.table} version {version} has no rows in pinned snapshot {pin.snapshot_id}"
            )
        inputs[pin.table] = selected.select(
            *(field for field in INPUT_FIELDS[pin.table] if field != "valid_to")
        )
    required = inputs[ROAD_INPUT], inputs[RIVER_INPUT], inputs[BASIN_INPUT]
    if OSM_INPUT in inputs:
        return (*required, inputs[OSM_INPUT])
    return required
