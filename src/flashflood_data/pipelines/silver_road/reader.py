"""Read only the OSM object and Sơn La basin version selected by the planner."""

from __future__ import annotations

from flashflood_data.pipelines.silver_road.pipeline import INPUTS
from flashflood_data.pipelines.study_area.routing import (
    load_routing_aoi,
    routing_osm_parser_version,
)
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager


def read_basins(spark, snapshots, config, basin_version, *, catalog):
    from pyspark.sql import functions as F

    pin = next(s for s in snapshots if s.table == INPUTS[2])
    basins = (
        SparkSnapshotManager(catalog)
        .read(spark, pin)
        .filter((F.col("basin_version") == basin_version) & F.col("valid_to").isNull())
        .select("basin_id", "basin_version", "geometry_wkb", "crs")
    )
    stats = basins.agg(
        F.count("*").alias("total"),
        F.countDistinct("basin_id").alias("unique"),
        F.count(
            F.when(F.col("geometry_wkb").isNotNull() & (F.col("crs") == config.target_crs), 1)
        ).alias("usable"),
    ).first()
    if not stats.total or stats.total != stats.unique or stats.total != stats.usable:
        raise ValueError("Road basin snapshot is empty or has invalid IDs or CRS")
    return basins


def read_road_inputs(spark, request, config, plan, *, catalog):
    from pyspark.sql import functions as F

    pins = {s.table: s for s in request.snapshots}
    reader = SparkSnapshotManager(catalog)
    matching = (
        reader.read(spark, pins[INPUTS[1]])
        .filter(
            (F.col("object_id") == plan.source_object_id)
            & (F.col("source_id") == config.source_id)
            & (F.col("status") == "available")
        )
        .limit(2)
        .count()
    )
    if matching != 1:
        raise ValueError("pinned Road OSM source object must be available and unique")
    osm = reader.read(spark, pins[INPUTS[0]]).filter(F.col("object_id") == plan.source_object_id)
    if plan.routing_aoi_version is not None:
        osm = osm.filter(
            F.col("parser_version") == routing_osm_parser_version(plan.routing_aoi_version)
        )
    basins = read_basins(spark, request.snapshots, config, plan.basin_version, catalog=catalog)
    return osm, basins


def read_routing_wkb(aoi_dir, version):
    return load_routing_aoi(aoi_dir, version=version).geometry.wkb if version else None
