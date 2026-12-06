"""Distributed road terrain sampling and profile publication."""

import json
import os
import traceback
from dataclasses import asdict
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from flashflood_data.pipelines.silver_river.dem import DemTile
from flashflood_data.pipelines.silver_road.pipeline import canonical, digest
from flashflood_data.pipelines.silver_road_routing_profile.config import CONFIG_PATH, load_config
from flashflood_data.pipelines.silver_road_routing_profile.plan import (
    CHECKPOINT_NAMESPACE,
    EDGE,
    OSM,
    QUARANTINE,
    TERRAIN,
    TRAVEL,
    stage_request,
)
from flashflood_data.pipelines.silver_road_routing_profile.quality import (
    quality_plan,
    terrain_coverage_finding,
)
from flashflood_data.pipelines.silver_road_routing_profile.schemas import TABLE_KEYS, spark_schema
from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction
from flashflood_data.pipelines.silver_road_routing_profile.terrain import build_terrain_partition
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import (
    PublishedSnapshot,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.parquet_staging import (
    CHECKPOINT_ROOT,
    read_dataset,
    write_dataset,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import (
    apply_quality_plan,
    build_quarantine_frame,
    quality_rows,
)
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

ROOT = Path("/opt/flashflood")
UTC = timezone.utc  # noqa: UP017 - Spark workers use Python 3.10.
_EDGE_KEYS = ["road_edge_id", "road_version"]


def _build_terrain(edges, edge_snapshot, plan, config):
    rasters = plan["rasters"]

    def make_tiles(key):
        return tuple(
            DemTile(**{**tile, "bbox_wgs84": tuple(tile["bbox_wgs84"])}) for tile in rasters[key]
        )

    lineage = {
        "terrain_version": plan["terrain_version"],
        "road_snapshot_id": edge_snapshot.snapshot_id,
        "dem_coverage_snapshot_id": rasters["dem_snapshot_id"],
        "mountain_coverage_snapshot_id": rasters["mountain_snapshot_id"],
    }
    sample = partial(
        build_terrain_partition,
        dem_tiles=make_tiles("dem"),
        mountain_tiles=make_tiles("mountain"),
        config=config.terrain,
        lineage=lineage,
        endpoint=os.environ.get("MINIO_ENDPOINT"),
    )
    fields = (*_EDGE_KEYS, "length_m", "geometry_wkb", "crs", "bridge", "tunnel")
    rows = edges.select(*fields).repartition(config.terrain.partitions).rdd.mapPartitions(sample)
    return edges.sparkSession.createDataFrame(rows, schema=spark_schema(TERRAIN))


def _travel_partition(rows, plan, vehicle_profiles):
    for row in rows:
        edge = row.asDict(recursive=True)
        tags = edge["osm_tags"]
        valid_tags = {k: v for k, v in (tags or {}).items() if isinstance(v, str)}
        terrain = {**edge, "quality_flags": edge["quality_flags"] or ()}
        for vehicle_id, profile in vehicle_profiles.items():
            for direction in ("forward", "reverse"):
                costs = build_direction(edge, valid_tags, terrain, profile, direction)
                if tags is None:
                    costs["access_status"] = "unknown"
                    costs["base_travel_time_s"] = costs["adjusted_travel_time_s"] = None
                yield {
                    "road_edge_id": edge["road_edge_id"],
                    "road_version": edge["road_version"],
                    "direction": direction,
                    "vehicle_profile_id": vehicle_id,
                    "routing_profile_version": plan["routing_profile_version"],
                    "terrain_version": plan["terrain_version"],
                    **costs,
                }


def _build_travel(edges, osm, terrain, plan, config):
    from pyspark.sql import functions as F

    objects = edges.select("source_object_id").distinct()
    tags = (
        osm.where(F.col("osm_type") == "way")
        .select(
            F.col("object_id").alias("source_object_id"),
            F.expr("try_cast(osm_id AS BIGINT)").alias("osm_way_id"),
            F.from_json("tags_json", "map<string,string>").alias("osm_tags"),
        )
        .join(objects, "source_object_id", "left_semi")
    )
    road = edges.select(
        *_EDGE_KEYS,
        "length_m",
        "source_object_id",
        "osm_way_id",
        "oneway",
        "highway_class",
        "surface",
    )
    terrain_columns = (
        "dem_coverage_fraction",
        "forward_uphill_grade_p95_pct",
        "reverse_uphill_grade_p95_pct",
        "quality_flags",
    )
    joined = road.join(tags, ["source_object_id", "osm_way_id"], "left").join(
        terrain.select(*_EDGE_KEYS, *terrain_columns), _EDGE_KEYS, "left"
    )
    profile_rows = joined.rdd.mapPartitions(
        partial(_travel_partition, plan=plan, vehicle_profiles=config.vehicle_profiles)
    )
    return edges.sparkSession.createDataFrame(profile_rows, schema=spark_schema(TRAVEL))


def _publish(frame, table, manager, request, edge_snapshot, config, now):
    spark = frame.sparkSession
    keys = TABLE_KEYS[tuple(table.split("."))]
    frame = frame.cache()
    try:
        outcome = apply_quality_plan(
            frame,
            quality_plan(table),
            pipeline_run_id=request.pipeline_run_id,
            dataset_id=manager.qualify(table),
            key_fields=keys,
        )
        findings = list(outcome.findings)
        outputs = []
        rejected = sum(
            finding.failed_row_count for finding in findings if finding.severity == "reject"
        )
        if rejected:
            rejects = build_quarantine_frame(
                outcome.rejected,
                pipeline_run_id=request.pipeline_run_id,
                target_dataset_id=manager.qualify(table),
                quality_policy_id=config.quality_policy_id,
                input_table=EDGE,
                input_snapshot_id=edge_snapshot.snapshot_id,
                parser_version=(
                    config.terrain.algorithm_version
                    if table == TERRAIN
                    else config.travel_algorithm_version
                ),
                rejected_at=now,
            )
            outputs.append(
                SparkTablePublisher(spark, manager.qualify(QUARANTINE)).publish(
                    rejects, key_fields=("rejection_id",), mode="merge"
                )
            )
            findings.append(
                QualityFinding(
                    "road_profile_quarantine", "failed", "warning", {"rule_violations": rejected}
                )
            )
        if table == TERRAIN:
            findings.append(terrain_coverage_finding(outcome.accepted))
        business = outcome.accepted.select(*spark_schema(table).fieldNames())
        outputs.append(
            SparkTablePublisher(spark, manager.qualify(table)).publish(
                business, key_fields=keys, mode="append"
            )
        )
        quality = quality_rows(
            findings,
            pipeline_run_id=request.pipeline_run_id,
            dataset_id=manager.qualify(table),
            checked_at=now,
        )
        return outputs, [{**row, "checked_at": now.isoformat()} for row in quality]
    finally:
        frame.unpersist()


def execute_stage(spark, catalog, request, config, *, checkpoint_root=CHECKPOINT_ROOT):
    from pyspark.sql import functions as F

    if len(request.arguments) != 1:
        raise ValueError("routing profile requires one JSON stage argument")
    document = json.loads(request.arguments[0])
    plan, stage = document["plan"], document["stage"]
    if request != stage_request(
        plan,
        stage,
        terrain_snapshot_id=document["terrain_snapshot_id"],
        dataset=document["dataset"],
    ):
        raise ValueError("routing profile request identity mismatch")
    if plan["config_hash"] != digest(config.model_dump(mode="json")):
        raise ValueError("routing profile configuration changed since planning")

    manager = SparkSnapshotManager(catalog)
    pins = {pin.table: pin for pin in request.snapshots}
    edges = manager.read(spark, pins[EDGE]).where(F.col("road_version") == plan["road_version"])
    now = datetime.now(UTC)
    outputs, findings, dataset = [], [], None
    if stage == "terrain":
        terrain = _build_terrain(edges, pins[EDGE], plan, config)
        outputs, findings = _publish(terrain, TERRAIN, manager, request, pins[EDGE], config, now)
    else:
        terrain = manager.read(spark, pins[TERRAIN]).where(
            (F.col("road_version") == plan["road_version"])
            & (F.col("terrain_version") == plan["terrain_version"])
        )
        if stage == "travel":
            frame = _build_travel(edges, manager.read(spark, pins[OSM]), terrain, plan, config)
            dataset = write_dataset(
                frame,
                checkpoint_root,
                request.build_signature,
                "travel",
                "profile",
                namespace=CHECKPOINT_NAMESPACE,
            )
        else:
            frame = read_dataset(
                spark,
                checkpoint_root,
                request.build_signature,
                "travel",
                "profile",
                document["dataset"],
                namespace=CHECKPOINT_NAMESPACE,
            )
            edge_keys = edges.select(*_EDGE_KEYS, F.col("length_m").alias("_road_length_m"))
            terrain_keys = terrain.select(*_EDGE_KEYS, "terrain_version").withColumn(
                "_terrain_present", F.lit(True)
            )
            frame = (
                frame.join(edge_keys, _EDGE_KEYS, "left")
                .withColumn("_road_present", F.col("_road_length_m").isNotNull())
                .join(terrain_keys, [*_EDGE_KEYS, "terrain_version"], "left")
            )
            outputs, findings = _publish(frame, TRAVEL, manager, request, pins[EDGE], config, now)
    return {
        "request_checksum": digest(request.to_json()),
        "dataset": dataset,
        "outputs": [asdict(out) for out in outputs],
        "quality_rows": findings,
    }


def run(request):
    spark = None
    try:
        config = load_config(ROOT / CONFIG_PATH)
        runtime = load_spark_runtime_config(ROOT / "config/spark/local.yaml")
        spark = build_spark_session(
            request.application_id,
            config=runtime,
            pipeline=request.pipeline,
            pipeline_run_id=request.pipeline_run_id,
            build_signature=request.build_signature,
        )
        document = execute_stage(spark, runtime.catalog_name, request, config)
        put_json_manifest(
            request.output_manifest_uri,
            canonical(document),
            now=datetime.now(UTC),
            endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
            secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
        return SparkApplicationResult(
            request.application_id,
            "succeeded",
            request.output_manifest_uri,
            tuple(PublishedSnapshot(**out) for out in document["outputs"]),
        )
    except Exception as error:  # noqa: BLE001 - Spark process boundary.
        traceback.print_exc()
        return SparkApplicationResult(
            request.application_id,
            "failed",
            None,
            error_code="routing_profile_" + type(error).__name__.lower(),
        )
    finally:
        if spark is not None:
            spark.stop()
