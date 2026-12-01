"""Production Silver publisher: Parquet staging -> Spark DQ -> Iceberg MERGE."""

from __future__ import annotations

import json
import os
import traceback
from dataclasses import asdict
from datetime import datetime, timezone
from hashlib import sha256
from pathlib import Path

from flashflood_data.pipelines.silver_static_features.quality import (
    FEATURE_KEYS,
    LINEAGE_KEYS,
    POLICY_ID,
    terrain_quality_plan,
)
from flashflood_data.shared.spark.models import (
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import (
    apply_quality_plan,
    quality_rows,
    quarantine_projection,
)
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_UTC = timezone.utc  # noqa: UP017 - Spark driver uses Python 3.10
_STAGING = Path("/opt/airflow/staging")


def read_plan(request: SparkApplicationRequest) -> dict:
    args = dict(argument.split("=", 1) for argument in request.arguments)
    if set(args) != {"plan_relative", "plan_checksum"}:
        raise ValueError("static Spark arguments are invalid")
    relative = Path(args["plan_relative"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("unsafe static plan path")
    payload = (_STAGING / relative).read_bytes()
    if sha256(payload).hexdigest() != args["plan_checksum"]:
        raise ValueError("static plan checksum mismatch")
    plan = json.loads(payload)
    if plan["build_signature"] != request.build_signature or plan["pipeline_run_id"] != request.pipeline_run_id:
        raise ValueError("static Spark plan identity mismatch")
    if request.pipeline != "silver_basin_static_features":
        raise ValueError("wrong static pipeline identity")
    if plan["snapshots"] != [asdict(snapshot) for snapshot in request.snapshots]:
        raise ValueError("static snapshot contract mismatch")
    return plan


def _put_manifest(spark, uri: str, payload: str) -> None:
    """Use Iceberg S3FileIO already installed in the Spark JVM, without new SDKs."""
    io = spark._jvm.org.apache.iceberg.aws.s3.S3FileIO()
    io.initialize({
        "s3.endpoint": os.environ["MINIO_ENDPOINT"],
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
        "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
        "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
    })
    try:
        stream = io.newOutputFile(uri).createOrOverwrite()
        try:
            stream.write(bytearray(payload.encode("utf-8")))
        finally:
            stream.close()
    finally:
        io.close()


def _run(request: SparkApplicationRequest) -> SparkApplicationResult:
    plan = read_plan(request)
    config = load_spark_runtime_config(Path("/opt/flashflood/config/spark/local.yaml"))
    spark = build_spark_session(
        request.application_id, config=config, pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id, build_signature=request.build_signature,
    )
    from pyspark.sql import functions as F

    findings, outputs = [], []
    counts = {}
    try:
        root = (_STAGING / Path(plan["relative_root"])).resolve()
        if not root.is_relative_to(_STAGING):
            raise ValueError("static stage path escapes staging root")
        files = []
        for batch in plan["batches"]:
            directory = root / batch["batch_id"]
            if not (directory / "_SUCCESS").is_file():
                raise ValueError("static batch has not completed staging")
            for name in ("features.parquet", "lineage.parquet"):
                data = directory / name
                if sha256(data.read_bytes()).hexdigest() != batch["checksums"][name]:
                    raise ValueError("local static staging checksum mismatch")
            files.append(directory)
        frame = spark.read.parquet(*[str(path / "features.parquet") for path in files])
        lineage = spark.read.parquet(*[str(path / "lineage.parquet") for path in files])
        snapshot = next(item for item in request.snapshots if item.table == "silver.dim_basin")
        basins = SparkSnapshotManager(config.catalog_name).read(spark, snapshot).select(
            "basin_id", "basin_version",
        ).withColumn("_basin_exists", F.lit(True))
        frame = frame.join(basins, ["basin_id", "basin_version"], "left")
        if "hydrology" in plan["feature_groups"]:
            manager = SparkSnapshotManager(config.catalog_name)
            river_snapshot = next(item for item in request.snapshots if item.table == "bronze.river_reach_raw")
            selected_rivers = lineage.where(F.col("role") == "river").select(
                "basin_id", "basin_version", "object_id",
            ).distinct()
            river = manager.read(spark, river_snapshot).where(
                F.col("quality_status").isin("passed", "warning"),
            ).join(selected_rivers, "object_id", "inner")
            basin_geometry = manager.read(spark, snapshot).join(
                frame.select("basin_id", "basin_version"), ["basin_id", "basin_version"], "inner",
            )
            # CRS is validated by the config model; interpolate only this validated identifier.
            metric = plan["processing_crs"]
            if not metric.startswith("EPSG:") or not metric[5:].isdecimal():
                raise ValueError("river processing CRS must be an EPSG identifier")
            basin_geometry = basin_geometry.withColumn("_basin_geom", F.expr(
                f"ST_Transform(ST_GeomFromWKB(geometry_wkb), 'EPSG:4326', '{metric}')",
            )).select("basin_id", "basin_version", "basin_area_km2", "_basin_geom")
            river = river.withColumn("_river_geom", F.expr(
                f"ST_Transform(ST_GeomFromWKB(geometry_wkb), crs, '{metric}')",
            )).select("basin_id", "basin_version", "object_id", "_river_geom")
            clipped = basin_geometry.join(river, ["basin_id", "basin_version"], "inner").where(
                F.expr("ST_Intersects(_basin_geom, _river_geom)"),
            )
            lengths = clipped.groupBy("basin_id", "basin_version", "basin_area_km2").agg(
                F.sum(F.expr("ST_Length(ST_Intersection(_basin_geom, _river_geom)) / 1000.0")).alias("_stream_km"),
            ).withColumn("_density", F.col("_stream_km") / F.col("basin_area_km2"))
            frame = frame.drop("stream_length_km", "drainage_density_km_km2").join(
                lengths.select("basin_id", "basin_version", "_stream_km", "_density"),
                ["basin_id", "basin_version"], "left",
            ).withColumn("stream_length_km", F.coalesce(F.col("_stream_km"), F.lit(0.0))).withColumn(
                "drainage_density_km_km2", F.coalesce(F.col("_density"), F.lit(0.0)),
            )
        outcome = apply_quality_plan(
            frame, terrain_quality_plan(plan["feature_groups"], plan.get("min_valid_coverage_fraction", 0.99)), pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.basin_static_feature", key_fields=FEATURE_KEYS,
        )
        now = datetime.now(_UTC)
        findings = quality_rows(
            outcome.findings, pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.basin_static_feature", checked_at=now,
        )
        counts = {"input": frame.count(), "accepted": outcome.accepted.count(), "rejected": outcome.rejected.count()}
        outputs = []
        if outcome.blocked:
            raise ValueError("fatal static quality finding")
        if counts["rejected"]:
            # Spark 4 expects separate string expressions; a single tuple is
            # converted to a nested JVM ArrayList and fails before quarantine.
            rejected = outcome.rejected.selectExpr(*quarantine_projection(
                outcome.rejected.columns, pipeline_run_id=request.pipeline_run_id,
                target_dataset_id="silver.basin_static_feature", quality_policy_id=POLICY_ID,
                input_table=snapshot.table, input_snapshot_id=snapshot.snapshot_id,
                parser_version=plan["algorithm_version"], rejected_at=now,
            ))
            quarantine_table = f"{config.catalog_name}.quarantine.rejected_rows"
            # array_compact makes elements non-nullable; the Iceberg contract
            # allows nullable string elements. Cast to that exact nested type.
            rejected = rejected.withColumn("rule_ids", F.col("rule_ids").cast(
                spark.table(quarantine_table).schema["rule_ids"].dataType,
            ))
            outputs.append(SparkTablePublisher(
                spark, quarantine_table,
            ).publish(rejected, key_fields=("rejection_id",), mode="merge"))
        accepted = outcome.accepted
        if not counts["accepted"]:
            raise ValueError("all static rows were rejected")
        feature_table = f"{config.catalog_name}.silver.basin_static_feature"
        feature = accepted.withColumn("quality_status", F.lit("warning")).select(
            *spark.table(feature_table).columns,
        )
        lineage = lineage.join(feature.select(*FEATURE_KEYS), list(FEATURE_KEYS), "inner")
        lineage_table = f"{config.catalog_name}.silver.basin_feature_lineage"
        lineage = lineage.withColumn("qa_status", F.lit("passed")).select(
            *spark.table(lineage_table).columns,
        )
        # Preserve the first committed snapshot if the second table write fails.
        outputs.append(SparkTablePublisher(spark, feature_table).publish(
            feature, key_fields=FEATURE_KEYS, mode="merge",
        ))
        outputs.append(SparkTablePublisher(spark, lineage_table).publish(
            lineage, key_fields=LINEAGE_KEYS, mode="merge",
        ))
        manifest = {
            "application_id": request.application_id, "pipeline_run_id": request.pipeline_run_id,
            "build_signature": request.build_signature,
            "outputs": [asdict(output) for output in outputs],
            "status": "succeeded", "counts": counts,
            "quality_rows": [
                {**row, "checked_at": row["checked_at"].isoformat()} for row in findings
            ],
        }
        _put_manifest(spark, request.output_manifest_uri, json.dumps(manifest, sort_keys=True))
        return SparkApplicationResult(
            application_id=request.application_id, status="succeeded",
            output_manifest_uri=request.output_manifest_uri, published_snapshots=tuple(outputs),
        )
    except Exception as error:
        # Preserve findings and any committed auxiliary/output snapshots even on failure.
        _put_manifest(spark, request.output_manifest_uri, json.dumps({
            "application_id": request.application_id,
            "pipeline_run_id": request.pipeline_run_id,
            "build_signature": request.build_signature,
            "status": "failed", "counts": counts, "error_code": f"static_{type(error).__name__.lower()}",
            "outputs": [asdict(output) for output in outputs],
            "quality_rows": [
                {**row, "checked_at": row["checked_at"].isoformat()} for row in findings
            ],
        }, sort_keys=True))
        raise
    finally:
        spark.stop()


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    try:
        return _run(request)
    except Exception as error:  # noqa: BLE001 - Spark process boundary
        traceback.print_exc()
        return SparkApplicationResult(
            application_id=request.application_id, status="failed", output_manifest_uri=None,
            error_code=f"static_{type(error).__name__.lower()}",
        )
