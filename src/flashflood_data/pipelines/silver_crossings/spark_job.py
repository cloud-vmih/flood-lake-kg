"""Detect, validate, or publish crossings in a standalone Spark application."""

from __future__ import annotations

import os
import traceback
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.models import OUTPUT, OUTPUT_COLUMNS
from flashflood_data.pipelines.silver_crossings.pipeline import (
    CONFIG_PATH,
    canonical,
    configuration_hash,
)
from flashflood_data.pipelines.silver_crossings.quality import evaluate_crossings
from flashflood_data.pipelines.silver_crossings.reader import read_crossing_inputs
from flashflood_data.pipelines.silver_crossings.staging import (
    CHECKPOINT_ROOT,
    QUARANTINE,
    parse_stage_request,
    read_dataset,
    validate_receipt,
    write_dataset,
)
from flashflood_data.pipelines.silver_crossings.transform import detect_crossings
from flashflood_data.pipelines.study_area.routing import load_routing_aoi
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import build_quarantine_frame, quality_rows
from flashflood_data.shared.spark.session import build_spark_session

ROOT = Path("/opt/flashflood")
UTC = timezone.utc  # noqa: UP017 - Spark runs Python 3.10.


def execute_stage(
    spark, catalog, request, config, policy, *,
    checkpoint_root=CHECKPOINT_ROOT, aoi_dir=ROOT / "dataset/harmonized/aoi",
):
    plan, stage, dependencies = parse_stage_request(request)
    started = monotonic()
    checked_at = datetime.now(UTC)
    datasets = {}
    outputs = []
    evidence = []
    metrics = {}
    timings = {}
    phase_start = started

    def record_phase(name):
        nonlocal phase_start
        now = monotonic()
        timings[name] = round(now - phase_start, 3)
        phase_start = now

    def read(name):
        previous = dependencies[0]
        return read_dataset(
            spark,
            checkpoint_root,
            plan.build_signature,
            previous["stage"],
            name,
            previous["datasets"][name],
        )

    def write(name, frame):
        datasets[name] = write_dataset(frame, checkpoint_root, plan.build_signature, stage, name)

    routing_aoi_wkb = None
    if stage in {"detect", "validate"} and plan.bundle.routing_aoi_version is not None:
        routing_aoi_wkb = load_routing_aoi(aoi_dir, version=plan.bundle.routing_aoi_version).geometry.wkb

    if stage == "detect":
        inputs = read_crossing_inputs(spark, plan, catalog)
        record_phase("read_pinned_inputs")
        detected = detect_crossings(
            *inputs[:3],
            config,
            osm_waterways=inputs[3] if len(inputs) == 4 else None,
            river_version=plan.bundle.river_version,
            routing_aoi_wkb=routing_aoi_wkb,
        )
        record_phase("spatial_join_and_counts")
        write("candidates", detected.candidates)
        write("rejected", detected.rejected)
        record_phase("write_detection_staging")
        metrics = detected.metrics
        outcome = "detected"
    elif stage == "validate":
        inputs = read_crossing_inputs(spark, plan, catalog)
        candidates, rejected = read("candidates"), read("rejected")
        record_phase("read_pinned_inputs_and_staging")
        dq = evaluate_crossings(
            candidates,
            rejected,
            inputs,
            config,
            policy,
            pipeline_run_id=plan.pipeline_run_id,
            input_versions=(
                plan.bundle.road_version,
                plan.bundle.river_version,
                plan.bundle.basin_version,
            ),
            routing_aoi_wkb=routing_aoi_wkb,
        )
        record_phase("run_dq")
        write("accepted", dq.accepted.select(*OUTPUT_COLUMNS))
        write("rejected", dq.rejected)
        record_phase("write_validation_staging")
        is_empty = datasets["accepted"]["row_count"] == 0
        has_rejections = datasets["rejected"]["row_count"] > 0
        if dq.blocked or (is_empty and has_rejections):
            outcome = "blocked"
        else:
            outcome = "no_crossings" if is_empty else "validated"
        evidence = [
            {**row, "checked_at": checked_at.isoformat()}
            for row in quality_rows(
                dq.findings,
                pipeline_run_id=plan.pipeline_run_id,
                dataset_id=OUTPUT,
                checked_at=checked_at,
            )
        ]
    else:
        from pyspark.sql import functions as F

        validated = dependencies[0]
        evidence = validated["quality_rows"]
        outcome = validated["outcome"]
        accepted, rejects = read("accepted"), read("rejected")
        for name, frame in (("accepted", accepted), ("rejected", rejects)):
            if frame.isEmpty() != (validated["datasets"][name]["row_count"] == 0):
                raise ValueError(f"Crossing validation receipt has incorrect {name} count")
        record_phase("verify_publish_staging")
        if validated["datasets"]["rejected"]["row_count"]:
            # Keep rejected payloads small. The source pair can be resolved
            # against the pinned inputs recorded by audit.
            road, river, basin, *osm_pins = plan.bundle.snapshots
            rejects = rejects.drop("geometry_wkb").withColumn(
                "pinned_inputs_json",
                F.lit(canonical([asdict(pin) for pin in plan.bundle.snapshots])),
            )
            rejects = rejects.withColumn(
                "_dq_rejection_id",
                F.sha2(F.concat_ws("\u001f", F.lit(plan.pipeline_run_id), "_dq_rejection_id"), 256),
            )
            quarantine = build_quarantine_frame(
                rejects,
                pipeline_run_id=plan.pipeline_run_id,
                target_dataset_id=OUTPUT,
                quality_policy_id=plan.policy_id,
                input_table=road.table,
                input_snapshot_id=road.snapshot_id,
                parser_version=plan.geometry_processing_version,
                rejected_at=datetime.fromisoformat(validated["completed_at"]),
            )
            kind = F.get_json_object("record_json", "$.record_kind")
            osm_object = F.get_json_object("record_json", "$.waterway_object_id")
            is_osm_rejection = kind.isin("osm", "osm_pair") | osm_object.isNotNull()
            for field, attribute in (
                ("input_table", "table"),
                ("input_snapshot_id", "snapshot_id"),
            ):
                value = F.when(kind == "river", F.lit(getattr(river, attribute))).when(
                    kind == "basin", F.lit(getattr(basin, attribute))
                )
                if osm_pins:
                    value = value.when(is_osm_rejection, F.lit(getattr(osm_pins[0], attribute)))
                quarantine = quarantine.withColumn(field, value.otherwise(F.col(field)))
            quarantine = quarantine.withColumn(
                "object_id", F.coalesce(osm_object, F.col("object_id"))
            )
            outputs.append(
                SparkTablePublisher(spark, f"{catalog}.{QUARANTINE}").publish(
                    quarantine, key_fields=("rejection_id",), mode="merge"
                )
            )
        if outcome == "validated":
            outputs.append(
                SparkTablePublisher(spark, f"{catalog}.{OUTPUT}").publish(
                    accepted.select(*OUTPUT_COLUMNS),
                    key_fields=("crossing_id",),
                    mode="append",
                )
            )
            outcome = "published"
        record_phase("publish_iceberg")
        metrics = {
            "crossing_rows": validated["datasets"]["accepted"]["row_count"],
            "rejected_rows": validated["datasets"]["rejected"]["row_count"],
        }
    return {
        "application_id": request.application_id,
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "input_snapshots": [asdict(pin) for pin in plan.bundle.snapshots],
        "stage": stage,
        "status": "failed" if stage == "publish" and outcome == "blocked" else "succeeded",
        "outcome": outcome,
        "datasets": datasets,
        "outputs": [asdict(output) for output in outputs],
        "quality_rows": evidence,
        "metrics": metrics,
        "phase_seconds": timings,
        "elapsed_seconds": round(monotonic() - started, 3),
        "completed_at": checked_at.isoformat(),
    }


def run(request):
    spark = None
    try:
        plan, stage, _ = parse_stage_request(request)
        config = load_crossings_config(ROOT / CONFIG_PATH)
        policy_path = ROOT / config.quality_policy_path
        if configuration_hash(config, policy_path.read_bytes()) != plan.config_hash:
            raise ValueError("Crossing config changed since planning")
        policy = load_quality_policy(policy_path)
        runtime = load_spark_runtime_config(ROOT / "config/spark/local.yaml")
        spark = build_spark_session(
            request.application_id,
            config=runtime,
            pipeline=request.pipeline,
            pipeline_run_id=request.pipeline_run_id,
            build_signature=request.build_signature,
        )
        document = execute_stage(spark, runtime.catalog_name, request, config, policy)
        outputs = validate_receipt(document, plan, stage)
        put_json_manifest(
            request.output_manifest_uri,
            canonical(document),
            now=datetime.now(UTC),
            endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
            secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
        status = document["status"]
        return SparkApplicationResult(
            request.application_id,
            status,
            request.output_manifest_uri,
            outputs,
            "crossing_quality_blocked" if status == "failed" else None,
        )
    except Exception as error:  # noqa: BLE001 - Spark process boundary.
        traceback.print_exc()
        return SparkApplicationResult(
            request.application_id,
            "failed",
            None,
            error_code="crossing_" + type(error).__name__.lower(),
        )
    finally:
        if spark is not None:
            spark.stop()
