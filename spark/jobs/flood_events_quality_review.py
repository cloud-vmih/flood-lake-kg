"""Review-only Spark DQ probe on the project's separate Flood review catalog."""

import json
import os
import re
import traceback
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path

from flashflood_data.pipelines.flood_events.quality import domain_quality_plan
from flashflood_data.pipelines.flood_events.spark_job import _evaluate, _publish
from flashflood_data.pipelines.flood_events.staging import SparkFileStore
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.quality import build_quarantine_frame, quality_rows
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_UTC = timezone.utc  # noqa: UP017 - Spark image Python 3.10


def run(request):
    args = dict(value.split("=", 1) for value in request.arguments)
    catalog, bucket = args["catalog_name"], args["staging_bucket"]
    if (
        request.pipeline != "flood_quality_review"
        or not re.fullmatch(r"flood_event_review_[a-z0-9_]+", catalog)
        or not re.fullmatch(r"flood-review-[a-z0-9-]+", bucket)
        or not re.fullmatch(r"quality-[0-9a-f]{64}", request.pipeline_run_id)
        or len(request.snapshots) != 1
        or request.snapshots[0].table != "silver.flood_event_mention"
        or not request.output_manifest_uri.startswith("s3://" + bucket + "/")
    ):
        raise ValueError("quality review must target only the dedicated review catalog/bucket")
    root = Path("/opt/flashflood")
    config = replace(
        load_spark_runtime_config(root / "config/spark/local.yaml"),
        catalog_name=catalog,
        warehouse=catalog,
    )
    environment = {**os.environ, "POLARIS_CATALOG": catalog}
    spark = build_spark_session(
        request.application_id,
        config=config,
        environ=environment,
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    spark.sparkContext.setLogLevel("WARN")
    store = SparkFileStore(spark)
    try:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        manager = SparkSnapshotManager(catalog)
        original = manager.read(spark, request.snapshots[0]).orderBy("mention_id").limit(2)
        if original.count() != 2:
            raise ValueError("quality review requires two existing fixture mentions")
        sample = original.withColumn(
            "_evidence_valid", F.row_number().over(Window.orderBy("mention_id")) > 1
        )
        sample = sample.withColumn(
            "evidence_start",
            F.when(~F.col("_evidence_valid"), F.lit(-1)).otherwise(F.col("evidence_start")),
        )
        policy = load_quality_policy(root / "config/quality/silver_flood_events.yaml")
        outcome = _evaluate(
            sample,
            domain_quality_plan(policy, "flood_event_mention"),
            run_id=request.pipeline_run_id,
            dataset="silver.flood_event_mention",
            keys=("mention_id",),
        )
        assert (
            not outcome.blocked and outcome.accepted.count() == 1 and outcome.rejected.count() == 1
        )
        rejected = build_quarantine_frame(
            outcome.rejected,
            pipeline_run_id=request.pipeline_run_id,
            target_dataset_id="silver.flood_event_mention",
            quality_policy_id=policy.policy_id,
            input_table=request.snapshots[0].table,
            input_snapshot_id=request.snapshots[0].snapshot_id,
            parser_version="quality-review-v1",
            rejected_at=datetime.now(_UTC),
        )
        output = _publish(spark, manager, "quarantine.rejected_rows", rejected, ("rejection_id",))
        checks = quality_rows(
            outcome.findings,
            pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.flood_event_mention",
            checked_at=datetime.now(_UTC),
        )
        manifest = {
            "application_id": request.application_id,
            "pipeline_run_id": request.pipeline_run_id,
            "build_signature": request.build_signature,
            "outputs": [asdict(output)],
            "accepted_rows": 1,
            "rejected_rows": 1,
            "quality_rows": [{**r, "checked_at": r["checked_at"].isoformat()} for r in checks],
        }
        store.put(request.output_manifest_uri, json.dumps(manifest).encode())
        return SparkApplicationResult(
            request.application_id, "succeeded", request.output_manifest_uri, (output,)
        )
    except Exception:  # noqa: BLE001 - persist bounded review diagnostics
        message = traceback.format_exc()
        for key, value in environment.items():
            if value and any(
                part in key.upper() for part in ("SECRET", "PASSWORD", "TOKEN", "ACCESS_KEY")
            ):
                message = message.replace(value, "[REDACTED]")
        store.put(request.output_manifest_uri, json.dumps({"error": message[-6000:]}).encode())
        return SparkApplicationResult(
            request.application_id,
            "failed",
            request.output_manifest_uri,
            error_code="quality_review_failed",
        )
    finally:
        store.io.close()
        spark.stop()
