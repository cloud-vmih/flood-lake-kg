"""Validate and publish the staged Curve Number basin rows to Iceberg."""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path

from flashflood_data.pipelines.silver_curve_number.config import (
    KEYS,
    OUTPUT,
    PIPELINE,
    POLICY,
    QUARANTINE,
    RASTER_INPUT,
    STAGING_BATCH,
    config_hash,
    digest,
    load_config,
)
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import (
    BuildSignature,
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import (
    SparkQualityRule,
    apply_quality_plan,
    build_quarantine_frame,
    compile_quality_plan,
    quality_rows,
)
from flashflood_data.shared.spark.session import build_spark_session

_ROOT = Path("/opt/flashflood")
_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10


def quality_plan(policy, minimum_coverage):
    rules = {
        "curve_number_identity": (
            "length(basin_id) > 0 AND length(basin_version) > 0 AND "
            "length(lookup_version) > 0 AND length(hsg_object_id) > 0 AND "
            "length(composition_json) > 0"
        ),
        "curve_number_values_valid": (
            "basin_area_km2 > 0 AND basin_area_km2 < 1e9 "
            "AND mapped_area_km2 BETWEEN 0 AND basin_area_km2 * 1.000001 "
            "AND coverage_fraction BETWEEN 0 AND 1 "
            "AND abs(coverage_fraction - mapped_area_km2 / basin_area_km2) <= 1e-6 "
            f"AND ((coverage_fraction >= {minimum_coverage!r} AND quality_status = 'passed' "
            "AND size(worldcover_object_ids) > 0 "
            "AND cn_i > 0 AND cn_i <= cn_ii AND cn_ii <= cn_iii AND cn_iii <= 100) "
            f"OR (coverage_fraction < {minimum_coverage!r} AND quality_status = 'warning' "
            "AND cn_i IS NULL AND cn_ii IS NULL AND cn_iii IS NULL))"
        ),
        "curve_number_coverage": f"coverage_fraction >= {minimum_coverage!r}",
    }
    if {rule.rule_id for rule in policy.rules if rule.enabled} != set(rules):
        raise ValueError("Curve Number quality policy must enable the contracted rules")
    return compile_quality_plan(tuple(
        SparkQualityRule(rule.rule_id, rule.rule_version, rule.severity, rules[rule.rule_id])
        for rule in policy.rules if rule.enabled
    ))


def _evaluate(spark, catalog_name, request, config, policy, staged_uri, row_count, version, scope):
    from pyspark.sql import functions as F

    frame = spark.read.parquet(staged_uri)
    if frame.count() != row_count or row_count < 1:
        raise ValueError("Curve Number staged row count mismatch")
    if frame.where(
        ~F.col("cn_build_version").eqNullSafe(F.lit(version))
        | ~F.col("pipeline_run_id").eqNullSafe(F.lit(request.pipeline_run_id))
        | ~F.col("build_scope").eqNullSafe(F.lit(scope))
        | ~F.col("method_version").eqNullSafe(F.lit(config.algorithm_version))
    ).limit(1).count():
        raise ValueError("Curve Number staged rows are outside the requested build scope")
    checked = apply_quality_plan(
        frame, quality_plan(policy, config.minimum_coverage),
        pipeline_run_id=request.pipeline_run_id, dataset_id=OUTPUT, key_fields=KEYS,
    )
    snapshot_id = next(item.snapshot_id for item in request.snapshots if item.table == RASTER_INPUT)
    now = datetime.now(_UTC)
    evidence = tuple({**item, "checked_at": now.isoformat()} for item in quality_rows(
        checked.findings, pipeline_run_id=request.pipeline_run_id, dataset_id=OUTPUT,
        checked_at=now, snapshot_table=RASTER_INPUT, snapshot_id=snapshot_id,
    ))
    if checked.blocked:
        return SparkApplicationResult(
            application_id=request.application_id, status="failed", output_manifest_uri=None,
            error_code="curve_number_fatal_quality", quality_rows=evidence,
        )
    outputs = []
    if checked.rejected.limit(1).count():
        quarantine = build_quarantine_frame(
            checked.rejected, pipeline_run_id=request.pipeline_run_id, target_dataset_id=OUTPUT,
            quality_policy_id=policy.policy_id, input_table=RASTER_INPUT,
            input_snapshot_id=snapshot_id, parser_version=config.algorithm_version,
            rejected_at=now,
        )
        # array_compact produces non-null elements. The Iceberg list allows null elements.
        quarantine = quarantine.withColumn("rule_ids", F.col("rule_ids").cast("array<string>"))
        outputs.append(SparkTablePublisher(spark, f"{catalog_name}.{QUARANTINE}").publish(
            quarantine, key_fields=("rejection_id",), mode="merge",
        ))
    if not checked.accepted.limit(1).count():
        return SparkApplicationResult(
            application_id=request.application_id, status="no_data",
            detail="no_valid_curve_number_rows", output_manifest_uri=None,
            published_snapshots=tuple(outputs), quality_rows=evidence,
        )
    target = f"{catalog_name}.{OUTPUT}"
    before = spark.sql(
        f"SELECT snapshot_id FROM {target}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()
    published = SparkTablePublisher(spark, target).publish(
        checked.accepted, key_fields=KEYS, mode="append",
    )
    outputs.append(published)
    publication_mode = (
        "adopted_existing_snapshot"
        if before and before["snapshot_id"] == published.snapshot_id
        else "committed"
    )
    return SparkApplicationResult(
        application_id=request.application_id, status="succeeded",
        output_manifest_uri=request.output_manifest_uri,
        published_snapshots=tuple(outputs), quality_rows=evidence, detail=publication_mode,
    )


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    if request.pipeline != PIPELINE or len(request.arguments) != 6:
        raise ValueError("invalid Curve Number Spark application request")
    staged_uri, row_count, config_digest, version, scope, aoi_checksum = request.arguments
    prefix = f"s3://staging/silver/{PIPELINE}/{request.pipeline_run_id}/"
    if (
        staged_uri != f"{prefix}{STAGING_BATCH}/basins.parquet"
        or request.output_manifest_uri != f"{prefix}{request.build_signature}/result.json"
        or request.pipeline_run_id != f"cn-{version}"
        or scope not in {"pilot", "study_area"}
    ):
        raise ValueError("Curve Number Spark artifact paths do not match the run")
    # Airflow has already verified the AOI and staged its results in MinIO.
    # The Spark service can independently verify the mounted configuration.
    if not re.fullmatch(r"[a-f0-9]{64}", aoi_checksum):
        raise ValueError("Curve Number request requires the pinned AOI checksum")
    if config_hash(_ROOT, aoi_checksum) != config_digest:
        raise ValueError("Curve Number configuration, lookup, or policy changed after planning")
    config = load_config(_ROOT)
    policy = load_quality_policy(_ROOT / POLICY)
    expected = BuildSignature.create(
        snapshots=request.snapshots, config_hash=digest([config_digest, version]),
        policy_id=policy.policy_id, algorithm_version=config.algorithm_version,
        contract_version=config.contract_version,
    ).value
    if request.build_signature != expected:
        raise ValueError("Curve Number Spark configuration differs from the pinned build")
    runtime = load_spark_runtime_config(_ROOT / "config/spark/local.yaml")
    spark = build_spark_session(
        request.application_id, config=runtime, pipeline=PIPELINE,
        pipeline_run_id=request.pipeline_run_id, build_signature=request.build_signature,
    )
    try:
        result = _evaluate(
            spark, runtime.catalog_name, request, config, policy,
            "s3a://" + staged_uri.removeprefix("s3://"),
            int(row_count), version, scope,
        )
        if result.output_manifest_uri:
            put_json_manifest(
                result.output_manifest_uri, result.to_json(), now=datetime.now(_UTC),
                endpoint=os.environ["MINIO_ENDPOINT"], access_key=os.environ["AWS_ACCESS_KEY_ID"],
                secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
                region=os.environ.get("AWS_REGION", "us-east-1"),
            )
        return result
    finally:
        spark.stop()
