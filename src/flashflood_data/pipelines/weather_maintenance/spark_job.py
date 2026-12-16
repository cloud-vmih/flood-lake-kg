"""Execute the selected Iceberg procedure with file and snapshot guards."""

import json
import os
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from time import monotonic

from flashflood_data.pipelines.weather_maintenance.planning import (
    BRONZE_MINIMUM,
    BRONZE_SMALL_BYTES,
    BRONZE_TABLE,
    MANIFEST_TABLES,
    MAX_REWRITE_FILES,
    META_MINIMUM,
    META_SMALL_BYTES,
    PIPELINE,
    BronzeScope,
    checked_cutoff,
    load_policy,
)
from flashflood_data.shared.spark.models import (
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.object_io import put_text_object
from flashflood_data.shared.spark.session import build_spark_session


def rewrite_manifests(spark, catalog: str, table: str):
    return spark.sql(
        f"CALL {catalog}.system.rewrite_manifests(table => '{table}', use_caching => false)"
    ).first().asDict()


def rewrite_keyed_meta(spark, catalog: str, table: str, order: str, time_field: str, cutoff: str):
    cutoff = checked_cutoff(cutoff)
    return _rewrite_data_files(spark, catalog, table, f"{time_field} < TIMESTAMP '{cutoff}'",
                               f"{order} ASC", 1048576, 33554432)


def _rewrite_data_files(spark, catalog, table, predicate, sort_order, target_size, group_size):
    return spark.sql(
        f"CALL {catalog}.system.rewrite_data_files(table => '{table}', "
        f"strategy => 'sort', sort_order => '{sort_order}', "
        f'''where => "{predicate}", '''
        f"options => map('target-file-size-bytes', '{target_size}', 'min-input-files', '5', "
        f"'max-files-to-rewrite', '{MAX_REWRITE_FILES}', "
        f"'max-file-group-size-bytes', '{group_size}', 'max-concurrent-file-group-rewrites', '1', "
        "'partial-progress.enabled', 'false', 'use-starting-sequence-number', 'true'))"
    ).first().asDict()


def current_snapshot(spark, qualified: str):
    spark.catalog.refreshTable(qualified)
    return spark.sql(f"""
        SELECT h.snapshot_id, s.parent_id, s.operation
        FROM {qualified}.history h JOIN {qualified}.snapshots s USING (snapshot_id)
        ORDER BY h.made_current_at DESC LIMIT 1
    """).first()


def inventory(spark, qualified: str) -> dict:
    small_bytes = BRONZE_SMALL_BYTES if qualified.endswith(f".{BRONZE_TABLE}") else META_SMALL_BYTES
    files = spark.sql(f"""
        SELECT count_if(content = 0) AS data_files,
               count_if(content = 0 AND file_size_in_bytes < {small_bytes}) AS small_files,
               count_if(content <> 0) AS delete_files,
               coalesce(sum(IF(content = 0, file_size_in_bytes, 0)), 0) AS bytes,
               coalesce(sum(IF(content = 0, record_count, 0)), 0) AS records
        FROM {qualified}.files
    """).first().asDict()
    return {**files, "manifests": spark.table(f"{qualified}.manifests").count()}


def cold_meta_files(spark, qualified: str, time_field: str, cutoff: str) -> bool:
    # Iceberg's predicate selects entire files, including files that straddle the cutoff.
    # Reject unknown or mixed-time bounds before passing the predicate to the procedure.
    cutoff = checked_cutoff(cutoff)
    attr = f"readable_metrics.`{time_field}`"
    row = spark.sql(f"""
        SELECT count_if(file_size_in_bytes < {META_SMALL_BYTES}
                        AND {attr}.upper_bound < TIMESTAMP '{cutoff}') AS small_cold,
               count_if({attr}.lower_bound IS NULL OR {attr}.upper_bound IS NULL
                        OR ({attr}.lower_bound < TIMESTAMP '{cutoff}'
                            AND {attr}.upper_bound >= TIMESTAMP '{cutoff}')) AS unsafe
        FROM {qualified}.files WHERE content = 0
    """).first()
    return row.unsafe == 0 and row.small_cold >= META_MINIMUM


def cold_bronze_filter(spark, qualified: str, scope: BronzeScope, cutoff: str) -> str | None:
    start, end = scope.bounds()
    if end >= datetime.fromisoformat(checked_cutoff(cutoff) + "+00:00").date():
        return None
    source = scope.source_id
    start_time, end_time = str(start), str(end)
    row = spark.sql(f"""
        WITH bounds AS (
            SELECT readable_metrics.source_id.lower_bound AS source_min,
                   readable_metrics.source_id.upper_bound AS source_max,
                   readable_metrics.window_end.lower_bound AS time_min,
                   readable_metrics.window_end.upper_bound AS time_max,
                   file_size_in_bytes
            FROM {qualified}.files WHERE content = 0
        )
        SELECT count_if(file_size_in_bytes < {BRONZE_SMALL_BYTES}
                        AND source_min = '{source}' AND source_max = '{source}'
                        AND time_min >= TIMESTAMP '{start_time}' AND time_max < TIMESTAMP '{end_time}') AS small_cold,
               count_if(source_min IS NULL OR source_max IS NULL OR time_min IS NULL OR time_max IS NULL
                        OR source_min <> '{source}' OR source_max <> '{source}'
                        OR time_min < TIMESTAMP '{start_time}' OR time_max >= TIMESTAMP '{end_time}') AS unsafe
        FROM bounds
        WHERE (source_min <= '{source}' OR source_min IS NULL)
          AND (source_max >= '{source}' OR source_max IS NULL)
          AND (time_max >= TIMESTAMP '{start_time}' OR time_max IS NULL)
          AND (time_min < TIMESTAMP '{end_time}' OR time_min IS NULL)
    """).first()
    if row.unsafe or row.small_cold < BRONZE_MINIMUM:
        return None
    return (f"source_id = '{source}' AND window_end >= TIMESTAMP '{start_time}' "
            f"AND window_end < TIMESTAMP '{end_time}'")


def apply_operation(spark, catalog: str, table: str, expected: int, operation: str,
                    cutoff: str, policy, scope: BronzeScope | None = None) -> dict:
    qualified = f"{catalog}.{table}"
    snapshot = current_snapshot(spark, qualified)
    report = {"table": table, "operation": operation, "snapshot_before": expected}
    if snapshot is None or snapshot.snapshot_id != expected:
        return {**report, "status": "deferred", "reason": "snapshot_changed"}
    before = inventory(spark, qualified)
    if operation == "manifests" and before["manifests"] < policy.manifest_minimum:
        return {**report, "status": "skipped", "reason": "below_threshold", "before": before}
    predicate = None
    if operation == "parquet" and scope is not None:
        predicate = cold_bronze_filter(spark, qualified, scope, cutoff) if not before["delete_files"] else None
        if predicate is None:
            return {**report, "status": "deferred", "reason": "bronze_scope_unverified", "before": before}
    elif operation == "parquet":
        rule = policy.meta[table]
        if before["delete_files"] or not cold_meta_files(spark, qualified, rule.timestamp, cutoff):
            return {**report, "status": "deferred", "reason": "cold_files_unverified", "before": before}
    if current_snapshot(spark, qualified).snapshot_id != expected:
        return {**report, "status": "deferred", "reason": "snapshot_changed", "before": before}
    if operation == "manifests":
        result = rewrite_manifests(spark, catalog, table)
    elif predicate is not None:
        result = _rewrite_data_files(spark, catalog, table, predicate, "window_end ASC", 67108864, 134217728)
    else:
        result = rewrite_keyed_meta(spark, catalog, table, rule.key, rule.timestamp, cutoff)
    after_snapshot = current_snapshot(spark, qualified)
    after = inventory(spark, qualified)
    if after_snapshot.snapshot_id == expected:
        status, reason = "skipped", "no_rewrite"
    elif (after_snapshot.parent_id != expected or after_snapshot.operation != "replace"
          or current_snapshot(spark, qualified).snapshot_id != after_snapshot.snapshot_id):
        status, reason = "deferred", "concurrent_snapshot"
    elif (before["records"] != after["records"] or before["delete_files"] != after["delete_files"]
          or (operation == "manifests" and before["data_files"] != after["data_files"])):
        status, reason = "failed", "rewrite_invariants_failed"
    else:
        status, reason = "applied", "applied"
    return {
        **report, "snapshot_after": after_snapshot.snapshot_id, "before": before, "after": after,
        "procedure": result, "status": status, "reason": reason,
    }


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    if request.pipeline != PIPELINE or len(request.snapshots) != 1 or len(request.arguments) not in {2, 3}:
        raise ValueError("invalid weather maintenance request")
    pin, = request.snapshots
    operation, cutoff, *scope_argument = request.arguments
    scope = BronzeScope.model_validate_json(scope_argument[0]) if scope_argument else None
    root = Path("/opt/flashflood")
    policy = load_policy(root)
    if not ((operation == "manifests" and pin.table in MANIFEST_TABLES and scope is None)
            or (operation == "parquet" and pin.table in policy.meta and scope is None)
            or (operation == "parquet" and pin.table == BRONZE_TABLE and scope is not None)):
        raise ValueError("maintenance operation outside policy")
    prefix = f"s3://staging/maintenance/weather_iceberg/{request.pipeline_run_id}/"
    if request.output_manifest_uri != f"{prefix}{pin.table}.json":
        raise ValueError("unexpected weather maintenance receipt URI")
    config = replace(load_spark_runtime_config(root / "config/spark/local.yaml"),
                     driver_memory="640m", shuffle_partitions=4)
    spark = build_spark_session(PIPELINE, config=config, pipeline=PIPELINE,
                                pipeline_run_id=request.pipeline_run_id,
                                build_signature=request.build_signature)
    started = monotonic()
    try:
        spark.sparkContext.setLogLevel("WARN")
        catalog = os.environ["POLARIS_CATALOG"]
        report = apply_operation(spark, catalog, pin.table, pin.snapshot_id, operation, cutoff, policy, scope)
        report["seconds"] = round(monotonic() - started, 3)
        report["finished_at"] = datetime.now(timezone.utc).isoformat()  # noqa: UP017 - Spark Python 3.10
        put_text_object(spark, request.output_manifest_uri, json.dumps(report, sort_keys=True))
        # This receipt records physical maintenance and never publishes a dataset event.
        return SparkApplicationResult(request.application_id, "succeeded", request.output_manifest_uri)
    finally:
        spark.stop()
