"""Spark application that quality-checks and publishes the facilities output bundle."""

from __future__ import annotations

import hashlib
import json
import os
import time
import traceback
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from flashflood_data.pipelines.silver_facilities.config import load_facilities_config
from flashflood_data.pipelines.silver_facilities.quality import (
    compile_facilities_quality_plans,
    evaluate_facilities,
    evaluate_facility_basin,
    facility_basin_publish_frame,
    facility_publish_frame,
    prepare_facility_basin_quality_frame,
)
from flashflood_data.pipelines.silver_facilities.pipeline import scoped_facilities_config_hash
from flashflood_data.pipelines.silver_facilities.reader import read_facility_inputs
from flashflood_data.pipelines.silver_facilities.transform import (
    build_facilities,
    link_facilities,
    mark_duplicate_candidates,
)
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import (
    BuildSignature,
    PublishedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher
from flashflood_data.shared.spark.quality import build_quarantine_frame, quality_rows
from flashflood_data.shared.spark.session import build_spark_session

_UTC = timezone.utc  # noqa: UP017 - Spark image currently uses Python 3.10
_ROOT = Path("/opt/flashflood")
_EXPECTED_INPUTS = {
    "bronze.osm_feature_raw",
    "meta.source_objects",
    "silver.dim_basin",
}


@contextmanager
def _timed_phase(name: str):
    started = time.perf_counter()
    print(f"facilities_phase_started phase={name}", flush=True)
    try:
        yield
    finally:
        print(
            f"facilities_phase_finished phase={name} "
            f"elapsed_seconds={time.perf_counter() - started:.3f}",
            flush=True,
        )


def _quality_result_rows(findings: tuple[Any, ...]) -> tuple[dict[str, object], ...]:
    rows = []
    for finding in findings:
        row = dict(finding)
        if isinstance(row.get("checked_at"), datetime):
            row["checked_at"] = row["checked_at"].isoformat()
        rows.append(row)
    return tuple(rows)


def _print_java_exception(error: Exception) -> None:
    """Print compact Java cause details before Spark's potentially huge trace."""
    current = getattr(error, "java_exception", None)
    depth = 0
    while current is not None and depth < 8:
        try:
            print(f"facilities_java_cause[{depth}]={current.toString()}", flush=True)
            frames = current.getStackTrace()
            for index in range(min(6, len(frames))):
                print(f"facilities_java_frame[{depth}][{index}]={frames[index]}", flush=True)
            current = current.getCause()
        except Exception as diagnostic_error:  # noqa: BLE001 - diagnostic boundary.
            print(f"facilities_java_diagnostics_failed={diagnostic_error!r}", flush=True)
            break
        depth += 1


class FacilitiesQualityBlocked(RuntimeError):
    """A fatal quality finding prevents publication of the facilities bundle."""


def _qualified(catalog: str, table: str) -> str:
    return table if table.count(".") == 2 else f"{catalog}.{table}"


def _publish(spark: Any, catalog: str, table: str, frame: Any, keys: tuple[str, ...]) -> PublishedSnapshot:
    return SparkTablePublisher(spark, _qualified(catalog, table)).publish(
        frame,
        key_fields=keys,
        mode="merge",
        # Iceberg MERGE already matches only the source business keys. Skip the
        # publisher's redundant pre-merge whole-target change-count scan.
        check_for_changes=False,
    )


def _publish_rejected_facilities(
    spark: Any,
    *,
    catalog: str,
    rejected: Any,
    request: SparkApplicationRequest,
    policy_id: str,
    input_snapshot: Any,
    algorithm_version: str,
    rejected_at: datetime,
) -> tuple[PublishedSnapshot, ...]:
    if not rejected.limit(1).count():
        return ()
    quarantine = build_quarantine_frame(
        rejected,
        pipeline_run_id=request.pipeline_run_id,
        target_dataset_id="silver.dim_facility",
        quality_policy_id=policy_id,
        input_table=input_snapshot.table,
        input_snapshot_id=input_snapshot.snapshot_id,
        parser_version=algorithm_version,
        rejected_at=rejected_at,
    )
    return (
        _publish(
            spark,
            catalog,
            "quarantine.rejected_rows",
            quarantine,
            ("rejection_id",),
        ),
    )


def _retire_superseded_facilities(existing: Any, incoming: Any, closed_at: datetime) -> Any:
    """Close older current versions for facility IDs changed in this build."""
    from pyspark.sql import functions as F

    incoming_versions = incoming.select("facility_id", "facility_version").distinct().alias("new")
    incoming_ids = incoming_versions.select("facility_id").distinct()
    old = (
        existing.where(F.col("is_current"))
        .join(incoming_ids, on="facility_id", how="left_semi")
        .alias("old")
    )
    superseded = old.join(
        incoming_versions,
        (F.col("old.facility_id") == F.col("new.facility_id"))
        & (F.col("old.facility_version") != F.col("new.facility_version")),
        "inner",
    ).select(*[F.col(f"old.{column}").alias(column) for column in incoming.columns])
    superseded = (
        superseded.withColumn(
            "valid_to",
            F.greatest(
                F.lit(closed_at).cast("timestamp"),
                F.col("valid_from") + F.expr("INTERVAL 1 MICROSECOND"),
            ),
        )
        .withColumn("is_current", F.lit(False))
        .dropDuplicates(["facility_id", "facility_version"])
    )
    return incoming.unionByName(superseded)


def _write_manifest(spark: Any, uri: str, payload: str) -> None:
    """Write the final bundle marker only after both Silver table commits succeed."""
    io = spark._jvm.org.apache.iceberg.aws.s3.S3FileIO()
    io.initialize(
        {
            "s3.endpoint": os.environ["MINIO_ENDPOINT"],
            "s3.path-style-access": "true",
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
            "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", os.environ.get("MINIO_ROOT_USER", "")),
            "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", os.environ.get("MINIO_ROOT_PASSWORD", "")),
        }
    )
    try:
        output = io.newOutputFile(uri).createOrOverwrite()
        try:
            output.write(bytearray(payload.encode("utf-8")))
        finally:
            output.close()
    finally:
        io.close()


def _manifest(request: SparkApplicationRequest, outputs: tuple[PublishedSnapshot, ...], findings: tuple[dict[str, object], ...]) -> str:
    serialized = []
    for finding in findings:
        row = dict(finding)
        if isinstance(row.get("checked_at"), datetime):
            row["checked_at"] = row["checked_at"].isoformat()
        serialized.append(row)
    return json.dumps(
        {
            "application_id": request.application_id,
            "pipeline_run_id": request.pipeline_run_id,
            "build_signature": request.build_signature,
            "outputs": [asdict(output) for output in outputs],
            "quality_rows": serialized,
            "bundle_complete": True,
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _run(request: SparkApplicationRequest) -> SparkApplicationResult:
    if request.pipeline != "silver_facilities":
        raise ValueError("invalid facilities Spark pipeline identity")
    if {snapshot.table for snapshot in request.snapshots} != _EXPECTED_INPUTS or len(request.snapshots) != 3:
        raise ValueError("facilities Spark request must pin exactly its three input tables")
    if (
        len(request.arguments) != 2
        or {argument.partition("=")[0] for argument in request.arguments}
        != {"osm_object_id", "orchestrator_run_id"}
        or any(not argument.partition("=")[2] for argument in request.arguments)
    ):
        raise ValueError("facilities Spark request requires the selected OSM object and run ID")
    arguments = dict(argument.split("=", 1) for argument in request.arguments)

    runtime = load_spark_runtime_config(_ROOT / "config/spark/local.yaml")
    domain_config = load_facilities_config(_ROOT / "config/pipelines/silver/facilities.yaml")
    policy = load_quality_policy(_ROOT / domain_config.quality_policy_path)
    # Hash the actual packaged AOI so a placeholder/local config value cannot
    # accidentally give two different scopes the same facility version.
    aoi_path = (_ROOT / domain_config.aoi_path).resolve()
    if not aoi_path.is_relative_to(_ROOT.resolve()) or not aoi_path.is_file():
        raise ValueError("configured facilities AOI is missing or outside the application root")
    aoi_hash = hashlib.sha256(aoi_path.read_bytes()).hexdigest()
    domain_config = domain_config.model_copy(update={"aoi_hash": aoi_hash})
    policy_path = _ROOT / domain_config.quality_policy_path
    config_path = _ROOT / "config/pipelines/silver/facilities.yaml"
    base_config_hash = hashlib.sha256(
        config_path.read_bytes() + aoi_path.read_bytes() + policy_path.read_bytes()
    ).hexdigest()
    algorithm_version = ":".join(
        (
            domain_config.mapping_version,
            domain_config.geometry_processing_version,
            domain_config.algorithm_version,
            domain_config.revision_policy_version,
        )
    )
    expected_signature = BuildSignature.create(
        snapshots=request.snapshots,
        config_hash=scoped_facilities_config_hash(base_config_hash, arguments["osm_object_id"]),
        policy_id=policy.policy_id,
        algorithm_version=algorithm_version,
        contract_version=domain_config.contract_version,
    ).value
    if expected_signature != request.build_signature:
        raise ValueError("facilities config or pinned inputs changed after the execution plan")
    plans = compile_facilities_quality_plans(policy, domain_config.allowed_facility_types)

    spark = build_spark_session(
        request.application_id,
        config=runtime,
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    try:
        # Facilities uses several spatial and quality subqueries over the same
        # normalized plan. Spark 4 AQE recursively recompiles those subqueries
        # for this workload and overflows QueryPlanner on real Iceberg inputs.
        # Keep AQE enabled lakehouse-wide; disable it only for this application.
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        with _timed_phase("read_pinned_inputs"):
            inputs = read_facility_inputs(
                spark, request, domain_config, catalog_name=runtime.catalog_name
            )
        if inputs.source_object_ids != (arguments["osm_object_id"],):
            raise ValueError("pinned Meta snapshot selected a different OSM revision than the plan")
        with _timed_phase("normalize_and_filter_aoi"):
            aoi = spark.read.parquet(str(aoi_path))
            normalized = build_facilities(
                inputs.osm, domain_config, aoi=aoi, policy_id=policy.policy_id
            )
            normalized = mark_duplicate_candidates(normalized)
        with _timed_phase("facility_quality"):
            facility_quality = evaluate_facilities(
                normalized,
                plans.facilities,
                pipeline_run_id=request.pipeline_run_id,
            )
        if facility_quality.blocked:
            raise FacilitiesQualityBlocked("fatal dim_facility quality finding")
        if facility_quality.accepted.limit(1).count() == 0:
            checked_at = datetime.now(_UTC)
            facility_findings = quality_rows(
                facility_quality.findings,
                pipeline_run_id=request.pipeline_run_id,
                dataset_id="silver.dim_facility",
                checked_at=checked_at,
                snapshot_table="bronze.osm_feature_raw",
                snapshot_id=next(
                    s.snapshot_id for s in inputs.snapshots
                    if s.table == "bronze.osm_feature_raw"
                ),
            )
            rejected_outputs = _publish_rejected_facilities(
                spark,
                catalog=runtime.catalog_name,
                rejected=facility_quality.rejected,
                request=request,
                policy_id=policy.policy_id,
                input_snapshot=next(
                    s for s in inputs.snapshots if s.table == "bronze.osm_feature_raw"
                ),
                algorithm_version=domain_config.algorithm_version,
                rejected_at=checked_at,
            )
            return SparkApplicationResult(
                application_id=request.application_id,
                status="no_data",
                output_manifest_uri=None,
                published_snapshots=rejected_outputs,
                detail="no_facilities_after_aoi_and_quality",
                quality_rows=_quality_result_rows(facility_findings),
            )

        with _timed_phase("facility_basin_spatial_join"):
            relations = link_facilities(facility_quality.accepted, inputs.basins, domain_config)
            relation_quality_frame = prepare_facility_basin_quality_frame(
                relations,
                facility_quality.accepted,
                inputs.basins,
            )
        with _timed_phase("facility_basin_quality"):
            relation_quality = evaluate_facility_basin(
                relation_quality_frame,
                plans.relations,
                pipeline_run_id=request.pipeline_run_id,
            )
        if relation_quality.blocked:
            raise FacilitiesQualityBlocked("fatal facility_basin quality finding")
        if relation_quality.accepted.limit(1).count() == 0:
            checked_at = datetime.now(_UTC)
            facility_findings = quality_rows(
                facility_quality.findings,
                pipeline_run_id=request.pipeline_run_id,
                dataset_id="silver.dim_facility",
                checked_at=checked_at,
                snapshot_table="bronze.osm_feature_raw",
                snapshot_id=next(
                    s.snapshot_id for s in inputs.snapshots
                    if s.table == "bronze.osm_feature_raw"
                ),
            )
            relation_findings = quality_rows(
                relation_quality.findings,
                pipeline_run_id=request.pipeline_run_id,
                dataset_id="silver.facility_basin",
                checked_at=checked_at,
                snapshot_table="silver.dim_basin",
                snapshot_id=next(
                    s.snapshot_id for s in inputs.snapshots
                    if s.table == "silver.dim_basin"
                ),
            )
            rejected_outputs = _publish_rejected_facilities(
                spark,
                catalog=runtime.catalog_name,
                rejected=facility_quality.rejected,
                request=request,
                policy_id=policy.policy_id,
                input_snapshot=next(
                    s for s in inputs.snapshots if s.table == "bronze.osm_feature_raw"
                ),
                algorithm_version=domain_config.algorithm_version,
                rejected_at=checked_at,
            )
            return SparkApplicationResult(
                application_id=request.application_id,
                status="no_data",
                output_manifest_uri=None,
                published_snapshots=rejected_outputs,
                detail="no_facility_basin_relations_after_spatial_join_and_quality",
                quality_rows=_quality_result_rows(facility_findings + relation_findings),
            )

        checked_at = datetime.now(_UTC)
        findings = quality_rows(
            facility_quality.findings,
            pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.dim_facility",
            checked_at=checked_at,
            snapshot_table="bronze.osm_feature_raw",
            snapshot_id=next(s.snapshot_id for s in inputs.snapshots if s.table == "bronze.osm_feature_raw"),
        ) + quality_rows(
            relation_quality.findings,
            pipeline_run_id=request.pipeline_run_id,
            dataset_id="silver.facility_basin",
            checked_at=checked_at,
            snapshot_table="silver.dim_basin",
            snapshot_id=next(s.snapshot_id for s in inputs.snapshots if s.table == "silver.dim_basin"),
        )

        outputs: list[PublishedSnapshot] = []
        # Quarantine evidence is durable before business tables are committed.
        with _timed_phase("quarantine_and_publish_facilities"):
            rejected_facilities = facility_quality.rejected
            outputs.extend(
                _publish_rejected_facilities(
                    spark,
                    catalog=runtime.catalog_name,
                    rejected=rejected_facilities,
                    request=request,
                    policy_id=policy.policy_id,
                    input_snapshot=next(
                        s for s in inputs.snapshots
                        if s.table == "bronze.osm_feature_raw"
                    ),
                    algorithm_version=domain_config.algorithm_version,
                    rejected_at=checked_at,
                )
            )

            facility_frame = facility_publish_frame(facility_quality.accepted)
            facility_table = _qualified(runtime.catalog_name, "silver.dim_facility")
            facility_frame = _retire_superseded_facilities(
                spark.table(facility_table), facility_frame, checked_at
            )
            # _change_count compares this source with Iceberg before MERGE. Keep
            # Catalyst from expanding the quality and SCD join lineage again in
            # that comparison by materializing the final publish rows once.
            facility_frame = facility_frame.localCheckpoint(eager=True)
            facility_snapshot = _publish(
                spark,
                runtime.catalog_name,
                "silver.dim_facility",
                facility_frame,
                ("facility_id", "facility_version"),
            )
            outputs.append(facility_snapshot)

        with _timed_phase("publish_facility_basin"):
            relation_frame = facility_basin_publish_frame(
                relation_quality.accepted,
                overall_status=relation_quality.quality_status,
            )
            relation_snapshot = _publish(
                spark,
                runtime.catalog_name,
                "silver.facility_basin",
                relation_frame,
                (
                    "facility_id", "facility_version", "basin_id", "basin_version",
                    "geometry_processing_version",
                ),
            )
            outputs.append(relation_snapshot)
        with _timed_phase("write_bundle_manifest"):
            manifest = _manifest(request, tuple(outputs), findings)
            _write_manifest(spark, request.output_manifest_uri, manifest)
        return SparkApplicationResult(
            application_id=request.application_id,
            status="succeeded",
            output_manifest_uri=request.output_manifest_uri,
            published_snapshots=tuple(outputs),
        )
    finally:
        spark.stop()


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    """Return a structured result for the shared Spark CLI boundary."""
    try:
        return _run(request)
    except Exception as error:  # noqa: BLE001 - Spark process boundary reports domain failure.
        print(f"facilities_python_exception={error!r}", flush=True)
        _print_java_exception(error)
        traceback.print_exc()
        error_code = (
            "facilities_quality_blocked"
            if isinstance(error, FacilitiesQualityBlocked)
            else f"facilities_{type(error).__name__.lower()}"
        )
        return SparkApplicationResult(
            application_id=request.application_id,
            status="failed",
            output_manifest_uri=None,
            error_code=error_code,
        )
