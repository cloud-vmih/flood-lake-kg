"""Validate and publish the staged WorldPop cell bundle with Spark."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from flashflood_data.pipelines.silver_population.config import (
    load_population_config,
    population_config_hash,
)
from flashflood_data.pipelines.silver_population.quality import (
    attach_grid_evidence,
    evaluate_population,
    population_rules,
)
from flashflood_data.pipelines.silver_population.rollup import population_rollups
from flashflood_data.pipelines.silver_population.transform import (
    POPULATION_COLUMNS,
    SOURCE_GRID_COLUMNS,
    build_population_frames,
)
from flashflood_data.shared.quality.models import QualityFinding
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

_UTC = timezone.utc
_ROOT = "/opt/flashflood"
_AUXILIARY = {"quarantine.rejected_rows"}


def _arguments(request: SparkApplicationRequest) -> dict[str, str]:
    result = {}
    for argument in request.arguments:
        key, sep, value = argument.partition("=")
        if not sep or not key or key in result:
            raise ValueError("population Spark arguments are malformed")
        result[key] = value
    if set(result) != {"object_id", "staged_uri", "boundaries_hash"}:
        raise ValueError("population Spark request requires staged population and boundary inputs")
    return result


def _write_manifest(spark: Any, uri: str, payload: str) -> None:
    io = spark._jvm.org.apache.iceberg.aws.s3.S3FileIO()
    io.initialize({
        "s3.endpoint": os.environ["MINIO_ENDPOINT"],
        "s3.path-style-access": "true",
        "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
        "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", os.environ.get("MINIO_ROOT_USER", "")),
        "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", os.environ.get("MINIO_ROOT_PASSWORD", "")),
    })
    try:
        out = io.newOutputFile(uri).createOrOverwrite()
        try:
            out.write(bytearray(payload.encode("utf-8")))
        finally:
            out.close()
    finally:
        io.close()


def _quality_documents(findings: Any, *, request: SparkApplicationRequest,
                       snapshot_id: int, checked_at: datetime) -> tuple[dict[str, object], ...]:
    grid_rules = {"population_grid_alignment_valid", "population_cells_available"}
    rows = []
    for dataset_id, selected in (
        ("silver.source_grid", tuple(item for item in findings if item.rule_id in grid_rules)),
        ("silver.population_grid", tuple(item for item in findings if item.rule_id not in grid_rules)),
    ):
        if not selected:
            continue
        rows.extend(quality_rows(selected, pipeline_run_id=request.pipeline_run_id,
            dataset_id=dataset_id, checked_at=checked_at,
            snapshot_table="bronze.raster_coverage", snapshot_id=snapshot_id))
    return tuple({**item, "checked_at": item["checked_at"].isoformat()} for item in rows)


def _publish(spark: Any, catalog: str, table: str, frame: Any, keys: tuple[str, ...], *,
             check_for_changes: bool = False) -> PublishedSnapshot:
    qualified = table if table.count(".") == 2 else f"{catalog}.{table}"
    return SparkTablePublisher(spark, qualified).publish(
        frame, key_fields=keys, mode="merge", check_for_changes=check_for_changes,
    )


def _publish_rejections(spark: Any, catalog: str, rejected: Any, *,
                        request: SparkApplicationRequest, policy_id: str,
                        input_snapshot: Any, algorithm_version: str,
                        rejected_at: datetime) -> tuple[PublishedSnapshot, ...]:
    if not rejected.limit(1).count():
        return ()
    quarantine = build_quarantine_frame(rejected, pipeline_run_id=request.pipeline_run_id,
        target_dataset_id="silver.population_grid", quality_policy_id=policy_id,
        input_table=input_snapshot.table, input_snapshot_id=input_snapshot.snapshot_id,
        parser_version=algorithm_version, rejected_at=rejected_at)
    return (_publish(spark, catalog, "quarantine.rejected_rows", quarantine,
                     ("rejection_id",)),)


def _merge_grid_scope(spark: Any, catalog: str, incoming: Any) -> Any:
    from pyspark.sql import functions as F

    table = f"{catalog}.silver.source_grid"
    keys = ("source_id", "source_grid_version", "source_grid_id")
    definitions = incoming.select("source_id", "source_grid_version").distinct().limit(2).collect()
    if len(definitions) != 1:
        raise ValueError("one population build must contain exactly one source-grid definition")
    existing = spark.table(table).where(
        (F.col("source_id") == definitions[0]["source_id"])
        & (F.col("source_grid_version") == definitions[0]["source_grid_version"])
    ).alias("old")
    if not existing.limit(1).count():
        # Initial registration has no scope memberships to reconcile. Keep the
        # staged projection as the MERGE source instead of building a redundant
        # anti-join/union plan over millions of cells.
        return incoming.select(*SOURCE_GRID_COLUMNS)
    new = incoming.alias("new")
    joined = existing.join(new, on=list(keys), how="inner")
    immutable = ("cell_index", "row_index", "column_index", "geometry_wkb", "bbox_wgs84",
                 "centroid_lon", "centroid_lat", "resolution_x", "resolution_y", "crs")
    mismatch = None
    for name in immutable:
        expr = F.col(f"old.{name}").eqNullSafe(F.col(f"new.{name}"))
        mismatch = (~expr) if mismatch is None else mismatch | (~expr)
    if joined.where(mismatch).limit(1).count():
        raise ValueError("registered population source-grid cell conflicts with immutable grid identity")
    # Reconcile scopes with one left join. Building separate semi/anti joins
    # and a union duplicates the large staged lineage and can make Spark's
    # MERGE planner recurse deeply on multi-million-cell rasters.
    new = incoming.alias("new")
    prior = existing.alias("old")
    joined = new.join(prior, on=list(keys), how="left")
    combined_scope_ids = F.array_sort(F.array_union(
        F.coalesce(F.col("old.scope_ids"), F.array().cast("array<string>")),
        F.col("new.scope_ids"),
    ))
    return joined.select(*[
        combined_scope_ids.alias("scope_ids") if name == "scope_ids"
        else F.col(f"new.{name}") for name in SOURCE_GRID_COLUMNS
    ])


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    args = _arguments(request)
    config_path = f"{_ROOT}/config/pipelines/silver/population.yaml"
    policy_path = f"{_ROOT}/config/quality/silver_population.yaml"
    config = load_population_config(Path(config_path))
    policy = load_quality_policy(Path(policy_path))
    runtime = load_spark_runtime_config(Path(f"{_ROOT}/config/spark/local.yaml"))
    config_hash = population_config_hash(Path(_ROOT), config, args["boundaries_hash"])
    scoped_hash = hashlib.sha256(json.dumps(
        {"config_hash": config_hash, "object_id": args["object_id"]}, sort_keys=True,
        separators=(",", ":")).encode()).hexdigest()
    expected = BuildSignature.create(snapshots=request.snapshots, config_hash=scoped_hash,
        policy_id=policy.policy_id,
        algorithm_version=f"{config.algorithm_version}:{config.revision_policy_version}",
        contract_version=config.contract_version).value
    if expected != request.build_signature:
        raise ValueError("population config or pinned inputs changed after planning")
    spark = build_spark_session(request.application_id, config=runtime,
        pipeline=request.pipeline, pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature)
    # The population grid contains millions of cells. Iceberg MERGE must use
    # shuffle joins instead of trying to broadcast its source relation.
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
    try:
        grid, values = build_population_frames(args["staged_uri"], spark)
        if not grid.limit(1).count():
            check = QualityFinding(rule_id="population_cells_available", rule_version="v1",
                status="failed", severity="warning", scope_key="silver.population_grid",
                observed_value={"cell_count": 0}, expected_value={"minimum_cell_count": 1},
                failed_row_count=0)
            return SparkApplicationResult(application_id=request.application_id, status="no_data",
                output_manifest_uri=None, detail="no_population_cells_intersect_selected_aoi",
                quality_rows=_quality_documents((check,), request=request,
                    snapshot_id=next(item.snapshot_id for item in request.snapshots
                                     if item.table == "bronze.raster_coverage"),
                    checked_at=datetime.now(_UTC)))
        quality = population_rules(policy)
        checked = attach_grid_evidence(values, grid)
        outcome = evaluate_population(checked, grid, quality, pipeline_run_id=request.pipeline_run_id)
        if outcome.blocked:
            raise ValueError("fatal population quality finding blocks publication")
        accepted = outcome.accepted.select(*POPULATION_COLUMNS)
        if not accepted.limit(1).count():
            checked_at = datetime.now(_UTC)
            rejected_outputs = _publish_rejections(spark, runtime.catalog_name,
                outcome.rejected.drop("geometry_wkb", "crs"), request=request, policy_id=policy.policy_id,
                input_snapshot=next(item for item in request.snapshots
                    if item.table == "bronze.raster_coverage"),
                algorithm_version=config.algorithm_version, rejected_at=checked_at)
            return SparkApplicationResult(application_id=request.application_id, status="no_data",
                output_manifest_uri=None, detail="no_population_rows_passed_quality",
                published_snapshots=rejected_outputs,
                quality_rows=_quality_documents(outcome.findings, request=request,
                    snapshot_id=next(item.snapshot_id for item in request.snapshots
                                     if item.table == "bronze.raster_coverage"),
                    checked_at=datetime.now(_UTC)))

        boundaries_uri = args["staged_uri"].rsplit("/", 1)[0] + "/boundaries.parquet"
        regional_outputs = population_rollups(
            spark, outcome.accepted, boundaries_uri=boundaries_uri,
            catalog=runtime.catalog_name, metric_crs=config.metric_crs, request=request,
        )
        for table, frame, _ in regional_outputs:
            if not frame.cache().count():
                raise ValueError(f"population boundaries do not intersect the AOI: {table}")

        # Preserve previously registered scope membership and fail on grid mutation.
        grid = _merge_grid_scope(spark, runtime.catalog_name, grid).select(*SOURCE_GRID_COLUMNS)
        checked_at = datetime.now(_UTC)
        findings = _quality_documents(outcome.findings, request=request,
            snapshot_id=next(item.snapshot_id for item in request.snapshots
                             if item.table == "bronze.raster_coverage"), checked_at=checked_at)
        outputs = []
        outputs.append(_publish(spark, runtime.catalog_name, "silver.source_grid", grid,
            ("source_id", "source_grid_version", "source_grid_id"), check_for_changes=True))
        outputs.append(_publish(spark, runtime.catalog_name, "silver.population_grid", accepted,
            ("source_id", "source_grid_version", "source_grid_id", "population_version")))
        for table, frame, keys in regional_outputs:
            outputs.append(_publish(spark, runtime.catalog_name, table, frame, keys,
                                    check_for_changes=True))
        outputs.extend(_publish_rejections(spark, runtime.catalog_name,
            outcome.rejected.drop("geometry_wkb", "crs"),
            request=request, policy_id=policy.policy_id,
            input_snapshot=next(item for item in request.snapshots
                if item.table == "bronze.raster_coverage"),
            algorithm_version=config.algorithm_version, rejected_at=checked_at))
        manifest = json.dumps({"application_id": request.application_id,
            "pipeline_run_id": request.pipeline_run_id, "build_signature": request.build_signature,
            "outputs": [asdict(item) for item in outputs], "bundle_complete": True,
            "quality_rows": list(findings)},
            sort_keys=True, separators=(",", ":"))
        _write_manifest(spark, request.output_manifest_uri, manifest)
        return SparkApplicationResult(application_id=request.application_id, status="succeeded",
            output_manifest_uri=request.output_manifest_uri, published_snapshots=tuple(outputs),
            quality_rows=findings)
    finally:
        spark.stop()
