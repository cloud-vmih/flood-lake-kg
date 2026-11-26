"""One Spark application for Silver weather weights and basin values."""

from __future__ import annotations

import json
import logging
import os
import re
import traceback
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any

from flashflood_data.pipelines.silver_weather.aggregate import aggregate_weather_slices
from flashflood_data.pipelines.silver_weather.config import load_weather_aggregation_config
from flashflood_data.pipelines.silver_weather.normalize import normalize_weather_slices
from flashflood_data.pipelines.silver_weather.pipeline import (
    ALGORITHM_VERSION,
    JOB_NAME,
    REPAIR_JOB_NAME,
    REPAIR_PREDECESSOR_POLICY,
    WEATHER_INPUTS,
    WEATHER_KEY,
    WEATHER_OUTPUTS,
    WEIGHT_KEY,
    missing_weight_rows,
)
from flashflood_data.pipelines.silver_weather.preference import (
    prefer_gsmap,
    remove_superseded_era5,
)
from flashflood_data.pipelines.silver_weather.quality import (
    weather_quality_plan,
    weight_quality_plan,
)
from flashflood_data.pipelines.silver_weather.revisions import (
    active_weather_observations,
    assert_coverage_groups,
    required_coverage_cells,
    select_coverage_revisions,
)
from flashflood_data.pipelines.silver_weather.weights import build_grid_basin_weights
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import (
    PublishedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
    load_spark_runtime_config,
)
from flashflood_data.shared.spark.publish import SparkTablePublisher, TimestampMergeScope
from flashflood_data.shared.spark.quality import (
    apply_quality_plan,
    build_quarantine_frame,
    quality_rows,
)
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_UTC = timezone.utc  # noqa: UP017 - Spark image currently uses Python 3.10.
_ROOT = Path("/opt/flashflood")
_CHECKPOINT_ROOT = Path("/opt/flashflood/spark-checkpoints")
_LOG = logging.getLogger(__name__)


class WeatherQualityBlocked(RuntimeError):
    """Fatal domain DQ prevents weather business table publication."""


def parse_job_arguments(request: SparkApplicationRequest) -> tuple[tuple[str, ...], str | None]:
    arguments = request.arguments
    if request.pipeline == REPAIR_JOB_NAME:
        if len(arguments) not in {3, 4}:
            raise ValueError("weather repair requires bounded scope arguments")
        months_arg, checksum_arg = arguments[-2:]
        if not months_arg.startswith("repair_months=") or not checksum_arg.startswith(
            "repair_plan_checksum="
        ):
            raise ValueError("weather repair scope arguments are invalid")
        months = months_arg.partition("=")[2].split(",")
        if (
            not months
            or len(months) > 12
            or any(re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", m) is None for m in months)
            or re.fullmatch(r"[a-f0-9]{64}", checksum_arg.partition("=")[2]) is None
        ):
            raise ValueError("weather repair scope arguments are invalid")
        arguments = arguments[:-2]
    if request.pipeline not in {JOB_NAME, REPAIR_JOB_NAME} or len(arguments) not in {1, 2}:
        raise ValueError("weather Spark outputs arguments are invalid")
    name, separator, value = arguments[0].partition("=")
    outputs = tuple(value.split(",")) if separator and name == "outputs" else ()
    if not outputs or len(set(outputs)) != len(outputs) or not set(outputs) <= set(WEATHER_OUTPUTS):
        raise ValueError("weather Spark outputs are invalid")
    if tuple(name for name in WEATHER_OUTPUTS if name in outputs) != outputs:
        raise ValueError("weather Spark outputs must be ordered")
    batch_month = None
    if len(arguments) == 2:
        name, separator, value = arguments[1].partition("=")
        if (
            separator != "="
            or name != "batch_month"
            or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", value)
        ):
            raise ValueError("weather batch_month is invalid")
        batch_month = value
    if ("silver.basin_weather_value" in outputs) != (batch_month is not None):
        raise ValueError("weather value output requires batch_month")
    if (
        request.pipeline == REPAIR_JOB_NAME
        and batch_month is not None
        and batch_month not in months
    ):
        raise ValueError("weather batch_month is outside repair allowlist")
    return outputs, batch_month


def _target_frame(spark: Any, table: str, frame: Any) -> Any:
    """Match Iceberg field order and primitive types before the strict publisher."""
    from pyspark.sql import functions

    target = spark.table(table)
    if not set(target.columns).issubset(frame.columns):
        raise ValueError(f"Silver weather frame lacks target columns: {table}")
    return frame.select(
        *[
            functions.col(field.name).cast(field.dataType).alias(field.name)
            for field in target.schema
        ]
    )


def _existing_evidence(spark: Any, table: str) -> PublishedSnapshot:
    rows = spark.sql(
        f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    if not rows:
        raise ValueError(f"Silver weather table has no rows or snapshot: {table}")
    count = spark.sql(f"SELECT COUNT(*) AS n FROM {table}").collect()[0]["n"]
    files = spark.sql(f"SELECT COUNT(*) AS n FROM {table}.files").collect()[0]["n"]
    return PublishedSnapshot(
        table=".".join(table.split(".")[-2:]),
        snapshot_id=int(rows[0]["snapshot_id"]),
        row_count=int(count),
        file_count=int(files),
    )


def _publish_or_reuse(
    spark: Any,
    table: str,
    frame: Any,
    keys: tuple[str, ...],
    *,
    detach_source: bool = False,
    merge_scope: TimestampMergeScope | None = None,
) -> PublishedSnapshot:
    if frame.limit(1).count() == 0:
        return _existing_evidence(spark, table)
    target_frame = _target_frame(spark, table, frame)
    if detach_source:
        # The missing-weight anti-join reads the same table that MERGE writes.
        # Spark 4/Iceberg cannot plan that self-referential MERGE. An eager
        # checkpoint materializes the bounded weight set and cuts its lineage.
        target_frame = target_frame.localCheckpoint(eager=True)
    options = {"merge_scope": merge_scope} if merge_scope is not None else {}
    return SparkTablePublisher(spark, table).publish(
        target_frame,
        key_fields=keys,
        mode="merge",
        **options,
    )


def _assert_unique(frame: Any, keys: tuple[str, ...]) -> None:
    if frame.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise WeatherQualityBlocked(f"duplicate Silver weather key: {keys}")


def _publish_weather_values(
    spark: Any,
    table: str,
    accepted: Any,
    config: Any,
    batch_month: str,
    *,
    selected_slices: Any = None,
) -> PublishedSnapshot:
    started = monotonic()
    # Preference reads the basin frame twice (all candidates and GSMaP keys).
    # Cut its lazy aggregation/DQ plan first: otherwise Catalyst can push the
    # source-specific unit predicates back into the aggregation assertions.
    accepted = accepted.checkpoint(eager=True)
    existing = spark.table(table)
    if selected_slices is not None:
        existing = active_weather_observations(existing, selected_slices)
    selected = prefer_gsmap(
        spark,
        accepted,
        existing,
        config,
        batch_month=batch_month,
    ).checkpoint(eager=True)
    selected_at = monotonic()
    year, month = map(int, batch_month.split("-"))
    scope = TimestampMergeScope(
        "valid_time",
        datetime(year, month, 1, tzinfo=_UTC),
        datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=_UTC),
    )
    output = _publish_or_reuse(
        spark,
        table,
        selected,
        (*WEATHER_KEY, "valid_time"),
        merge_scope=scope,
    )
    published_at = monotonic()
    # Coverage builds retain historical revisions. Active consumers resolve the
    # selected slice evidence and apply preference instead of deleting history.
    deleted = (
        remove_superseded_era5(spark, table, config, batch_month=batch_month)
        if selected_slices is None
        else 0
    )
    if deleted:
        output = _existing_evidence(spark, table)
    _LOG.info(
        "weather_silver_preference_timings batch_month=%s selection_seconds=%.3f "
        "publish_seconds=%.3f cleanup_seconds=%.3f deleted_era5_rows=%d",
        batch_month,
        selected_at - started,
        published_at - selected_at,
        monotonic() - published_at,
        deleted,
    )
    return output


def _assert_repair_predecessors(normalized: Any) -> None:
    """Block incomplete ERA5 differencing dependencies before repair publication.

    The input is materialized after coverage selection and normalization. The
    predecessor ID exists only for an exact, compatible prior-hour slice whose
    aligned cell set matches the current slice. Actual provider nodata values
    remain a separate scientific availability finding. At the earliest history
    boundary, an absent predecessor remains an explicit unresolved dependency;
    that boundary cannot be certified as a complete repair.
    """
    missing = normalized.filter(
        "source_id = 'era5_land' "
        "AND variable IN ('precipitation', 'surface_runoff', 'subsurface_runoff') "
        "AND value_kind = 'interval_sum' AND hour(valid_time) <> 1 "
        "AND normalization_previous_slice_id IS NULL"
    ).select("source_product", "source_grid_version", "valid_time", "variable").limit(1).collect()
    if missing:
        sample = missing[0]
        raise WeatherQualityBlocked(
            f"coverage repair blocked at {sample['valid_time']}: missing complete ERA5 "
            f"predecessor dependency for product={sample['source_product']}, "
            f"grid={sample['source_grid_version']}, variable={sample['variable']}; "
            "the earliest-history boundary also remains unresolved until its prior hour "
            "has compatible coverage evidence"
        )


def _build_weather_values(
    spark: Any,
    weather: Any,
    grid: Any,
    weights: Any,
    config: Any,
    checkpoint_dir: str,
    batch_month: str,
    *,
    source_objects: Any = None,
    basins: Any = None,
    coverage_repair: bool = False,
) -> Any:
    if coverage_repair and (source_objects is None or basins is None):
        raise ValueError("coverage repair requires pinned source and basin coverage inputs")
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    requirements = None
    if source_objects is not None:
        requirements = required_coverage_cells(spark, grid, weights, basins, config)
        original_weather = weather
        weather = select_coverage_revisions(spark, weather, source_objects, requirements)
        weather = weather.checkpoint(eager=True)
        from flashflood_data.pipelines.silver_weather.preference import _month_filter

        if (
            weather.filter(_month_filter(batch_month, "").replace(".valid_time", "valid_time"))
            .limit(1)
            .count()
            == 0
        ):
            raise WeatherQualityBlocked("no coverage-eligible weather slices for month")
        assert_coverage_groups(original_weather, weather)
    normalized = normalize_weather_slices(spark, weather, config, batch_month=batch_month)
    # The ERA5 predecessor self-join creates a large logical plan. MERGE can
    # exhaust the driver heap while expanding it. Use a shared, durable
    # checkpoint; localCheckpoint loses partitions when executor blocks evict.
    normalized = normalized.checkpoint(eager=True)
    if coverage_repair:
        _assert_repair_predecessors(normalized)
    values = aggregate_weather_slices(spark, normalized, grid, weights, config)
    return (values, weather, requirements) if source_objects is not None else values


def _empty_quality_row(
    request: SparkApplicationRequest,
    dataset_id: str,
    batch_month: str | None = None,
) -> dict[str, object]:
    finding = QualityFinding(
        rule_id="no_new_rows",
        rule_version="v1",
        status="passed",
        severity="info",
        scope_key=(f"{dataset_id}|month={batch_month}" if batch_month is not None else dataset_id),
        observed_value={"new_rows": 0},
        expected_value={"new_rows": 0},
        failed_row_count=0,
    )
    return quality_rows(
        (finding,),
        pipeline_run_id=request.pipeline_run_id,
        dataset_id=dataset_id,
        checked_at=datetime.now(_UTC),
    )[0]


def write_selection_evidence(spark, request, selected_slices, requirements):
    """Stream projected evidence into bounded content-addressed MinIO parts."""
    from flashflood_data.pipelines.silver_weather.evidence import (
        evidence_connection,
        publish_evidence_parts,
    )
    from flashflood_data.pipelines.silver_weather.preference import _month_filter

    _, month = parse_job_arguments(request)
    predicate = _month_filter(month, "").replace(".valid_time", "valid_time")
    # Keep the predecessor as an explicit dependency, outside active output.
    selected = selected_slices.select(
        "slice_id", "object_id", "source_id", "source_product", "source_cycle_id",
        "source_grid_version", "valid_time", "source_revision", "cell_indices",
    ).selectExpr("*", f"NOT ({predicate}) AS is_dependency")
    base = request.output_manifest_uri.rsplit("/", 1)[0] + "/selection"
    connection = evidence_connection()

    def write(uri, payload):
        put_json_manifest(uri, payload, now=datetime.now(_UTC), **connection)

    return {
        "algorithm_version": ALGORITHM_VERSION,
        "build_signature": request.build_signature, "batch_month": month,
        "selected_slices_parts": publish_evidence_parts(
            selected.toJSON().toLocalIterator(), base, "slices", write=write,
        ),
        "requirements_parts": publish_evidence_parts(
            requirements.toJSON().toLocalIterator(), base, "requirements", write=write,
        ),
    }


def _run(request: SparkApplicationRequest) -> SparkApplicationResult:
    outputs_requested, batch_month = parse_job_arguments(request)
    snapshots = {item.table: item for item in request.snapshots}
    required = set(WEATHER_INPUTS)
    if set(snapshots) != required or len(request.snapshots) != len(required):
        raise ValueError("weather Spark job requires four pinned input snapshots")
    from hashlib import sha256

    from flashflood_data.pipelines.silver_weather.pipeline import plan_weather_build

    config_path = _ROOT / "config/pipelines/silver/weather_aggregation.yaml"
    scope = {}
    if request.pipeline == REPAIR_JOB_NAME:
        scope = {
            "month_allowlist": request.arguments[-2].partition("=")[2].split(","),
            "repair_plan_checksum": request.arguments[-1].partition("=")[2],
        }
    expected = plan_weather_build(
        request.snapshots,
        config_hash=sha256(config_path.read_bytes()).hexdigest(),
        history=(),
        **scope,
    )
    if expected.build_signature != request.build_signature or expected.job_name != request.pipeline:
        raise ValueError("weather request config/algorithm/signature mismatch")
    runtime = load_spark_runtime_config(_ROOT / "config/spark/local.yaml")
    config = load_weather_aggregation_config(
        _ROOT / "config/pipelines/silver/weather_aggregation.yaml"
    )
    spark = build_spark_session(
        request.application_id,
        config=runtime,
        pipeline=request.pipeline,
        pipeline_run_id=request.pipeline_run_id,
        build_signature=request.build_signature,
    )
    checkpoint_workspace = None
    try:
        manager = SparkSnapshotManager(runtime.catalog_name)
        weather = manager.read(spark, snapshots["bronze.weather_raster_slice"])
        grid = manager.read(spark, snapshots["silver.source_grid"])
        source_objects = manager.read(spark, snapshots["meta.source_objects"])
        basins = manager.read(spark, snapshots["silver.dim_basin"]).filter(
            "hydrobasins_level = 12 AND valid_to IS NULL"
        )
        weight_table = manager.qualify(config.weight_table)
        value_table = manager.qualify(config.output_table)
        published: list[PublishedSnapshot] = []
        findings: list[dict[str, object]] = []
        selection_evidence = None

        if config.weight_table in outputs_requested:
            candidates = build_grid_basin_weights(spark, grid, basins, config)
            missing = missing_weight_rows(candidates, spark.table(weight_table))
            if missing.limit(1).count() == 0:
                findings.append(_empty_quality_row(request, config.weight_table))
                published.append(_existing_evidence(spark, weight_table))
            else:
                _assert_unique(missing, WEIGHT_KEY)
                checked = apply_quality_plan(
                    missing,
                    weight_quality_plan(),
                    pipeline_run_id=request.pipeline_run_id,
                    dataset_id=config.weight_table,
                    key_fields=WEIGHT_KEY,
                )
                if checked.blocked:
                    raise WeatherQualityBlocked("fatal grid_basin_weight quality finding")
                findings.extend(
                    quality_rows(
                        checked.findings,
                        pipeline_run_id=request.pipeline_run_id,
                        dataset_id=config.weight_table,
                        checked_at=datetime.now(_UTC),
                    )
                )
                published.append(
                    _publish_or_reuse(
                        spark,
                        weight_table,
                        checked.accepted,
                        WEIGHT_KEY,
                        detach_source=True,
                    )
                )

        if config.output_table in outputs_requested:
            checkpoint_workspace = TemporaryDirectory(
                prefix="silver-weather-",
                dir=_CHECKPOINT_ROOT,
            )
            from datetime import timedelta

            year, month = map(int, batch_month.split("-"))
            source_start = datetime(year, month, 1, tzinfo=_UTC) - timedelta(hours=1)
            source_end = datetime(year + (month == 12), month % 12 + 1, 1, tzinfo=_UTC)
            weather = weather.filter(
                f"valid_time >= TIMESTAMP '{source_start:%Y-%m-%d %H:%M:%S}' AND "
                f"valid_time < TIMESTAMP '{source_end:%Y-%m-%d %H:%M:%S}'"
            )
            values, selected_slices, requirements = _build_weather_values(
                spark,
                weather,
                grid,
                spark.table(weight_table),
                config,
                checkpoint_workspace.name,
                batch_month,
                source_objects=source_objects,
                basins=basins,
                coverage_repair=request.pipeline == REPAIR_JOB_NAME,
            )
            selection_evidence = write_selection_evidence(
                spark,
                request,
                selected_slices,
                requirements,
            )
            if values.limit(1).count() == 0:
                raise WeatherQualityBlocked("eligible weather produced no basin observations")
            _assert_unique(values, WEATHER_KEY)
            checked = apply_quality_plan(
                values,
                weather_quality_plan(config),
                pipeline_run_id=request.pipeline_run_id,
                dataset_id=config.output_table,
                key_fields=WEATHER_KEY,
            )
            if checked.blocked:
                failed = ", ".join(
                    f"{item.rule_id}={item.failed_row_count}"
                    for item in checked.findings
                    if item.severity == "fatal" and item.failed_row_count
                )
                raise WeatherQualityBlocked(f"fatal basin_weather_value quality finding: {failed}")
            batch_findings = quality_rows(
                checked.findings,
                pipeline_run_id=request.pipeline_run_id,
                dataset_id=config.output_table,
                checked_at=datetime.now(_UTC),
            )
            findings.extend(
                {**row, "scope_key": f"{row['scope_key']}|month={batch_month}"}
                for row in batch_findings
            )
            published.append(
                _publish_weather_values(
                    spark,
                    value_table,
                    checked.accepted,
                    config,
                    batch_month,
                    selected_slices=selected_slices,
                )
            )
            if checked.rejected.limit(1).count():
                quarantine = build_quarantine_frame(
                    checked.rejected,
                    pipeline_run_id=request.pipeline_run_id,
                    target_dataset_id=config.output_table,
                    quality_policy_id=config.quality_policy_id,
                    input_table="bronze.weather_raster_slice",
                    input_snapshot_id=snapshots["bronze.weather_raster_slice"].snapshot_id,
                    parser_version=config.contract_version,
                    rejected_at=datetime.now(_UTC),
                )
                published.append(
                    _publish_or_reuse(
                        spark,
                        manager.qualify("quarantine.rejected_rows"),
                        quarantine,
                        ("rejection_id",),
                    )
                )

        manifest = json.dumps(
            {
                "application_id": request.application_id,
                "pipeline_run_id": request.pipeline_run_id,
                "build_signature": request.build_signature,
                "outputs": [asdict(item) for item in published],
                "algorithm_version": ALGORITHM_VERSION,
                "repair_predecessor_policy": (
                    REPAIR_PREDECESSOR_POLICY if request.pipeline == REPAIR_JOB_NAME else None
                ),
                "input_snapshots": [asdict(item) for item in request.snapshots],
                "selection_evidence": selection_evidence,
                "quality_rows": [
                    {**item, "checked_at": item["checked_at"].isoformat()} for item in findings
                ],
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        put_json_manifest(
            request.output_manifest_uri,
            manifest,
            now=datetime.now(_UTC),
            endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
            secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
        return SparkApplicationResult(
            application_id=request.application_id,
            status="succeeded",
            output_manifest_uri=request.output_manifest_uri,
            published_snapshots=tuple(published),
        )
    finally:
        try:
            spark.stop()
        finally:
            if checkpoint_workspace is not None:
                checkpoint_workspace.cleanup()


def run(request: SparkApplicationRequest) -> SparkApplicationResult:
    try:
        return _run(request)
    except Exception as error:  # noqa: BLE001 - Spark process returns structured failure
        traceback.print_exc()
        return SparkApplicationResult(
            application_id=request.application_id,
            status="failed",
            output_manifest_uri=None,
            error_code=(
                "weather_quality_blocked"
                if isinstance(error, WeatherQualityBlocked)
                else f"weather_{type(error).__name__.lower()}"
            ),
        )
