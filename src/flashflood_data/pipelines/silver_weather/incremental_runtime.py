"""Plan and audit one bounded Bronze change against pinned Silver inputs."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from time import monotonic

from flashflood_data.pipelines.silver_weather.incremental import (
    INCREMENTAL_JOB_NAME,
    build_delta_signature,
    delta_selectors,
    encode_delta_scope,
    plan_delta_scopes,
)
from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION, WEATHER_INPUTS
from flashflood_data.pipelines.weather_ingest.changes import WeatherChangeStore
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationRequest

_VALUES_TABLE = "silver.basin_weather_value"
_LOG = logging.getLogger(__name__)


def incremental_weather_requests(change, snapshots, config_hash) -> tuple[SparkApplicationRequest, ...]:
    requests = []
    pinned = tuple(sorted(snapshots))
    for month, scope in plan_delta_scopes(change.group_documents()).items():
        signature = build_delta_signature(pinned, config_hash, scope)
        pipeline_run_id = f"silver-weather-delta-{signature[:24]}"
        requests.append(SparkApplicationRequest(
            application_id=pipeline_run_id,
            pipeline_run_id=pipeline_run_id,
            pipeline=INCREMENTAL_JOB_NAME,
            entrypoint="flashflood_data.pipelines.silver_weather.spark_job",
            snapshots=pinned,
            build_signature=signature,
            output_manifest_uri=(
                f"s3://staging/silver/{INCREMENTAL_JOB_NAME}/{pipeline_run_id}/"
                f"batch={month}/result.json"
            ),
            arguments=(
                f"outputs={_VALUES_TABLE}", f"batch_month={month}",
                f"incremental_scope={encode_delta_scope(scope)}",
            ),
        ))
    return tuple(requests)


def _check_bronze_ancestry(runtime, published: int, pinned: int) -> None:
    if published == pinned:
        return
    table = runtime.catalog.load_table(("bronze", "weather_raster_slice"))
    snapshot_id = pinned
    while snapshot_id is not None:
        if snapshot_id == published:
            return
        snapshot = table.snapshot_by_id(snapshot_id)
        snapshot_id = None if snapshot is None else snapshot.parent_snapshot_id
    raise ValueError("Bronze change is outside the pinned snapshot history")


def plan_incremental_change(runtime, *, preferred=(), store=None) -> dict[str, object] | None:
    if store is None:
        store = WeatherChangeStore(runtime.object_store)
    pending = store.pending(preferred=preferred, limit=1)
    if not pending:
        return None
    change = pending[0]
    snapshots = tuple(runtime._snapshot(table) for table in WEATHER_INPUTS)
    bronze = next(pin for pin in snapshots if pin.table == "bronze.weather_raster_slice")
    _check_bronze_ancestry(runtime, change.bronze_snapshot_id, bronze.snapshot_id)
    requests = incremental_weather_requests(change, snapshots, runtime.config_hash)
    if not requests:
        raise ValueError("published Bronze change has no incremental output scope")
    return {
        "change_id": change.change_id,
        "requests": [request.to_json() for request in requests],
        "planned_at": datetime.now(UTC).isoformat(),
    }


def execute_incremental_change(runtime, plan, *, orchestrator_run_id: str, store=None):
    if store is None:
        store = WeatherChangeStore(runtime.object_store)
    change = store.read(str(plan["change_id"]))
    if change is None:
        return store.replay_event(str(plan["change_id"]), orchestrator_run_id=orchestrator_run_id)
    execution_started = datetime.now(UTC)
    runtime._prepare_outputs()
    audit = SparkAudit(MetaRecorder(runtime.tables))
    outputs: tuple[PublishedSnapshot, ...] = ()
    scopes = plan_delta_scopes(change.group_documents())
    for payload in plan["requests"]:
        request = SparkApplicationRequest.from_json(payload)
        started = monotonic()
        audit_request = SparkAuditRequest(
            pipeline_run_id=request.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=INCREMENTAL_JOB_NAME,
            build_signature=request.build_signature,
            config_hash=runtime.config_hash,
            policy_id="silver-weather-v1",
            algorithm_version=f"{ALGORITHM_VERSION}-incremental-v1",
            input_snapshots=request.snapshots,
            required_outputs=(_VALUES_TABLE,),
            input_object_ids=change.object_ids,
            started_at=datetime.now(UTC),
            build_metadata={"bronze_change_id": change.change_id},
        )
        audit.start(audit_request)
        try:
            outputs, auxiliary, quality = runtime._run_application(request, (_VALUES_TABLE,))
            published_at = datetime.now(UTC)
            manifest = json.loads(runtime.object_store.read(manifest_key(request.output_manifest_uri)))
            weights = manifest.get("weights_snapshot")
            if weights is not None:
                auxiliary = (*auxiliary, PublishedSnapshot(**weights))
            audit_started = monotonic()
            audit.finalize_success(
                audit_request, outputs, auxiliary_outputs=auxiliary, quality_rows=quality,
            )
            _LOG.info(
                "weather_silver_incremental_timing change_id=%s application_id=%s "
                "planned_at=%s task_started_at=%s spark_result_at=%s audit_completed_at=%s "
                "provider_first_seen_at=%s bronze_committed_at=%s "
                "work_seconds=%.3f audit_seconds=%.3f rows=%s spark_started_at=%s "
                "silver_committed_at=%s phase_seconds=%s manifest=%s",
                change.change_id, request.application_id, plan["planned_at"], execution_started,
                published_at, datetime.now(UTC), change.first_seen_at, change.bronze_committed_at,
                monotonic() - started, monotonic() - audit_started, outputs[0].row_count,
                manifest.get("spark_started_at"), manifest.get("silver_committed_at"),
                json.dumps(manifest.get("phase_seconds", {}), sort_keys=True),
                manifest_key(request.output_manifest_uri),
            )
        except Exception as error:
            try:
                audit.finalize_failure(audit_request, f"weather_{type(error).__name__.lower()}")
            except Exception as audit_error:  # noqa: BLE001 - preserve original error
                error.add_note(f"weather incremental failure audit also failed: {audit_error}")
            raise
    if not outputs:
        raise ValueError("Silver change plan has no Spark output")
    latest = outputs[0].snapshot_id
    output_times = sorted({
        selector["valid_time"] for scope in scopes.values()
        for selector in delta_selectors(scope) if selector["is_output"]
    })
    event = {
        "change_id": change.change_id, "source_id": change.source_id,
        "source_product": change.source_product, "silver_snapshot_id": latest,
        "valid_times": output_times,
    }
    store.acknowledge(
        change, silver_snapshot_id=latest, orchestrator_run_id=orchestrator_run_id, event=event,
    )
    return event
