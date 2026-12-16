"""Schedule decisions, isolated Spark submission and durable maintenance receipts."""

import fcntl
import json
import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.weather_maintenance.planning import (
    BRONZE_MINIMUM,
    BRONZE_SMALL_BYTES,
    BRONZE_TABLE,
    META_MINIMUM,
    META_SMALL_BYTES,
    OBSERVED_TABLES,
    PIPELINE,
    Inventory,
    MaintenanceRequest,
    cutoff_text,
    decision,
    due,
    load_policy,
    operations,
)
from flashflood_data.serving.trino import TrinoReader, TrinoTableMissing
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

PREFIX = "staging/maintenance/weather_iceberg"
OFFLINE_ROOT = "dataset/qa/weather_calibration/offline_weather"


def _read_json(store, key: str) -> dict:
    return json.loads(store.read(key)) if store.exists(key) else {}


def _write_json(store, key: str, payload: dict) -> None:
    with TemporaryDirectory(prefix="weather-maintenance-") as folder:
        local = Path(folder) / "report.json"
        local.write_text(json.dumps(payload, sort_keys=True, default=str), encoding="utf-8")
        store.upload(local, key, {"content-type": "application/json"})


def _snapshot(reader: TrinoReader, table: str) -> tuple[int, datetime] | None:
    if table not in OBSERVED_TABLES:
        raise ValueError("weather maintenance table outside allowlist")
    schema, name = table.split(".")
    rows = reader.query(f'''
        SELECT h.snapshot_id, to_unixtime(h.made_current_at) AS committed_at
        FROM lakehouse.{schema}."{name}$history" h ORDER BY h.made_current_at DESC LIMIT 1
    ''', max_rows=1)
    if not rows:
        return None
    return int(rows[0]["snapshot_id"]), datetime.fromtimestamp(rows[0]["committed_at"], UTC)


def read_inventory(reader: TrinoReader, table: str) -> Inventory | None:
    try:
        snapshot = _snapshot(reader, table)
        if snapshot is None:
            return None
        schema, name = table.split(".")
        small_bytes = BRONZE_SMALL_BYTES if table == BRONZE_TABLE else META_SMALL_BYTES
        stats, = reader.query(f'''
            WITH growth AS (
                SELECT count(*) AS commits_24h,
                       coalesce(sum(try_cast(element_at(summary, 'added-data-files') AS bigint)), 0)
                           AS files_added_24h,
                       coalesce(sum(try_cast(element_at(summary, 'added-records') AS bigint)), 0)
                           AS records_added_24h
                FROM lakehouse.{schema}."{name}$snapshots"
                WHERE committed_at >= current_timestamp - INTERVAL '1' DAY AND operation <> 'replace'
            ), files AS (
                SELECT (SELECT count(*) FROM lakehouse.{schema}."{name}$manifests") AS manifests,
                       count_if(content = 0) AS data_files,
                       count_if(content = 0 AND file_size_in_bytes < {small_bytes}) AS small_files,
                       count_if(content <> 0) AS delete_files,
                       coalesce(sum(IF(content = 0, file_size_in_bytes, 0)), 0) AS bytes
                FROM lakehouse.{schema}."{name}$files"
            )
            SELECT * FROM files CROSS JOIN growth
        ''', max_rows=1)
        return Inventory(*snapshot, **stats) if _snapshot(reader, table) == snapshot else None
    except TrinoTableMissing:
        return None


def _offline_active(root: Path) -> bool:
    for path in (root / OFFLINE_ROOT).glob("*.lock"):
        try:
            with path.open("rb") as lock:
                fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def _available_mib() -> int:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) // 1024
    return 0


def _reader_client() -> httpx.Client:
    return httpx.Client(base_url=os.getenv("DASHBOARD_TRINO_URL", "http://trino:8080"),
                        headers={"X-Trino-User": "weather-maintenance"})


def inspect(settings: LakehouseSettings, run_id: str, conf: dict, *, scheduled: bool) -> dict:
    policy = load_policy(settings.project_root)
    request = MaintenanceRequest.model_validate({"mode": policy.scheduled_mode} if scheduled else conf)
    now = datetime.now(UTC)
    run_key = sha256(run_id.encode()).hexdigest()[:32]
    store = PyArrowS3ObjectStore.from_settings(settings)
    observations = []
    candidates = []
    with _reader_client() as client:
        reader = TrinoReader(client, query_timeout=25)
        for table in dict.fromkeys(request.tables):
            pending = []
            table_operations = operations(table, policy, scheduled=scheduled)
            bronze_pilot = table == BRONZE_TABLE and request.bronze_scope is not None
            if bronze_pilot:
                table_operations = ("parquet",)
            for operation in table_operations or ("observe",):
                marker = f"{PREFIX}/state/{request.mode}/{table}/{operation}.json"
                state = _read_json(store, marker)
                if scheduled and not due(state, now):
                    observations.append({"table": table, "operation": operation, "reason": "not_due"})
                else:
                    pending.append((operation, marker, state))
            if not pending:
                continue
            metrics = read_inventory(reader, table)
            for operation, marker, state in pending:
                reason = ("empty_missing_or_changed_snapshot" if metrics is None else
                          "measure_only" if operation == "observe" else
                          decision(operation, metrics, policy, now, minimum_small_files=(
                              BRONZE_MINIMUM if bronze_pilot else META_MINIMUM
                          )))
                document = None
                if metrics is not None:
                    document = {**asdict(metrics), "committed_at": metrics.committed_at.isoformat(),
                                "files_per_1000_added_rows": round(
                                    1000 * metrics.files_added_24h / metrics.records_added_24h, 2
                                ) if metrics.records_added_24h else None}
                entry = {"table": table, "operation": operation, "reason": reason, "inventory": document}
                observations.append(entry)
                if reason == "eligible" and request.mode == "apply":
                    candidates.append({"table": table, "operation": operation, "state": marker,
                                       "snapshot": metrics.snapshot, "run_key": run_key,
                                       "small_files": metrics.small_files,
                                       "scope": request.bronze_scope.model_dump() if bronze_pilot else None,
                                       "cutoff": cutoff_text(now)})
                elif scheduled and (request.mode == "inspect" or reason in {
                    "below_threshold", "measure_only", "delete_files_present",
                }):
                    _write_json(store, marker, {**state, "last_evaluated_at": now.isoformat()})
    summary = {"mode": request.mode, "run_key": run_key, "observations": observations}
    _write_json(store, f"{PREFIX}/{run_key}/inspection.json", summary)
    candidate = max(candidates, key=lambda item: (
        item["operation"] == "parquet", item["small_files"],
    ), default=None)
    return {"summary": summary, "candidate": candidate}


def apply(settings: LakehouseSettings, candidate: dict) -> dict:
    store = PyArrowS3ObjectStore.from_settings(settings)
    policy = load_policy(settings.project_root)
    table = candidate["table"]
    operation = candidate["operation"]
    key = f"{PREFIX}/{candidate['run_key']}/{table}.json"
    report = _read_json(store, key)
    if report:
        _record_state(store, candidate["state"], report)
        return report
    reason = None
    if _offline_active(settings.project_root):
        reason = "offline_backfill_active"
    elif _available_mib() < policy.minimum_available_mib:
        reason = "low_memory"
    else:
        with _reader_client() as client:
            snapshot = _snapshot(TrinoReader(client), table)
        if snapshot is None or snapshot[0] != candidate["snapshot"]:
            reason = "snapshot_changed"
        elif datetime.now(UTC) - snapshot[1] < timedelta(minutes=policy.writer_quiet_minutes):
            reason = "writer_busy"
    if reason:
        report = {"table": table, "operation": operation, "status": "deferred", "reason": reason}
        _write_json(store, key, report)
        return report
    pin = PinnedSnapshot(table, candidate["snapshot"])
    run_key = candidate["run_key"]
    signature = sha256(f"{run_key}:{pin}:{operation}".encode()).hexdigest()
    arguments = (operation, candidate["cutoff"])
    if candidate.get("scope"):
        arguments += (json.dumps(candidate["scope"], sort_keys=True),)
    request = SparkApplicationRequest(
        application_id=f"weather-maintenance-{run_key}", pipeline_run_id=run_key, pipeline=PIPELINE,
        entrypoint="flashflood_data.pipelines.weather_maintenance.spark_job", snapshots=(pin,),
        build_signature=signature, output_manifest_uri=f"s3://{key}",
        arguments=arguments,
    )
    endpoint = os.getenv("WEATHER_MAINTENANCE_SPARK_URL", "http://spark-maintenance-gateway:8090")
    result = SparkGatewaySubmitter(endpoint, timeout_seconds=320).submit(request)
    # Read the receipt even if the HTTP reply was lost after Spark finished the commit.
    report = _read_json(store, key)
    if not report:
        with _reader_client() as client:
            after = _snapshot(TrinoReader(client), table)
        reason = "commit_outcome_unknown" if after and after[0] != pin.snapshot_id else (
            result.error_code or "missing_receipt"
        )
        report = {"table": table, "operation": operation, "status": "failed", "reason": reason,
                  "snapshot_before": pin.snapshot_id, "snapshot_after": after[0] if after else None}
        _write_json(store, f"{PREFIX}/{run_key}/{table}.failure.json", report)
    _record_state(store, candidate["state"], report)
    return report


def _record_state(store, marker: str, report: dict) -> None:
    if report["status"] in {"applied", "skipped"} or report.get("reason") in {
        "cold_files_unverified", "bronze_scope_unverified",
    }:
        state = _read_json(store, marker)
        field = "last_applied_at" if report["status"] == "applied" else "last_evaluated_at"
        stamp = report["finished_at"]
        if not state.get(field) or datetime.fromisoformat(stamp) > datetime.fromisoformat(state[field]):
            _write_json(store, marker, {**state, field: stamp})
