"""Archive an already published Tomorrow.io Kafka receipt into Bronze and Meta."""

import json
import os
import re
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from time import monotonic

from pydantic import BaseModel, ConfigDict, Field

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.live.tomorrow_normalize import (
    MAX_PAYLOAD_BYTES,
    TOPIC,
    RejectedReceipt,
    normalize_receipt,
)
from flashflood_data.pipelines.tomorrow_archive.audit import sync_poll_audit
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

JOB = "tomorrow_forecast_archive"
KEY = ("location_id", "forecast_revision_id", "valid_start")


class ArchiveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    partition: int = Field(ge=0, strict=True)
    offset: int = Field(ge=0, strict=True)
    scope_id: str = Field(default="sonla-pilot", min_length=1)
    event_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{64}$")
    smoke_namespace: str | None = Field(default=None, pattern=r"^smoke_[a-z0-9_]+$")


class ArchiveBatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: str = Field(default="batch", pattern=r"^batch$")
    scope_id: str = Field(default="sonla-pilot", min_length=1, max_length=128)
    max_receipts: int = Field(default=20, ge=1, le=100)
    smoke_namespace: str | None = Field(default=None, pattern=r"^smoke_[a-z0-9_]+$")


def read_kafka_receipt(request: ArchiveRequest, bootstrap_servers: str) -> dict:
    """Read exactly one retained Kafka offset without committing consumer offsets."""
    from kafka import KafkaConsumer, TopicPartition

    partition = TopicPartition(TOPIC, request.partition)
    with KafkaConsumer(
        bootstrap_servers=bootstrap_servers, group_id=None, enable_auto_commit=False,
        auto_offset_reset="none", max_poll_records=1,
    ) as consumer:
        consumer.assign([partition])
        consumer.seek(partition, request.offset)
        deadline = monotonic() + 15
        while monotonic() < deadline:
            for records in consumer.poll(timeout_ms=750).values():
                for record in records:
                    if record.offset != request.offset or record.value is None:
                        raise ValueError("requested Kafka receipt is missing")
                    event = json.loads(record.value)
                    if not isinstance(event, dict) or event.get("scope_id") != request.scope_id:
                        raise ValueError("Kafka receipt does not match the requested scope")
                    if request.event_id is not None and event.get("event_id") != request.event_id:
                        raise ValueError("Kafka receipt does not match the requested event ID")
                    return event
    raise TimeoutError("timed out reading the requested Kafka receipt")


def archive_receipt(event, *, store, raw_store, bucket, orchestrator_run_id, smoke_namespace=None):
    """Verify the immutable Raw object and commit one replayable Bronze revision."""
    from flashflood_data.shared.contracts import SourceObjectRow

    if smoke_namespace and not re.fullmatch(r"smoke_[a-z0-9_]+", smoke_namespace):
        raise ValueError("invalid smoke namespace")
    meta_ns = smoke_namespace or "meta"
    bronze = (smoke_namespace or "bronze", "tomorrow_1min_forecast")
    table_name = ".".join(bronze)
    meta = MetaRecorder(store, meta_ns)
    identity = json.dumps([orchestrator_run_id, event.get("event_id")], separators=(",", ":"))
    run_id = f"tomorrow-archive-{sha256(identity.encode()).hexdigest()}"
    start = datetime.now(UTC)
    run = {
        "pipeline_run_id": run_id, "orchestrator_run_id": orchestrator_run_id,
        "job_name": JOB, "config_hash": sha256(b"tomorrow-archive-v1").hexdigest(),
        "started_at": start, "status": "running", "retry_count": 0,
        "published_at": None, "input_row_count": 1,
    }
    meta.record_run(run)

    def read_raw(uri):
        key = uri.removeprefix("s3://")
        if raw_store.size(key) > MAX_PAYLOAD_BYTES:
            raise RejectedReceipt("raw object exceeds archive size limit")
        return raw_store.read(key)

    try:
        forecast = normalize_receipt(event, bucket=bucket, read_raw=read_raw)["forecast"]
        try:
            manifest = json.loads(read_raw(event["manifest_uri"]))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise RejectedReceipt("invalid Raw manifest JSON") from exc
        if manifest != event:
            raise RejectedReceipt("Kafka receipt differs from the committed Raw manifest")
        retrieved = datetime.fromisoformat(event["retrieved_at"]).astimezone(UTC)
        inventory = SourceObjectInventory(store.catalog, (meta_ns, "source_objects"))
        inventory.register_many([SourceObjectRow(
            object_id=event["object_id"], asset_id=event["asset_id"],
            source_id="tomorrow_io", source_version="v4", product=event["product"],
            source_type="dynamic", object_uri=event["payload_uri"], manifest_uri=event["manifest_uri"],
            media_type="application/json", size_bytes=event["size_bytes"], checksum=event["sha256"],
            source_uri="https://api.tomorrow.io/v4/timelines", retrieved_at=retrieved,
            first_seen_at=retrieved, ingest_run_id=run_id,
            selection_json=json.dumps({field: event[field] for field in (
                "location_id", "scope_id", "latitude", "longitude",
            )}, sort_keys=True),
        )])
        rows = [{
            key: datetime.fromisoformat(value) if key in {"valid_start", "valid_end", "retrieved_at"}
            else value for key, value in row.items()
        } for row in forecast]
        existing = store.get_keyed_rows(bronze, {
            "location_id": event["location_id"], "forecast_revision_id": event["forecast_revision_id"],
        })
        # A different scope may reference equivalent bytes. Keep the first Bronze provenance.
        origins = {row["valid_start"]: row for row in existing}
        for row in rows:
            previous = origins.get(row["valid_start"])
            if previous:
                for field in ("object_id", "retrieved_at"):
                    row[field] = previous[field]
        snapshot = store.upsert_keyed_rows(bronze, KEY, rows)
        checked = datetime.now(UTC)
        missing = sum(row["rain_rate_mm_h"] is None for row in rows)
        meta.record_quality(
            pipeline_run_id=run_id, dataset_id=table_name, rule_id="rain_intensity_coverage",
            severity="warning", status="failed" if missing else "passed",
            checked_at=checked, failed_row_count=missing, snapshot_table=table_name,
            snapshot_id=snapshot,
        )
        meta.record_snapshot_ref(
            pipeline_run_id=run_id, table_name=table_name, iceberg_snapshot_id=snapshot,
            role="output", quality_status="warning" if missing else "passed", created_at=checked,
        )
        meta.record_lineage(
            pipeline_run_id=run_id, input_object_id=event["object_id"],
            output_table=table_name, output_snapshot_id=snapshot,
            transform_role="parse", mapping_version=None, created_at=checked,
        )
        run.update(status="succeeded_with_warning" if missing else "succeeded",
                   finished_at=checked, published_at=checked, output_row_count=len(rows))
    except (OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        run.update(status="failed", finished_at=datetime.now(UTC), error_code=type(exc).__name__)
        meta.record_run(run)
        raise
    meta.record_run(run)
    return {"event_id": event["event_id"], "object_id": event["object_id"],
            "pipeline_run_id": run_id, "bronze_table": table_name,
            "bronze_snapshot_id": snapshot, "rows": len(rows)}


def run_archive(request: ArchiveRequest, orchestrator_run_id: str) -> dict:
    event = read_kafka_receipt(request, os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"))
    settings = LakehouseSettings()
    return archive_receipt(
        event, store=IcebergTableStore(load_polaris_catalog(settings)),
        raw_store=PyArrowS3ObjectStore.from_settings(settings), bucket=settings.raw_bucket,
        orchestrator_run_id=orchestrator_run_id, smoke_namespace=request.smoke_namespace,
    )


def _reject_record(store, request, run_id, partition, record, reason):
    namespace = request.smoke_namespace or "quarantine"
    identity = f"{request.scope_id}:{TOPIC}:{partition.partition}:{record.offset}"
    fingerprint = sha256(identity.encode()).hexdigest()
    store.upsert_quarantine_rows((namespace, "rejected_objects"), ("rejection_id",), [{
        "rejection_id": fingerprint,
        "pipeline_run_id": run_id,
        "layer": "bronze",
        "target_dataset_id": "bronze.tomorrow_1min_forecast",
        "source_id": "tomorrow_io",
        "scope_key": request.scope_id,
        "quality_policy_id": "tomorrow_receipt_v1",
        "rule_id": "receipt_validation",
        "rule_version": "v1",
        "reason_code": "invalid_receipt",
        "detail_json": json.dumps({"reason": reason, "partition": partition.partition,
                                   "offset": record.offset}),
        "evidence_uri": f"kafka://{TOPIC}/{partition.partition}/{record.offset}",
        "rejected_at": datetime.now(UTC),
    }])


def archive_batch(consumer, request, *, store, raw_store, bucket, orchestrator_run_id):
    """Acknowledge the fetched offsets only after all corresponding writes succeed."""
    from kafka.structs import OffsetAndMetadata

    counts = {"archived": 0, "rejected": 0, "ignored": 0, "rows": 0}
    offsets = {}
    # A fresh scheduled consumer can use its first poll to join the group.
    # Give it a bounded window to fetch after assignment before reporting no data.
    for _ in range(3):
        batch = consumer.poll(timeout_ms=5000, max_records=request.max_receipts)
        if batch:
            break
    for partition, records in batch.items():
        for record in records:
            try:
                try:
                    event = json.loads(record.value) if record.value is not None else None
                except (UnicodeError, json.JSONDecodeError) as exc:
                    raise RejectedReceipt("invalid Kafka JSON") from exc
                if not isinstance(event, dict):
                    raise RejectedReceipt("Kafka receipt must be a JSON object")
                if event.get("source_id") not in (None, "tomorrow_io") or (
                    event.get("scope_id") not in (None, request.scope_id)
                ):
                    counts["ignored"] += 1
                else:
                    result = archive_receipt(
                        event, store=store, raw_store=raw_store, bucket=bucket,
                        orchestrator_run_id=orchestrator_run_id,
                        smoke_namespace=request.smoke_namespace,
                    )
                    counts["archived"] += 1
                    counts["rows"] += result["rows"]
            except RejectedReceipt as exc:
                _reject_record(store, request, orchestrator_run_id, partition, record, str(exc))
                counts["rejected"] += 1
            offsets[partition] = OffsetAndMetadata(record.offset + 1, "", -1)
    if offsets:
        consumer.commit(offsets=offsets)
    return {**counts, "next_offsets": {str(key.partition): value.offset
                                      for key, value in offsets.items()}}


def run_archive_batch(request: ArchiveBatchRequest, orchestrator_run_id: str) -> dict:
    from kafka import KafkaConsumer

    identity = json.dumps([request.scope_id, request.smoke_namespace], separators=(",", ":"))
    group_id = f"tomorrow-archive-{sha256(identity.encode()).hexdigest()[:24]}"
    settings = LakehouseSettings()
    store = IcebergTableStore(load_polaris_catalog(settings))
    configured_ledger = os.getenv("TOMORROW_PILOT_LEDGER")
    ledger = Path(configured_ledger) if configured_ledger else None
    if ledger is None and request.smoke_namespace is None:
        shared_ledger = settings.staging_root / "tomorrow-pilot" / "controller.sqlite"
        if shared_ledger.is_file():
            ledger = shared_ledger
    audit_count = sync_poll_audit(
        ledger, store, namespace=request.smoke_namespace or "meta", now=datetime.now(UTC),
    ) if ledger else 0
    with KafkaConsumer(
        TOPIC, bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        group_id=group_id, enable_auto_commit=False, auto_offset_reset="earliest",
        max_poll_interval_ms=1800000,
    ) as consumer:
        result = archive_batch(
            consumer, request, store=store,
            raw_store=PyArrowS3ObjectStore.from_settings(settings), bucket=settings.raw_bucket,
            orchestrator_run_id=orchestrator_run_id,
        )
    return {**result, "consumer_group": group_id, "audited_polls": audit_count}
