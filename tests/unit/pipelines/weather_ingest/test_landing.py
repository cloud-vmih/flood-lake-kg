import json
import logging
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.live.grid_receipts import (
    InvalidGridReceipt,
    load_event_receipt,
    load_receipt,
    receipt_key,
    restore_scoped,
    stage_receipt,
)
from flashflood_data.pipelines.static_landing.models import RegisteredBatch
from flashflood_data.pipelines.weather_ingest.landing import WeatherLandingService
from flashflood_data.pipelines.weather_ingest.lifecycle import ObjectLifecycleStore
from flashflood_data.pipelines.weather_ingest.models import (
    PlannedWeatherObject,
    ScopedWeatherObject,
    WeatherWindow,
)
from flashflood_data.pipelines.weather_ingest.runtime import _matches_planned_object
from flashflood_data.storage.object_store import ObjectConflict, ObjectPublisher


class MemoryObjectStore:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def exists(self, key: str) -> bool:
        return key in self.data

    def size(self, key: str) -> int:
        return len(self.data[key])

    def sha256(self, key: str) -> str:
        from hashlib import sha256

        return sha256(self.data[key]).hexdigest()

    def read(self, key: str) -> bytes:
        return self.data[key]

    def upload(self, path: Path, key: str, metadata: Mapping[str, str]) -> None:
        self.data[key] = path.read_bytes()

    def copy(self, source_key: str, destination_key: str) -> None:
        self.data[destination_key] = self.data[source_key]

    def delete(self, key: str) -> None:
        self.data.pop(key, None)


class MemoryInventory:
    def __init__(self) -> None:
        self.rows = {}
        self.register_calls = 0

    def register_many(self, rows):
        self.register_calls += 1
        reused = 0
        for row in rows:
            if row.object_id in self.rows:
                reused += 1
            self.rows[row.object_id] = row
        return RegisteredBatch(
            source_id=rows[0].source_id,
            run_id=rows[0].ingest_run_id,
            object_ids=tuple(row.object_id for row in rows),
            snapshot_id=9,
            reused=reused,
        )


class MemoryMeta:
    def __init__(self) -> None:
        self.attempts = []
        self.batch_calls = 0

    def record_attempt(self, **values):
        self.attempts.append(values)
        return 1

    def record_attempts(self, rows):
        self.batch_calls += 1
        self.attempts.extend(rows)
        return 1


class MemoryLifecycleBackend:
    def __init__(self) -> None:
        self.rows = {}
        self.batch_upserts = 0

    def get_meta_row(self, identifier, key):
        assert identifier == ("meta", "object_lifecycle")
        return self.rows.get(key["object_id"])

    def get_meta_rows(self, identifier, key_field, values):
        assert identifier == ("meta", "object_lifecycle")
        assert key_field == "object_id"
        return [self.rows[value] for value in values if value in self.rows]

    def get_keyed_rows(self, identifier, key):
        assert identifier == ("meta", "object_lifecycle")
        return [
            row
            for row in self.rows.values()
            if all(row[name] == value for name, value in key.items())
        ]

    def upsert_meta_row(self, identifier, key_fields, row):
        assert identifier == ("meta", "object_lifecycle")
        assert key_fields == ("object_id",)
        self.rows[row["object_id"]] = dict(row)
        return 13

    def upsert_meta_rows(self, identifier, key_fields, rows):
        assert identifier == ("meta", "object_lifecycle")
        assert key_fields == ("object_id",)
        self.batch_upserts += 1
        for row in rows:
            self.rows[row["object_id"]] = dict(row)
        return 13


def _scoped(tmp_path: Path, payload: bytes = b"weather", hour: int = 0) -> ScopedWeatherObject:
    from hashlib import sha256

    path = tmp_path / f"rain-{hour:02d}.json"
    path.write_bytes(payload)
    start = datetime(2026, 9, 1, hour, tzinfo=UTC)
    planned = PlannedWeatherObject(
        source_id="rain_source",
        source_version="v1",
        spatial_scope_id="sonla-l12-h1-deadbeef",
        stream_id="hourly",
        product="rain",
        asset_id=f"hourly-20260901T{hour:02d}00Z",
        window=WeatherWindow(start=start, end=start + timedelta(hours=1)),
        variables=("precipitation",),
        request_fingerprint="f" * 64,
        source_cycle_id="20260901T0000Z",
    )
    return ScopedWeatherObject(
        planned=planned,
        path=path,
        filename=path.name,
        media_type="application/json",
        source_uri="https://example.test/rain.json",
        retrieved_at=start.replace(hour=2),
        available_at=start.replace(hour=1),
        provider_metadata={"provider": "fixture"},
        spatial_scope_id="sonla-l12-h1-deadbeef",
        source_grid_version="grid-v1",
        cell_indices=(101, 102),
        provider_payload_checksum="a" * 64,
        provider_payload_size_bytes=10_000,
        scoped_payload_checksum=sha256(payload).hexdigest(),
        scoped_payload_size_bytes=len(payload),
    )


def _service(object_store, inventory, meta, lifecycle_backend, retention_class="durable"):
    return WeatherLandingService(
        publisher=ObjectPublisher(object_store, "raw"),
        inventory=inventory,
        meta=meta,
        lifecycle=ObjectLifecycleStore(lifecycle_backend),
        retention_class=retention_class,
        license_id="provider-terms",
    )


def test_grid_receipt_handoff_reuses_canonical_raw_object_and_checks_checksum(tmp_path):
    class DownloadStore(MemoryObjectStore):
        def download(self, key, path):
            path.write_bytes(self.data[key])

    store = DownloadStore()
    inventory = MemoryInventory()
    service = _service(store, inventory, MemoryMeta(), MemoryLifecycleBackend())
    runtime = SimpleNamespace(
        object_store=store, landing_service=lambda: service, settings=SimpleNamespace(raw_bucket="raw"),
        config=SimpleNamespace(source_id="pdir_now", source_version="v1",
                               streams=[SimpleNamespace(product="pdir_now_hourly")]),
    )
    before = _scoped(tmp_path)
    planned = before.planned.model_copy(update={"product": "pdir_now_hourly", "source_id": "pdir_now"})
    scoped = before.model_copy(update={"planned": planned})
    receipt = stage_receipt(runtime, "pdir_now", scoped, "collector-one")
    duplicate = stage_receipt(runtime, "pdir_now", scoped, "collector-two")
    assert duplicate.event() == receipt.event()
    assert inventory.rows == {}

    restored = restore_scoped(runtime, load_receipt(runtime, receipt.uri), tmp_path / "archive")
    (landed,) = service.publish_many([restored], run_id="airflow")
    assert landed.reused and landed.object_id == receipt.row.object_id
    assert len(inventory.rows) == 1

    with pytest.raises(InvalidGridReceipt, match="differs from its durable receipt"):
        load_event_receipt(runtime, {**receipt.event(), "scope_id": "different-scope"})

    store.data[receipt.row.object_uri.removeprefix("s3://")] = b"modified"
    with pytest.raises(InvalidGridReceipt, match="checksum or size"):
        restore_scoped(runtime, receipt, tmp_path / "corrupt")

    key = receipt_key(receipt.uri)
    store.data[key] = b"{broken"
    with pytest.raises(InvalidGridReceipt, match="invalid stored grid receipt"):
        load_receipt(runtime, receipt.uri)

    store.data[key] = json.dumps({**receipt.model_dump(mode="json"), "scoped": {}}).encode()
    with pytest.raises(InvalidGridReceipt, match="invalid stored grid receipt"):
        load_receipt(runtime, receipt.uri)

    del store.data[key]
    with pytest.raises(KeyError):
        load_receipt(runtime, receipt.uri)


def test_grid_receipt_recreated_after_raw_stage_keeps_original_availability(tmp_path):
    store = MemoryObjectStore()
    service = _service(store, MemoryInventory(), MemoryMeta(), MemoryLifecycleBackend())
    runtime = SimpleNamespace(
        object_store=store, landing_service=lambda: service, settings=SimpleNamespace(raw_bucket="raw"),
        config=SimpleNamespace(source_id="gsmap", source_version="v1",
                               streams=[SimpleNamespace(product="gauge_now_v8")]),
    )
    fixture = _scoped(tmp_path)
    planned = fixture.planned.model_copy(update={"product": "gauge_now_v8", "source_id": "gsmap"})
    scoped = fixture.model_copy(update={"planned": planned})
    original = service.stage_live_object(scoped, run_id="stop-before-receipt")
    retry = scoped.model_copy(update={
        "available_at": scoped.available_at + timedelta(hours=1),
        "retrieved_at": scoped.retrieved_at + timedelta(hours=1),
    })

    receipt = stage_receipt(runtime, "gsmap_now", retry, "recover-receipt")

    assert receipt.row.object_id == original.object_id
    assert receipt.row.retrieved_at == original.retrieved_at
    assert receipt.row.available_at == original.available_at


def test_publish_registers_dynamic_raw_payload_and_credential_free_manifest(tmp_path: Path) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    meta = MemoryMeta()
    lifecycle = MemoryLifecycleBackend()
    service = _service(object_store, inventory, meta, lifecycle)

    scoped = _scoped(tmp_path)
    result = service.publish_and_register(scoped, run_id="run-1")

    assert result.status == "available"
    assert result.snapshot_id == 9
    row = inventory.rows[result.object_id]
    assert row.source_type == "dynamic"
    assert row.product == "rain"
    assert row.valid_time == "2026-09-01T00:00:00Z"
    assert row.object_uri.startswith("s3://raw/weather/rain_source/rain/")
    manifest_key = row.manifest_uri.removeprefix("s3://")
    manifest = json.loads(object_store.data[manifest_key])
    assert manifest["request_fingerprint"] == "f" * 64
    assert manifest["selection"]["spatial_scope_id"] == "sonla-l12-h1-deadbeef"
    assert manifest["selection"]["cell_count"] == 2
    assert manifest["provider_metadata"]["provider_payload_checksum"] == "a" * 64
    assert "password" not in json.dumps(manifest).lower()
    assert meta.attempts[-1]["status"] == "succeeded"
    # Airflow removes the run staging directory only after all mapped batches finish.
    assert scoped.path.exists()
    assert lifecycle.rows[result.object_id]["retention_class"] == "durable"
    assert lifecycle.rows[result.object_id]["expires_at"] is None


def test_rerun_reuses_identical_raw_object_without_duplicate_inventory(tmp_path: Path) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    lifecycle = MemoryLifecycleBackend()
    service = _service(object_store, inventory, MemoryMeta(), lifecycle)

    first = service.publish_and_register(_scoped(tmp_path), run_id="run-1")
    second = service.publish_and_register(_scoped(tmp_path), run_id="run-2")

    assert first.object_id == second.object_id
    assert second.reused is True
    assert len(inventory.rows) == 1
    assert len(lifecycle.rows) == 1


def test_rechecking_an_expired_pdir_revision_keeps_raw_deleted(tmp_path: Path) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    lifecycle = MemoryLifecycleBackend()
    service = _service(object_store, inventory, MemoryMeta(), lifecycle, "transient_7d")
    scoped = _scoped(tmp_path)
    scoped = scoped.model_copy(update={
        "planned": scoped.planned.model_copy(update={"source_id": "pdir_now"}),
    })
    first = service.publish_and_register(scoped, run_id="run-1")
    raw_key = first.object_uri.removeprefix("s3://")
    lifecycle.rows[first.object_id]["storage_status"] = "expired"
    del object_store.data[raw_key]

    second = service.publish_and_register(scoped, run_id="run-2")

    assert second.object_id == first.object_id
    assert second.reused
    assert raw_key not in object_store.data


def test_gsmap_rate_label_reuses_legacy_raw_manifest_and_inventory(tmp_path: Path) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    service = _service(object_store, inventory, MemoryMeta(), MemoryLifecycleBackend())
    base = _scoped(tmp_path)
    legacy = base.model_copy(
        update={
            "planned": base.planned.model_copy(
                update={
                    "source_id": "gsmap",
                    "options": {"value_kind": "preceding_hour_sum", "aoi_bounds": [102, 20, 104, 22]},
                    "request_fingerprint": "a" * 64,
                }
            )
        }
    )
    current = legacy.model_copy(
        update={
            "planned": legacy.planned.model_copy(
                update={
                    "options": {"value_kind": "rate", "aoi_bounds": [102, 20, 104, 22]},
                    "request_fingerprint": "b" * 64,
                }
            )
        }
    )

    first = service.publish_and_register(legacy, run_id="run-legacy")
    first_row = inventory.rows[first.object_id]
    first_manifest = object_store.data[first_row.manifest_uri.removeprefix("s3://")]
    assert _matches_planned_object(first_row, current.planned)
    assert not _matches_planned_object(
        first_row,
        current.planned.model_copy(
            update={"options": {"value_kind": "rate", "aoi_bounds": [102, 20, 105, 22]}}
        ),
    )

    second = service.publish_and_register(current, run_id="run-current")

    assert second.object_id == first.object_id
    assert second.reused is True
    assert len(inventory.rows) == 1
    assert object_store.data[first_row.manifest_uri.removeprefix("s3://")] == first_manifest
    changed_scope = current.model_copy(
        update={
            "planned": current.planned.model_copy(
                update={"options": {"value_kind": "rate", "aoi_bounds": [102, 20, 105, 22]}}
            )
        }
    )
    with pytest.raises(ObjectConflict, match="immutable weather manifest conflict"):
        service.publish_and_register(changed_scope, run_id="run-changed-scope")


def test_publish_many_commits_one_inventory_lifecycle_and_attempt_batch(
    tmp_path: Path,
) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    meta = MemoryMeta()
    lifecycle = MemoryLifecycleBackend()
    service = _service(object_store, inventory, meta, lifecycle)

    results = service.publish_many(
        [_scoped(tmp_path, b"hour-0", 0), _scoped(tmp_path, b"hour-1", 1)],
        run_id="run-batch",
        attempt_no=1,
    )

    assert len(results) == 2
    assert inventory.register_calls == 1
    assert lifecycle.batch_upserts == 1
    assert meta.batch_calls == 1
    assert [row["status"] for row in meta.attempts] == ["succeeded", "succeeded"]


def test_publish_many_logs_separate_raw_and_meta_phase_durations(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    service = _service(
        MemoryObjectStore(), MemoryInventory(), MemoryMeta(), MemoryLifecycleBackend()
    )

    with caplog.at_level(logging.INFO):
        service.publish_many([_scoped(tmp_path, b"hour-0", 0)], run_id="timed-run")

    event = next(
        record.message
        for record in caplog.records
        if record.message.startswith("weather_raw_publish_timings ")
    )
    metrics = json.loads(event.split("metrics_json=", 1)[1])
    assert metrics["object_count"] == 1
    assert set(metrics["phase_seconds"]) == {
        "prepare_objects",
        "inventory_commit",
        "lifecycle_commit",
        "attempts_commit",
    }
    assert all(seconds >= 0 for seconds in metrics["phase_seconds"].values())


def test_revised_payload_gets_a_new_immutable_object(tmp_path: Path) -> None:
    object_store = MemoryObjectStore()
    inventory = MemoryInventory()
    service = _service(object_store, inventory, MemoryMeta(), MemoryLifecycleBackend())

    first = service.publish_and_register(_scoped(tmp_path, b"old"), run_id="run-1")
    second = service.publish_and_register(_scoped(tmp_path, b"revised"), run_id="run-2")

    assert first.object_id != second.object_id
    assert len(inventory.rows) == 2


def test_staging_read_failure_is_audited(tmp_path: Path) -> None:
    meta = MemoryMeta()
    service = _service(
        MemoryObjectStore(),
        MemoryInventory(),
        meta,
        MemoryLifecycleBackend(),
    )
    scoped = _scoped(tmp_path)
    scoped.path.unlink()

    with pytest.raises(FileNotFoundError):
        service.publish_and_register(scoped, run_id="run-1", attempt_no=2)

    assert meta.attempts[-1]["status"] == "failed"
    assert meta.attempts[-1]["attempt_no"] == 2


def test_now_publication_registers_seven_day_lifecycle(tmp_path: Path) -> None:
    lifecycle = MemoryLifecycleBackend()
    service = _service(
        MemoryObjectStore(),
        MemoryInventory(),
        MemoryMeta(),
        lifecycle,
        retention_class="transient_7d",
    )
    scoped = _scoped(tmp_path)

    published = service.publish_and_register(scoped, run_id="run-1")

    row = lifecycle.rows[published.object_id]
    assert row["expires_at"] == scoped.retrieved_at.replace(day=8)
    assert row["storage_status"] == "available"
