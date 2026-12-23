from datetime import UTC, datetime, timedelta
from pathlib import Path

from flashflood_data.pipelines.weather_ingest.changes import (
    WeatherChangeStore,
    make_bronze_changes,
)


class MemoryObjects:
    def __init__(self):
        self.files = {}

    def exists(self, key):
        return key in self.files

    def read(self, key):
        return self.files[key]

    def upload(self, path: Path, key, _metadata):
        self.files[key] = path.read_bytes()

    def delete(self, key):
        self.files.pop(key, None)

    def list_files(self, prefix):
        return sorted(key for key in self.files if key.startswith(prefix + "/"))


def _row(end):
    return {
        "source_id": "gsmap", "source_product": "gauge_now_v8",
        "source_grid_version": "g1", "spatial_scope_id": "sonla",
        "source_cycle_id": "20261202T0200Z", "model_run_time": None,
        "object_id": "a", "valid_time": end, "window_end": end,
        "window_start": end - timedelta(hours=1),
        "variable": "precipitation", "vertical_level": "surface",
        "available_at": end + timedelta(minutes=2),
    }


def test_bronze_change_is_durable_and_duplicate_events_do_not_requeue():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    store = WeatherChangeStore(MemoryObjects())
    result = {
        "snapshot_id": 137, "pipeline_run_id": "old-run",
        "status": "succeeded", "object_ids": ["a"],
    }
    (change,) = make_bronze_changes(result, [_row(end)], end + timedelta(minutes=3))
    assert store.publish(change) == change.change_id
    assert store.publish(change) == change.change_id
    retry = change.model_copy(update={"bronze_pipeline_run_id": "retried-run"})
    assert store.publish(retry) == change.change_id
    assert store.pending() == (change,)

    store.acknowledge(change, silver_snapshot_id=234)
    assert store.pending() == ()
    assert store.publish(change) is None


def test_receipt_replays_the_silver_event_only_for_its_original_run():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    store = WeatherChangeStore(MemoryObjects())
    result = {
        "snapshot_id": 137, "pipeline_run_id": "bronze-run",
        "status": "succeeded", "object_ids": ["a"],
    }
    (change,) = make_bronze_changes(result, [_row(end)], end)
    store.publish(change)
    payload = {"silver_snapshot_id": 98, "valid_times": ["2026-12-02T03:00:00Z"]}
    store.acknowledge(
        change, silver_snapshot_id=98, orchestrator_run_id="silver-run", event=payload,
    )

    assert store.replay_event(change.change_id, orchestrator_run_id="silver-run") == payload
    assert store.replay_event(change.change_id, orchestrator_run_id="duplicate-run") is None


def test_direct_backfill_queue_does_not_feed_the_airflow_consumer():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    objects = MemoryObjects()
    airflow = WeatherChangeStore(objects)
    direct = WeatherChangeStore(objects, direct_backfill=True)
    result = {
        "snapshot_id": 137, "pipeline_run_id": "bronze-run",
        "status": "succeeded", "object_ids": ["a"],
    }
    (change,) = make_bronze_changes(result, [_row(end)], end)
    assert direct.publish(change) == change.change_id
    assert airflow.pending() == ()
    assert direct.pending() == (change,)

    direct.acknowledge(change, silver_snapshot_id=234)
    assert direct.pending() == ()
    assert airflow.publish(change) is None


def test_direct_recovery_reuses_original_manifest_provenance():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    objects = MemoryObjects()
    airflow = WeatherChangeStore(objects)
    direct = WeatherChangeStore(objects, direct_backfill=True)
    result = {
        "snapshot_id": 137, "pipeline_run_id": "bronze-run",
        "status": "succeeded", "object_ids": ["a"],
    }
    (original,) = make_bronze_changes(result, [_row(end)], end)
    airflow.publish(original)

    recovered = original.model_copy(update={"bronze_pipeline_run_id": "direct-recovery"})
    assert direct.publish(recovered) == original.change_id
    assert direct.pending() == (original,)


def test_blocked_or_empty_batch_does_not_produce_change():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    result = {"snapshot_id": 137, "pipeline_run_id": "bad-run", "object_ids": ["a"]}
    assert make_bronze_changes({**result, "status": "failed_data_quality"}, [_row(end)], end) == ()
    assert make_bronze_changes({**result, "status": "succeeded"}, [], end) == ()


def test_large_bronze_publish_creates_independently_bounded_changes():
    end = datetime(2026, 12, 2, 3, tzinfo=UTC)
    result = {
        "snapshot_id": 137, "pipeline_run_id": "large-run",
        "status": "succeeded", "object_ids": ["a"],
    }
    rows = [_row(end + timedelta(minutes=30 * index)) for index in range(170)]
    changes = make_bronze_changes(result, rows, end)
    assert [len(change.groups) for change in changes] == [160, 10]
    assert changes == make_bronze_changes(result, reversed(rows), end)
