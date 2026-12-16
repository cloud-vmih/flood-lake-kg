from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.planner import batch_documents
from flashflood_data.pipelines.weather_maintenance import runtime
from flashflood_data.pipelines.weather_maintenance.planning import (
    Inventory,
    MaintenanceRequest,
    checked_cutoff,
    decision,
    due,
    load_policy,
    operations,
)

NOW = datetime(2026, 12, 16, 12, tzinfo=UTC)


@pytest.mark.parametrize(("operation", "count", "expected"), [
    ("manifests", 127, "below_threshold"),
    ("manifests", 128, "eligible"),
    ("parquet", 127, "below_threshold"),
    ("parquet", 128, "eligible"),
])
def test_thresholds(operation, count, expected):
    policy = load_policy(Path.cwd())
    metrics = Inventory(1, NOW - timedelta(days=2), count, count, count, 0, 100)
    assert decision(operation, metrics, policy, NOW) == expected


def test_defer_recent_writes_and_tables_with_delete_files():
    policy = load_policy(Path.cwd())
    busy = Inventory(1, NOW, 150, 150, 150, 0, 100)
    with_deletes = Inventory(1, NOW - timedelta(hours=2), 150, 150, 150, 1, 100)
    assert decision("manifests", busy, policy, NOW) == "writer_busy"
    assert decision("parquet", with_deletes, policy, NOW) == "delete_files_present"


def test_scope_holds_silver_read_only_and_meta_manual_only():
    policy = load_policy(Path.cwd())
    assert operations("meta.quality_results", policy, scheduled=True) == ("manifests",)
    assert operations("meta.quality_results", policy, scheduled=False) == ("parquet", "manifests")
    assert operations("silver.basin_weather_value", policy, scheduled=False) == ()
    with pytest.raises(ValueError, match="supported weather maintenance tables"):
        MaintenanceRequest(mode="apply", tables=("gold.basin_flood_assessment",))
    with pytest.raises(ValueError):
        checked_cutoff("2026-02-31 06:00:00")


def test_bronze_pilot_requires_an_allowed_source_month_and_only_bronze_table():
    request = MaintenanceRequest.model_validate({
        "mode": "apply", "tables": ["bronze.weather_raster_slice"],
        "bronze_scope": {"source_id": "gsmap", "month": "2023-12"},
    })
    assert [item.isoformat() for item in request.bronze_scope.bounds()] == ["2023-12-01", "2024-01-01"]
    with pytest.raises(ValueError, match="only the Bronze raster table"):
        MaintenanceRequest(bronze_scope=request.bronze_scope)
    with pytest.raises(ValueError):
        MaintenanceRequest.model_validate({"bronze_scope": {"source_id": "'gsmap", "month": "2023-12"}})


def test_same_receipt_can_be_reconciled_without_extending_the_cooldown(monkeypatch):
    stored = {}
    monkeypatch.setattr("flashflood_data.pipelines.weather_maintenance.runtime._read_json",
                        lambda _store, key: stored.get(key, {}))
    monkeypatch.setattr("flashflood_data.pipelines.weather_maintenance.runtime._write_json",
                        lambda _store, key, value: stored.__setitem__(key, value))
    marker = "state"
    runtime._record_state(None, marker, {"status": "applied", "finished_at": NOW.isoformat()})
    runtime._record_state(None, marker, {"status": "applied",
                                         "finished_at": (NOW - timedelta(hours=1)).isoformat()})
    assert not due(stored[marker], NOW + timedelta(hours=23))
    assert due(stored[marker], NOW + timedelta(days=1))


def test_apply_defers_while_offline_backfill_holds_the_lock(monkeypatch):
    reports = {}
    monkeypatch.setattr(runtime.PyArrowS3ObjectStore, "from_settings", lambda _settings: object())
    monkeypatch.setattr(runtime, "_offline_active", lambda _root: True)
    monkeypatch.setattr(runtime, "_read_json", lambda _store, key: reports.get(key, {}))
    monkeypatch.setattr(runtime, "_write_json", lambda _store, key, report: reports.__setitem__(key, report))
    settings = SimpleNamespace(project_root=Path.cwd())
    candidate = {"table": "meta.pipeline_runs", "operation": "parquet", "run_key": "test", "state": "marker"}
    result = runtime.apply(settings, candidate)
    assert result == {"table": "meta.pipeline_runs", "operation": "parquet", "status": "deferred",
                      "reason": "offline_backfill_active"}
    assert list(reports) == [f"{runtime.PREFIX}/test/meta.pipeline_runs.json"]


@pytest.mark.parametrize(("source", "size", "backfill_size"), [
    ("pdir_now", 6, 12), ("gsmap_standard", 24, 48), ("gsmap_now", 48, 48),
])
def test_backfill_merges_raw_commit_batches_and_live_keeps_its_batch_size(source, size, backfill_size):
    config = load_weather_config(Path(f"config/pipelines/weather/{source}.yaml"))
    objects = [{"asset_id": str(index)} for index in range(96)]
    batches = batch_documents(objects, config.fetch_batch_size("backfill"))
    assert len(batches) == 96 // backfill_size
    assert [item for batch in batches for item in batch] == objects
    for mode in ("live", "ingest_manifest", "catchup", "coverage_repair"):
        assert config.fetch_batch_size(mode) == size
