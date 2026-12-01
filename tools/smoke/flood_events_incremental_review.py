"""Incremental publication and repair using only existing project services/review catalog."""

import argparse
import json
from datetime import timedelta

import pyarrow as pa
from flood_events_project_review import (
    _BUCKET,
    _CATALOG,
    _REPORT,
    _ROOT,
    current_events,
    execute,
    history_row,
    input_snapshots,
    register_input,
    require_isolated,
    review_catalog,
    rows,
    seed,
)

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.runtime import FloodSilverRuntime
from flashflood_data.pipelines.flood_events.serialization import dumps
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def run():
    require_isolated()
    settings = LakehouseSettings(_env_file=_ROOT / ".env", project_root=_ROOT)
    main_catalog = load_polaris_catalog(settings)
    main_before = input_snapshots(main_catalog)
    catalog = review_catalog(settings)
    tables = IcebergTableStore(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    seed(catalog, tables, store)
    admin_b = {
        **rows(catalog, "bronze.admin_boundary_raw")[0],
        "object_id": "fixture-admin-b",
        "source_feature_id": "b",
        "source_fields_json": '{"name":"xã B"}',
    }
    register_input(
        catalog,
        store,
        object_id="fixture-admin-b",
        source_id="sonla_admin_2025",
        payload=dumps(admin_b).encode(),
    )
    tables.replace_object_rows(("bronze", "admin_boundary_raw"), "fixture-admin-b", [admin_b])
    row_b = {
        **history_row("fixture-history-b", 1),
        "event_text": "Lũ quét xảy ra tại xã B, làm 2 người chết.",
    }
    register_input(
        catalog,
        store,
        object_id="fixture-history-b",
        source_id="fixture_history_b",
        payload=dumps(row_b).encode(),
    )
    tables.replace_object_rows(("bronze", "historical_event_raw"), "fixture-history-b", [row_b])
    runtime = FloodSilverRuntime(
        catalog=catalog,
        object_store=store,
        submitter=SparkGatewaySubmitter("http://spark-submit-gateway:8090"),
        root=_ROOT,
        meta=MetaRecorder(tables),
        table_store=tables,
        staging_bucket=_BUCKET,
    )

    def manifest(plan):
        return json.loads(
            store.read(
                f"{_BUCKET}/silver/silver_flood_events/{plan['pipeline_run_id']}/result.json"
            )
        )

    def output_snapshots():
        return {
            name: catalog.load_table(("silver", name)).current_snapshot().snapshot_id
            for name in ("observed_flood_event", "event_evidence", "event_basin")
        }

    execute(runtime, "flood_event_mentions", "initial-mentions")
    initial, _ = execute(runtime, "silver_flood_events", "initial-events")
    first = {r["admin_id"]: r for r in current_events(catalog)}
    assert len(first) == 2 and manifest(initial)["incremental"]["dirty_scope_count"] == 2
    changed = [history_row("fixture-history-v2", 1, 3), history_row("fixture-history-v2", 2, 3)]
    register_input(
        catalog,
        store,
        object_id="fixture-history-v2",
        source_id="fixture_history",
        payload=dumps(changed).encode(),
    )
    tables.replace_object_rows(("bronze", "historical_event_raw"), "fixture-history-v2", changed)
    execute(runtime, "flood_event_mentions", "changed-a-mentions")
    plan = runtime.plan("silver_flood_events")
    record = runtime.meta.record_qualities

    def crash(_):
        raise OSError("injected post-commit incremental audit failure")

    runtime.meta.record_qualities = crash
    try:
        runtime.execute(plan, orchestrator_run_id="incremental-injected-failure")
    except OSError as error:
        assert "injected" in str(error)
    else:
        raise AssertionError("post-commit failure was not injected")
    finally:
        runtime.meta.record_qualities = record
    committed = output_snapshots()
    delta = manifest(plan)["incremental"]
    assert delta["mode"] == "delta" and delta["dirty_scope_count"] == 1
    assert not delta["relink_all"] and delta["linked_event_count"] == 1
    runtime.execute(plan, orchestrator_run_id="incremental-repair")
    assert output_snapshots() == committed and manifest(plan)["incremental"] == delta
    after_a = {r["admin_id"]: r for r in current_events(catalog)}
    assert after_a["sonla_admin_2025:b"] == first["sonla_admin_2025:b"]
    a = after_a["sonla_admin_2025:a"]
    assert a["flood_event_id"] == first["sonla_admin_2025:a"]["flood_event_id"]
    assert a["event_revision"] == 2 and a["casualties"] == 3
    print("PASS only A rebuilt; B unchanged; audit repair replays the exact delta", flush=True)

    noise = {
        **history_row("fixture-review-only", 1),
        "event_text": "Lũ quét xảy ra tại khu vực chưa xác định.",
    }
    register_input(
        catalog,
        store,
        object_id="fixture-review-only",
        source_id="fixture_review_only",
        payload=dumps(noise).encode(),
    )
    tables.replace_object_rows(("bronze", "historical_event_raw"), "fixture-review-only", [noise])
    execute(runtime, "flood_event_mentions", "review-only-mentions")
    unchanged, _ = execute(runtime, "silver_flood_events", "no-accepted-change")
    assert output_snapshots() == committed
    no_change = manifest(unchanged)["incremental"]
    assert no_change["mode"] == "delta" and no_change["dirty_scope_count"] == 0
    assert no_change["linked_event_count"] == 0 and not no_change["relink_all"]

    basin_rows = rows(catalog, "silver.dim_basin")
    revised_basins = [
        {
            **r,
            "basin_version": "fixture-basin-v2",
            "valid_from": r["valid_from"] + timedelta(days=1),
        }
        for r in basin_rows
    ]
    catalog.load_table(("silver", "dim_basin")).append(
        pa.Table.from_pylist(revised_basins, schema=table_schema(("silver", "dim_basin")))
    )
    basin_plan, _ = execute(runtime, "silver_flood_events", "basin-only-change")
    basin_delta = manifest(basin_plan)["incremental"]
    assert basin_delta["dirty_scope_count"] == 0 and basin_delta["relink_all"]
    assert basin_delta["linked_event_count"] == 2
    assert (
        current_events(catalog) == list(after_a.values())
        or {r["admin_id"]: r for r in current_events(catalog)} == after_a
    )
    assert {
        r["flood_event_id"]
        for r in rows(catalog, "silver.event_basin")
        if r["basin_version"] == "fixture-basin-v2"
    } == {r["flood_event_id"] for r in after_a.values()}
    final_snapshots = output_snapshots()
    assert final_snapshots["observed_flood_event"] == committed["observed_flood_event"]
    assert final_snapshots["event_evidence"] == committed["event_evidence"]
    for pipeline in ("flood_event_mentions", "silver_flood_events"):
        assert runtime.plan(pipeline)["action"] == "skip"
    assert main_before == input_snapshots(main_catalog)
    return {
        "status": "passed",
        "catalog": _CATALOG,
        "main_inputs_unchanged": True,
        "changed_scope_and_repair": delta,
        "review_only": no_change,
        "basin_only": basin_delta,
        "rerun_skipped": True,
        "unrelated_event_unchanged": True,
        "output_snapshots": final_snapshots,
    }


def empty_repair():
    """Replay frozen empty scopes after a basin commit invalidates the prior checkpoint."""
    require_isolated()
    settings = LakehouseSettings(_env_file=_ROOT / ".env", project_root=_ROOT)
    catalog = review_catalog(settings)
    tables = IcebergTableStore(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    runtime = FloodSilverRuntime(
        catalog=catalog,
        object_store=store,
        submitter=SparkGatewaySubmitter("http://spark-submit-gateway:8090"),
        root=_ROOT,
        meta=MetaRecorder(tables),
        table_store=tables,
        staging_bucket=_BUCKET,
    )
    before = {r["admin_id"]: r for r in current_events(catalog)}
    assert set(before) == {"sonla_admin_2025:a", "sonla_admin_2025:b"}
    basins = [
        r for r in rows(catalog, "silver.dim_basin") if r["basin_version"] == "fixture-basin-v2"
    ]
    assert len(basins) == 2 and runtime.plan("silver_flood_events")["action"] == "skip"
    new = [
        {
            **r,
            "basin_version": "fixture-basin-v3",
            "valid_from": r["valid_from"] + timedelta(days=1),
        }
        for r in basins
    ]
    catalog.load_table(("silver", "dim_basin")).append(
        pa.Table.from_pylist(new, schema=table_schema(("silver", "dim_basin")))
    )
    plan = runtime.plan("silver_flood_events")
    record = runtime.meta.record_qualities

    def crash(_):
        raise OSError("injected empty-scope post-commit audit failure")

    runtime.meta.record_qualities = crash
    try:
        runtime.execute(plan, orchestrator_run_id="empty-scope-injected-failure")
    except OSError as error:
        assert "injected" in str(error)
    else:
        raise AssertionError("empty-scope failure injection did not run")
    finally:
        runtime.meta.record_qualities = record
    outputs = ("observed_flood_event", "event_evidence", "event_basin")

    def snapshots():
        return {
            name: catalog.load_table(("silver", name)).current_snapshot().snapshot_id
            for name in outputs
        }

    def metrics():
        return json.loads(
            store.read(
                f"{_BUCKET}/silver/silver_flood_events/{plan['pipeline_run_id']}/result.json"
            )
        )["incremental"]

    committed, delta = snapshots(), metrics()
    assert delta["mode"] == "delta" and delta["dirty_scope_count"] == 0
    assert delta["relink_all"] and delta["linked_event_count"] == 2
    assert runtime.plan("silver_flood_events")["action"] == "repair"
    runtime.execute(plan, orchestrator_run_id="empty-scope-repair")
    assert snapshots() == committed and metrics() == delta
    assert {r["admin_id"]: r for r in current_events(catalog)} == before
    assert runtime.plan("silver_flood_events")["action"] == "skip"
    return {
        "status": "passed",
        "catalog": _CATALOG,
        "empty_delta_replayed": True,
        "snapshots_unchanged_on_repair": True,
        "incremental": delta,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty-repair-only", action="store_true")
    args = parser.parse_args()
    report_path = _REPORT.parent / (
        "empty-repair-review.json" if args.empty_repair_only else "incremental-review.json"
    )
    try:
        report = empty_repair() if args.empty_repair_only else run()
    except Exception as error:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(
            dumps({"status": "failed", "error_type": type(error).__name__, "message": str(error)})
            + "\n"
        )
        raise
    report_path.write_text(dumps(report) + "\n")
    print(dumps(report), flush=True)
