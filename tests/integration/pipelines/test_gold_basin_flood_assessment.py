"""Exercise Gold planning, versioned publication and retry with a real Iceberg catalog."""

import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    OUTPUT,
    STAGING_NAMESPACE,
    WEATHER,
    AssessmentRequest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import (
    AssessmentPublisher,
    prepare_sets,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    STAGE_COMPUTE,
    STAGE_WEATHER,
    AssessmentRuntime,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import SparkApplicationResult
from flashflood_data.shared.spark.parquet_staging import _checksum
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).resolve().parents[3]
UTC_TIME = datetime(2026, 12, 4, tzinfo=UTC)
BASIN_SIGNATURE = "a" * 64
BASIN_VERSION = f"basin-{BASIN_SIGNATURE[:16]}"


class _StageFixtures:
    """Return real stage manifests and Parquet files for the runtime contract."""

    def __init__(self, checkpoint_root):
        self.checkpoint_root = checkpoint_root
        self.manifests = {}
        self.calls = []
        self.rain = 30.0

    def exists(self, key):
        return key in self.manifests

    def read(self, key):
        return self.manifests[key]

    def submit(self, request):
        stage, payload = request.arguments
        plan = json.loads(payload)
        self.calls.append(stage)
        outputs = {"basins": ["fixture"], "weather": ["fixture"]}
        if stage == STAGE_COMPUTE:
            args = AssessmentRequest.model_validate(plan["request"])
            target = args.targets[0]
            rows = []
            for basin in plan["basin_ids"]:
                samples = []
                if basin == "100":
                    for offset in range(11):
                        end = target - timedelta(hours=10 - offset)
                        samples.extend(
                            [
                                {
                                    "window_start": end - timedelta(hours=1),
                                    "window_end": end,
                                    "variable": "precipitation",
                                    "source_id": "gsmap",
                                    "value": self.rain if offset >= 7 else 0.0,
                                    "valid_coverage_fraction": 1.0,
                                },
                                {
                                    "window_start": end - timedelta(hours=1),
                                    "window_end": end,
                                    "variable": "surface_runoff",
                                    "source_id": "era5_land",
                                    "value": 1.0,
                                    "valid_coverage_fraction": 1.0,
                                },
                            ]
                        )
                rows.extend(
                    score_basin(
                        {
                            "basin_id": basin,
                            "basin_version": BASIN_VERSION,
                            "cn_ii": 75.0,
                            "cn_build_version": "cn-v1",
                        },
                        samples,
                        args.targets,
                        dry_gap_hours=6,
                        initial_abstraction_ratio=0.2,
                        window_hours=tuple(plan["config"].get("window_hours", (3,))),
                    )
                )
            outputs = {
                "assessments": [
                    json.dumps(
                        row,
                        default=lambda value: value.isoformat(),
                    )
                    for row in rows
                ]
            }

        receipts = {}
        for name, data in outputs.items():
            path = f"{STAGING_NAMESPACE}/{request.build_signature}/{stage}/{'1' * 32}/{name}"
            directory = self.checkpoint_root / path
            directory.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({"payload_json": data}), directory / "part-0.parquet")
            (directory / "_SUCCESS").touch()
            receipts[name] = {
                "path": path,
                "checksum": _checksum(directory),
                "row_count": len(data),
                "schema_hash": "fixture",
            }
        self.manifests[manifest_key(request.output_manifest_uri)] = json.dumps(
            {
                "request_checksum": hashlib.sha256(request.to_json().encode()).hexdigest(),
                "stage": stage,
                "datasets": receipts,
            }
        )
        return SparkApplicationResult(
            request.application_id, "succeeded", request.output_manifest_uri
        )


def _published_input(
    store, name, job, fields, *, suffix="1", build_signature=None, published_at=UTC_TIME, **metadata
):
    key = tuple(name.split("."))
    table = store.ensure_table(key)
    schema = table_schema(key)
    defaults = {}
    for field in schema:
        if field.nullable:
            continue
        if pa.types.is_timestamp(field.type):
            defaults[field.name] = UTC_TIME
        elif pa.types.is_string(field.type):
            defaults[field.name] = "fixture"
        elif pa.types.is_integer(field.type) or pa.types.is_floating(field.type):
            defaults[field.name] = 1
        elif pa.types.is_binary(field.type):
            defaults[field.name] = b"geometry"
        elif pa.types.is_list(field.type):
            defaults[field.name] = []
        else:
            raise AssertionError(field.type)
    table.append(pa.Table.from_pylist([{**defaults, **row} for row in fields], schema=schema))
    snapshot = table.current_snapshot().snapshot_id
    run = f"fixture-{job}-{suffix}"
    MetaRecorder(store).record_run(
        {
            "pipeline_run_id": run,
            "job_name": job,
            "started_at": published_at,
            "finished_at": published_at,
            "published_at": published_at,
            "status": "succeeded",
            "retry_count": 0,
            "config_hash": "fixture",
            "metrics_json": json.dumps(
                {
                    "output_snapshots": {name: snapshot},
                    "build_metadata": metadata,
                    "build_signature": build_signature,
                }
            ),
        }
    )
    MetaRecorder(store).record_snapshot_refs(
        (
            {
                "pipeline_run_id": run,
                "table_name": name,
                "iceberg_snapshot_id": snapshot,
                "role": "output",
                "created_at": published_at,
                "quality_status": "passed",
            },
        )
    )
    return snapshot


def test_publish_scope_and_late_revision(tmp_path, monkeypatch):
    catalog = SqlCatalog(
        "gold_fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri()
    )
    staged = _StageFixtures(tmp_path / "staging")
    runtime = AssessmentRuntime(
        root=ROOT,
        catalog=catalog,
        object_store=staged,
        submitter=staged,
        checkpoint_root=staged.checkpoint_root,
    )
    runtime.config = runtime.config.model_copy(update={"window_hours": (3,)})
    store = IcebergTableStore(catalog)
    _published_input(
        store,
        BASIN,
        "silver_basin_topology",
        [
            {
                "basin_id": "999",
                "basin_version": "basin-older",
                "hydrobasins_level": 12,
                "quality_status": "passed",
            },
            *(
                {
                    "basin_id": item,
                    "basin_version": BASIN_VERSION,
                    "hydrobasins_level": 12,
                    "quality_status": "passed",
                }
                for item in ("100", "101")
            ),
        ],
        build_signature=BASIN_SIGNATURE,
    )
    _published_input(
        store,
        CURVE_NUMBER,
        "silver_basin_curve_number",
        [
            {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_build_version": "cn-v1"},
        ],
        cn_build_version="cn-v1",
        scope="study_area",
    )
    pin = _published_input(store, WEATHER, "silver_weather_aggregation", [{"value": 30.0}])
    request = AssessmentRequest(
        start="2022-06-24T00:00:00Z",
        end="2022-06-24T01:00:00Z",
        as_of_time=UTC_TIME,
    )
    assert runtime.plan(request)["pins"][WEATHER] == pin
    with pytest.raises(ValueError, match="no matching audited Silver Weather"):
        runtime.plan(request.model_copy(update={"weather_snapshot_id": 42}))

    def run():
        plan = runtime.plan(request)
        windows = runtime.stage(plan, STAGE_WEATHER)
        computed = runtime.stage(plan, STAGE_COMPUTE, previous=windows)
        return runtime.publish(plan, windows, computed, orchestrator_run_id="fixture-run")

    def fail_audit(*args, **kwargs):
        raise RuntimeError("simulated Meta audit outage")

    with monkeypatch.context() as patches:
        patches.setattr(MetaRecorder, "record_lineages", fail_audit)
        with pytest.raises(RuntimeError, match="simulated Meta audit outage"):
            run()
    initial = catalog.load_table(tuple(OUTPUT.split(".")))
    initial_snapshot = initial.current_snapshot().snapshot_id
    assert initial.scan().count() == 2

    first = run()
    assert first["status"] == "succeeded"
    (result,) = first["sets"]
    assert result["snapshot_id"] == initial_snapshot
    assert result["row_count"] == 2
    assert result["run_mode"] == "retrospective"
    assert result["scope_id"] == runtime.plan(request)["scope_id"]
    assert result["is_full_scope"] is True
    subset = request.model_copy(update={"basin_ids": ("100",)})
    subset_plan = runtime.plan(subset)
    assert subset_plan["is_full_scope"] is False
    assert subset_plan["scope_id"] != result["scope_id"]
    table = catalog.load_table(tuple(OUTPUT.split(".")))
    before = sorted(table.scan().to_arrow().to_pylist(), key=lambda item: item["basin_id"])
    assert [row["data_status"] for row in before] == ["OK", "NO_DATA"]
    assert before[0]["rainfall_mm"] == 90.0 and before[0]["runoff_mm"] == 3.0
    assert before[0]["excess_rainfall_mm"] == pytest.approx(54.8372097079)
    assert not any(row["priority_rank"] for row in before)
    assert run() == {"status": "skipped", "sets": [result]}
    assert staged.calls == [STAGE_WEATHER, STAGE_COMPUTE]
    assert table.current_snapshot().snapshot_id == result["snapshot_id"]
    refs = (
        catalog.load_table(("meta", "table_snapshot_ref"))
        .scan(
            row_filter=EqualTo("pipeline_run_id", result["assessment_set_id"]),
        )
        .to_arrow()
        .to_pylist()
    )
    assert sum(item["role"] == "input" for item in refs) == 3
    assert sum(item["role"] == "output" for item in refs) == 1

    staged.rain = 32.0
    _published_input(store, WEATHER, "silver_weather_aggregation", [{"value": 32.0}], suffix="2")
    (revised,) = run()["sets"]
    table.refresh()
    assert revised["assessment_set_id"] != result["assessment_set_id"]
    assert table.scan().count() == 4
    new = sorted(
        table.scan(
            row_filter=EqualTo(
                "assessment_set_id",
                revised["assessment_set_id"],
            )
        )
        .to_arrow()
        .to_pylist(),
        key=lambda item: item["basin_id"],
    )
    assert new[0]["supersedes_id"] == before[0]["assessment_id"]
    assert new[1]["supersedes_id"] == before[1]["assessment_id"]

    windows = runtime.stage(subset_plan, STAGE_WEATHER)
    computed = runtime.stage(subset_plan, STAGE_COMPUTE, previous=windows)
    (subset_result,) = runtime.publish(
        subset_plan, windows, computed, orchestrator_run_id="subset-run",
    )["sets"]
    assert subset_result["is_full_scope"] is False
    assert subset_result["row_count"] == 1
    assert subset_result["scope_id"] == subset_plan["scope_id"]


def test_replay_publisher_checks_signals_even_when_classifier_has_no_data(tmp_path, monkeypatch):
    catalog = SqlCatalog(
        "gold_replay", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri(),
    )
    runtime = AssessmentRuntime(
        root=ROOT, catalog=catalog, object_store=None, submitter=None, checkpoint_root=tmp_path,
    )
    request = AssessmentRequest(start=UTC_TIME - timedelta(hours=2), end=UTC_TIME, as_of_time=UTC_TIME)
    first, second = request.targets
    plan = {
        "request": request.model_dump(mode="json"), "basin_version": BASIN_VERSION,
        "basin_ids": ["100"], "is_full_scope": True, "cn_build_version": "cn-v1",
        "configuration_id": "config-v1", "config_hash": "cfg",
        "config": {"algorithm_version": "v1", "window_hours": [1, 3, 6]},
        "pins": {BASIN: 11, CURVE_NUMBER: 12, WEATHER: 13},
    }
    candidates = score_basin(
        {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_ii": 75.0, "cn_build_version": "cn-v1"},
        (), request.targets, dry_gap_hours=6, initial_abstraction_ratio=0.2, window_hours=(1, 3, 6),
    )
    for row in candidates:
        if row["target_time"] == first and row["window_hours"] == 3:
            row.update(rainfall_mm=1.0, excess_rainfall_mm=0.0, runoff_mm=0.0, data_status="OK")
    publisher = AssessmentPublisher(catalog, runtime.policy)
    unclassified = tuple(
        replace(batch, rows=tuple(
            {**row, "data_status": "NO_DATA", "priority_level": None} for row in batch.rows
        )) if batch.target == first and batch.window_hours == 3 else batch
        for batch in publisher.prepare(plan, candidates)
    )
    monkeypatch.setattr(publisher, "prepare", lambda *_: unclassified)
    result = publisher.publish_many(
        [(plan, candidates)], orchestrator_run_id="fixture-replay", require_complete_3h=True,
    )
    assert {(row["target_time"], row["window_hours"]) for row in result["sets"]} == {
        (first.isoformat(), window) for window in (1, 3, 6)
    }
    table = catalog.load_table(tuple(OUTPUT.split(".")))
    assert table.scan(row_filter=EqualTo("target_time", second)).count() == 0
    [saved] = table.scan(row_filter=EqualTo("window_hours", 3)).to_arrow().to_pylist()
    assert saved["rainfall_mm"] == 1.0
    assert saved["data_status"] == "NO_DATA"
    assert saved["priority_level"] is None


@pytest.mark.parametrize("hourly_plans", [False, True])
def test_publish_batches_meta_commits_and_retries_without_duplicating_gold(
    tmp_path, monkeypatch, hourly_plans,
):
    catalog = SqlCatalog(
        "gold_batch", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri()
    )
    staged = _StageFixtures(tmp_path / "staging")
    runtime = AssessmentRuntime(
        root=ROOT, catalog=catalog, object_store=staged, submitter=staged,
        checkpoint_root=staged.checkpoint_root,
    )
    request = AssessmentRequest(
        start=UTC_TIME - timedelta(hours=6), end=UTC_TIME, as_of_time=UTC_TIME,
        run_mode="operational" if hourly_plans else "retrospective",
    )
    plans = [request] if not hourly_plans else [
        request.model_copy(update={"start": target, "end": target + timedelta(hours=1)})
        for target in request.targets
    ]
    base_plan = {
        "basin_version": BASIN_VERSION, "basin_ids": ["100"], "is_full_scope": True,
        "cn_build_version": "cn-v1", "configuration_id": "config-v1", "config_hash": "cfg",
        "config": {"algorithm_version": "v1"}, "pins": {BASIN: 11, CURVE_NUMBER: 12, WEATHER: 13},
    }
    publisher = AssessmentPublisher(catalog, runtime.policy)
    publications = []
    for plan in plans:
        candidates = score_basin(
            {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_ii": 75.0,
             "cn_build_version": "cn-v1"}, (), plan.targets,
            dry_gap_hours=6, initial_abstraction_ratio=0.2, run_mode=plan.run_mode,
        )
        publications.append(({**base_plan, "request": plan.model_dump(mode="json")}, candidates))

    def publish():
        if hourly_plans:
            return publisher.publish_many(publications, orchestrator_run_id="fixture-batch")
        return publisher.publish(*publications[0], orchestrator_run_id="fixture-batch")

    def fail_lineage(*args, **kwargs):
        raise RuntimeError("simulated failure after DQ commit")

    with monkeypatch.context() as patches:
        patches.setattr(MetaRecorder, "record_lineages", fail_lineage)
        with pytest.raises(RuntimeError, match="after DQ commit"):
            publish()
    table = catalog.load_table(tuple(OUTPUT.split(".")))
    snapshot = table.current_snapshot().snapshot_id
    assert table.scan().count() == 6
    assert catalog.load_table(("meta", "quality_results")).scan().count() == 18
    assert {row["status"] for row in catalog.load_table(("meta", "pipeline_runs"))
            .scan().to_arrow().to_pylist()} == {"failed"}

    commits = []
    original_commit = catalog.commit_table

    def record_commit(table, *args, **kwargs):
        result = original_commit(table, *args, **kwargs)
        if table.name()[-2] == "meta":
            commits.append(table.name()[-1])
        return result

    monkeypatch.setattr(catalog, "commit_table", record_commit)
    result = publish()
    assert commits == [
        "pipeline_runs", "table_snapshot_ref", "quality_results", "lineage_edges", "pipeline_runs",
    ]
    assert result["status"] == "succeeded" and len(result["sets"]) == 6
    assert {item["snapshot_id"] for item in result["sets"]} == {snapshot}
    table.refresh()
    assert table.current_snapshot().snapshot_id == snapshot and table.scan().count() == 6
    assert catalog.load_table(("meta", "table_snapshot_ref")).scan().count() == 24
    assert catalog.load_table(("meta", "quality_results")).scan().count() == 18
    assert catalog.load_table(("meta", "lineage_edges")).scan().count() == 18
    assert publish() == {"status": "skipped", "sets": result["sets"]}


def test_operational_plan_rebuilds_when_inputs_become_available(tmp_path):
    catalog = SqlCatalog(
        "gold_live", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri()
    )
    store = IcebergTableStore(catalog)
    staged = _StageFixtures(tmp_path / "staging")
    runtime = AssessmentRuntime(
        root=ROOT, catalog=catalog, object_store=staged, submitter=staged,
        checkpoint_root=staged.checkpoint_root,
    )
    runtime.config = runtime.config.model_copy(update={"window_hours": (3,)})
    _published_input(
        store, BASIN, "silver_basin_topology",
        [{"basin_id": "100", "basin_version": BASIN_VERSION, "hydrobasins_level": 12,
          "quality_status": "passed"}],
        build_signature=BASIN_SIGNATURE,
    )
    _published_input(
        store, CURVE_NUMBER, "silver_basin_curve_number",
        [{"basin_id": "100", "basin_version": BASIN_VERSION, "cn_build_version": "cn-v1"}],
        cn_build_version="cn-v1", scope="study_area",
    )
    ahead = UTC_TIME + timedelta(minutes=30)
    rain = {
        "basin_id": "100", "basin_version": BASIN_VERSION, "variable": "precipitation",
        "vertical_level": "surface", "unit": "mm", "value_kind": "interval_sum",
        "window_start": UTC_TIME - timedelta(hours=1), "window_end": UTC_TIME,
    }
    fallback = {
        **rain, "value": 9.0, "source_id": "pdir_now", "source_product": "pdir_now_hourly",
    }
    primary = {
        **rain, "value": 10.0, "source_id": "gsmap", "source_product": "gauge_now_v8",
    }
    before = _published_input(store, WEATHER, "silver_weather_incremental", [fallback])
    after = _published_input(
        store, WEATHER, "silver_weather_incremental", [primary], suffix="2",
        published_at=ahead,
    )
    request = AssessmentRequest(
        start=UTC_TIME, end=UTC_TIME + timedelta(hours=1), as_of_time=UTC_TIME,
        run_mode="operational",
    )
    assert runtime.plan(request)["pins"][WEATHER] == before
    assert runtime.plan(request.model_copy(update={"as_of_time": ahead}))["pins"][WEATHER] == after
    with pytest.raises(ValueError, match="no matching audited Silver Weather"):
        runtime.plan(request.model_copy(update={"weather_snapshot_id": after}))

    runtime.config = runtime.config.model_copy(update={"allow_pdir_now_fallback": True})
    publisher = AssessmentPublisher(catalog, runtime.policy)

    def publish_live(as_of, slice_row):
        (plan,) = runtime.plan_live(as_of)
        result = score_basin(
            {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_ii": 80.0,
             "cn_build_version": "cn-v1"},
            [{**slice_row, "available_at": UTC_TIME, "source_revision": 1,
              "valid_coverage_fraction": 1.0}],
            (UTC_TIME,),
            dry_gap_hours=6, initial_abstraction_ratio=0.2, run_mode="operational",
        )
        publisher.publish(plan, result, orchestrator_run_id="fixture-live")
        return plan["live_input_receipt"]

    fallback_receipt = publish_live(UTC_TIME + timedelta(minutes=20), fallback)
    assert runtime.plan_live(UTC_TIME + timedelta(minutes=25)) == []
    now_receipt = publish_live(ahead, primary)
    assert now_receipt != fallback_receipt
    _published_input(
        store, WEATHER, "silver_weather_incremental", [{**fallback, "value": 8.0}], suffix="3",
        published_at=ahead + timedelta(minutes=5),
    )
    assert runtime.plan_live(ahead + timedelta(minutes=10)) == []
    rows = sorted(
        catalog.load_table(tuple(OUTPUT.split("."))).scan().to_arrow().to_pylist(),
        key=lambda row: row["as_of_time"],
    )
    assert len(rows) == 2
    assert rows[1]["supersedes_id"] == rows[0]["assessment_id"]
    assert rows[1]["run_mode"] == "operational"

    threshold_publication = ahead + timedelta(minutes=20)
    config_dir = tmp_path / "config/pipelines/gold"
    config_dir.mkdir(parents=True)
    config_name = "basin_flood_assessment.yaml"
    (config_dir / config_name).write_text(
        (ROOT / "config/pipelines/gold" / config_name).read_text()
        + "\nclassification_thresholds_file: thresholds.json\n"
    )
    quality_dir = tmp_path / "config/quality"
    quality_dir.mkdir(parents=True)
    quality_name = "gold_basin_flood_assessment.yaml"
    (quality_dir / quality_name).write_bytes((ROOT / "config/quality" / quality_name).read_bytes())
    document = {
        "version": "thresholds-v1", "unit": "mm", "validation_status": "validated",
        "cohort_id": "wet-events", "calibration_run_id": "reference-run",
        "reference_start": "2020-01-01T00:00:00Z", "reference_end": "2025-12-31T00:00:00Z",
        "published_at": threshold_publication.isoformat(),
        "quality_gate": {"minimum_samples": 500, "minimum_independent_storms": 25,
                         "minimum_tail_samples": 20, "minimum_coverage_fraction": 0.8},
        "thresholds": [{
            "basin_id": "100", "basin_version": BASIN_VERSION, "run_mode": "operational",
            "configuration_id": "fixture-config", "signal": "runoff_mm", "value_mm": 10,
            "sample_count": 1000, "independent_storm_count": 100, "tail_sample_count": 50,
            "reference_coverage_fraction": 0.96,
            "quantile": 0.95, "source_profile": [["era5_land", "reanalysis-era5-land", "grid"]],
        }],
    }
    artifact = tmp_path / "thresholds.json"
    artifact.write_text(json.dumps(document))
    runtime = AssessmentRuntime(
        root=tmp_path, catalog=catalog, object_store=staged, submitter=staged,
        checkpoint_root=staged.checkpoint_root,
    )
    runtime.config = runtime.config.model_copy(update={"window_hours": (3,)})
    publisher = AssessmentPublisher(catalog, runtime.policy, thresholds=runtime.thresholds)
    previous = publish_live(threshold_publication - timedelta(minutes=2), primary)
    assert runtime.plan_live(threshold_publication - timedelta(minutes=1)) == []
    (plan,) = runtime.plan_live(threshold_publication)
    assert plan["live_input_receipt"] != previous
    assert plan["classification_threshold_ref"]["sha256"] == hashlib.sha256(artifact.read_bytes()).hexdigest()


def test_timer_recovers_a_lost_silver_asset_without_publishing_duplicate_targets(tmp_path):
    catalog = SqlCatalog("gold_recovery", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri())
    store = IcebergTableStore(catalog)
    staged = _StageFixtures(tmp_path / "staging")
    runtime = AssessmentRuntime(
        root=ROOT, catalog=catalog, object_store=staged, submitter=staged, checkpoint_root=staged.checkpoint_root,
    )
    runtime.config = runtime.config.model_copy(update={"window_hours": (3,)})
    _published_input(
        store, BASIN, "silver_basin_topology",
        [{"basin_id": "100", "basin_version": BASIN_VERSION, "hydrobasins_level": 12, "quality_status": "passed"}],
        build_signature=BASIN_SIGNATURE,
    )
    _published_input(
        store, CURVE_NUMBER, "silver_basin_curve_number",
        [{"basin_id": "100", "basin_version": BASIN_VERSION, "cn_build_version": "cn-v1"}],
        cn_build_version="cn-v1", scope="study_area",
    )
    rain = {
        "basin_id": "100", "basin_version": BASIN_VERSION, "source_id": "gsmap", "source_product": "gauge_now_v8",
        "variable": "precipitation", "vertical_level": "surface", "unit": "mm", "value_kind": "interval_sum",
        "valid_time": UTC_TIME, "window_start": UTC_TIME - timedelta(hours=1), "window_end": UTC_TIME,
        "value": 10.0, "available_at": UTC_TIME + timedelta(hours=2), "valid_coverage_fraction": 1.0,
        "source_revision": 2,
    }
    _published_input(
        store, WEATHER, "silver_weather_incremental",
        [{**rain, "source_revision": 1, "value": 5.0, "available_at": UTC_TIME}],
    )
    change_id = "b" * 64
    snapshot = _published_input(
        store, WEATHER, "silver_weather_incremental", [rain], suffix="late",
        bronze_change_ids=json.dumps([change_id]),
        published_at=UTC_TIME + timedelta(hours=2, minutes=15),
    )
    as_of = UTC_TIME + timedelta(hours=3, minutes=20)
    latest = as_of.replace(minute=0)
    assert [AssessmentRequest.model_validate(plan["request"]).start for plan in runtime.plan_live(as_of)] == [latest]
    event = {
        "change_id": change_id, "source_id": "gsmap", "source_product": "gauge_now_v8",
        "silver_snapshot_id": snapshot, "valid_times": [UTC_TIME.isoformat()],
    }
    receipt_key = f"staging/weather/bronze-changes/v1/receipts/{change_id}.json"
    staged.manifests[receipt_key] = json.dumps({
        "change_id": change_id, "silver_snapshot_id": snapshot, "event": {**event, "valid_times": ["invalid"]},
    }).encode()
    assert [AssessmentRequest.model_validate(plan["request"]).start for plan in runtime.plan_live(as_of)] == [latest]
    staged.manifests[receipt_key] = json.dumps({
        "change_id": change_id, "silver_snapshot_id": snapshot, "event": event,
    }).encode()
    assert [
        AssessmentRequest.model_validate(plan["request"]).start
        for plan in runtime.plan_live(as_of - timedelta(hours=1, minutes=10))
    ] == [UTC_TIME + timedelta(hours=1)]
    recovered = runtime.plan_live(as_of)
    targets = [AssessmentRequest.model_validate(plan["request"]).start for plan in recovered]
    assert targets == [UTC_TIME + timedelta(hours=index) for index in range(4)]
    publisher = AssessmentPublisher(catalog, runtime.policy)
    for plan, target in zip(recovered, targets, strict=True):
        scores = score_basin(
            {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_ii": 80.0, "cn_build_version": "cn-v1"},
            [rain], (target,), dry_gap_hours=6, initial_abstraction_ratio=0.2, run_mode="operational",
        )
        publisher.publish(plan, scores, orchestrator_run_id="lost-silver-asset")
    assert runtime.plan_live(as_of + timedelta(minutes=5)) == []


def test_multiscale_publish_evolves_legacy_table_and_tracks_window_revisions(tmp_path):
    catalog = SqlCatalog(
        "gold_multiscale", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri()
    )
    staged = _StageFixtures(tmp_path / "staging")
    runtime = AssessmentRuntime(
        root=ROOT, catalog=catalog, object_store=staged, submitter=staged,
        checkpoint_root=staged.checkpoint_root,
    )
    publisher = AssessmentPublisher(catalog, runtime.policy)
    request = AssessmentRequest(
        start=UTC_TIME, end=UTC_TIME + timedelta(hours=1), as_of_time=UTC_TIME,
        run_mode="operational",
    )
    output = tuple(OUTPUT.split("."))
    reference_fields = {
        "rain_reference_mm", "rain_ratio", "rain_reference_id", "moisture_reference_id",
    }
    full_schema = table_schema(output)
    legacy_schema = pa.schema([field for field in full_schema if field.name not in reference_fields])
    catalog.create_namespace(("gold",))
    table = catalog.create_table(output, schema=legacy_schema)
    initial_fields = {field.name: field.field_id for field in table.schema().fields}
    base_plan = {
        "request": request.model_dump(mode="json"),
        "basin_version": BASIN_VERSION, "basin_ids": ["100"], "is_full_scope": True,
        "cn_build_version": "cn-v1", "configuration_id": "config-v1", "config_hash": "cfg",
        "config": {"algorithm_version": "v1", "window_hours": [1, 3, 6]},
        "pins": {BASIN: 11, CURVE_NUMBER: 12, WEATHER: 13},
        "live_input_receipt": "receipt-v1",
    }
    (candidate,) = score_basin(
        {"basin_id": "100", "basin_version": BASIN_VERSION, "cn_ii": 75.0,
         "cn_build_version": "cn-v1"}, (), request.targets,
        dry_gap_hours=6, initial_abstraction_ratio=0.2, run_mode=request.run_mode,
    )
    old_plan = {**base_plan, "configuration_id": "legacy-v1",
                "config": {"algorithm_version": "legacy-v1"}}
    (old_batch,) = prepare_sets(old_plan, [candidate])
    table.append(pa.Table.from_pylist(
        [{**old_batch.rows[0], "published_at": UTC_TIME}], schema=legacy_schema,
    ))
    rows = [
        {**candidate, "window_hours": window, "rainfall_mm": window * 2.0,
         "data_status": "PARTIAL", "rain_reference_mm": float(window), "rain_ratio": 2.0,
         "rain_reference_id": f"rain-{window}", "moisture_reference_id": "moisture-summer",
         "cn_base": 75.0, "cn_selected": 65.0, "arc_class": "I",
         "soil_moisture_at_event_start": 0.21}
        for window in (1, 3, 6)
    ]
    partial_plan = {**base_plan, "config": {**base_plan["config"], "window_hours": [3]}}
    first = publisher.publish(partial_plan, [rows[1]], orchestrator_run_id="fixture-multiscale")
    assert publisher.live_receipts(base_plan, request.targets, UTC_TIME) == {}
    assert first["sets"][0]["window_hours"] == 3

    result = publisher.publish(base_plan, rows, orchestrator_run_id="fixture-multiscale")
    table.refresh()
    sets = result["sets"]
    assert [item["window_hours"] for item in sets] == [1, 3, 6]
    assert sets[1] == first["sets"][0]
    assert publisher.live_receipts(base_plan, request.targets, UTC_TIME) == {UTC_TIME: "receipt-v1"}
    assert publisher.publish(base_plan, rows, orchestrator_run_id="retry") == {
        "status": "skipped", "sets": sets,
    }
    grouped_plan = {**base_plan, "configuration_id": "strict-group"}
    grouped = publisher.publish(grouped_plan, rows, orchestrator_run_id="grouped")
    ids = {str(item["window_hours"]): item["assessment_set_id"] for item in grouped["sets"]}
    groups = [
        json.loads(run["metrics_json"])["build_metadata"]["assessment_group"]
        for run in publisher._published_runs(set(ids.values())).values()
    ]
    assert len(groups) == 3 and all(group == groups[0] for group in groups)
    assert groups[0]["sets"] == ids
    table.refresh()
    data = table.scan().to_arrow().to_pylist()
    assert len(data) == 7
    legacy = next(row for row in data if row["assessment_set_id"] == old_batch.set_id)
    assert all(legacy[name] is None for name in reference_fields)
    fresh = next(row for row in data if row["assessment_set_id"] == sets[0]["assessment_set_id"])
    assert (fresh["rain_reference_mm"], fresh["rain_ratio"], fresh["rain_reference_id"]) == (
        1.0, 2.0, "rain-1",
    )
    assert (fresh["cn_base"], fresh["cn_selected"], fresh["arc_class"]) == (75.0, 65.0, "I")
    assert fresh["soil_moisture_at_event_start"] == 0.21
    assert fresh["moisture_reference_id"] == "moisture-summer"
    assert initial_fields == {
        field.name: field.field_id for field in table.schema().fields if field.name in initial_fields
    }

    later = UTC_TIME + timedelta(minutes=30)
    revised_plan = {**base_plan, "request": request.model_copy(
        update={"as_of_time": later},
    ).model_dump(mode="json"), "live_input_receipt": "receipt-v2"}
    revised_one_hour = {**revised_plan, "config": {**base_plan["config"], "window_hours": [1]}}
    publisher.publish(revised_one_hour, [rows[0]], orchestrator_run_id="fixture-partial-revision")
    assert publisher.live_receipts(base_plan, request.targets, later) == {}
    revised = publisher.publish(revised_plan, rows, orchestrator_run_id="fixture-revised")
    assert publisher.live_receipts(base_plan, request.targets, later) == {UTC_TIME: "receipt-v2"}
    table.refresh()
    all_rows = {row["assessment_set_id"]: row for row in table.scan().to_arrow().to_pylist()}
    for before, after in zip(sets, revised["sets"], strict=True):
        assert all_rows[after["assessment_set_id"]]["supersedes_id"] == (
            all_rows[before["assessment_set_id"]]["assessment_id"]
        )
