"""Exercise Gold planning, versioned publication and retry with a real Iceberg catalog."""

import hashlib
import json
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
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    STAGE_COMPUTE,
    STAGE_WEATHER,
    AssessmentRuntime,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit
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


def _published_input(store, name, job, fields, *, suffix="1", build_signature=None, **metadata):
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
            "started_at": UTC_TIME,
            "finished_at": UTC_TIME,
            "published_at": UTC_TIME,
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
                "created_at": UTC_TIME,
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
        patches.setattr(SparkAudit, "finalize_success", fail_audit)
        with pytest.raises(RuntimeError, match="simulated Meta audit outage"):
            run()
    initial = catalog.load_table(tuple(OUTPUT.split(".")))
    initial_snapshot = initial.current_snapshot().snapshot_id
    assert initial.scan().count() == 2

    first = run()
    assert first["status"] == "succeeded"
    (result,) = first["sets"]
    assert result["snapshot_id"] == initial_snapshot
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
