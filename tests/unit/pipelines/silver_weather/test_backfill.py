import ast
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.silver_weather.pipeline import plan_weather_build
from flashflood_data.pipelines.silver_weather.runtime import weather_application_request
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord

NOW = datetime(2026, 12, 2, 8, tzinfo=UTC)
CONFIG_HASH = "b" * 64
SNAPSHOTS = (
    PinnedSnapshot("bronze.weather_raster_slice", 1),
    PinnedSnapshot("silver.source_grid", 2),
    PinnedSnapshot("silver.dim_basin", 3),
    PinnedSnapshot("meta.source_objects", 4),
)


class Catalog:
    def load_table(self, identifier):
        assert identifier in {
            ("silver", "grid_basin_weight"),
            ("silver", "basin_weather_value"),
        }
        return SimpleNamespace(
            snapshot_by_id=lambda snapshot_id: SimpleNamespace(
                sequence_number={100: 1, 700: 2, 300: 3}[snapshot_id]
            )
        )


class Runtime:
    config_hash = CONFIG_HASH
    catalog = Catalog()

    def __init__(self, *, history=()):
        self.requests = []
        self.history = history
        self.prepared = False

    def plan(self, **options):
        return plan_weather_build(
            SNAPSHOTS, config_hash=CONFIG_HASH, history=self.history, **options
        )

    def _weather_months(self, snapshot):
        assert snapshot == PinnedSnapshot("bronze.weather_raster_slice", 1)
        return ("2020-01", "2020-02")

    def _prepare_outputs(self):
        self.prepared = True

    def _run_application(self, request, expected_outputs):
        assert self.prepared
        self.requests.append(request)
        arguments = dict(arg.split("=", 1) for arg in request.arguments)
        month = arguments.get("batch_month")
        snapshot_id = {None: 100, "2020-01": 300, "2020-02": 700}[month]
        output = PublishedSnapshot(expected_outputs[0], snapshot_id, 10, 2)
        quality = {"checked_at": NOW, "rule_id": str(month), "status": "passed"}
        return (output,), (), (quality,)


class Audit:
    def __init__(self):
        self.running = []
        self.published = []
        self.failed = []

    def start(self, request):
        self.running.append(request)

    def finalize_success(self, request, outputs, *, auxiliary_outputs, quality_rows):
        self.published.append((request, outputs, auxiliary_outputs, quality_rows))

    def finalize_failure(self, request, error_code):
        self.failed.append((request, error_code))


def _roundtrip(value):
    return json.loads(json.dumps(value))


def test_backfill_batches_use_legacy_manifest_keys_and_audit_latest_iceberg_sequence():
    from flashflood_data.pipelines.silver_weather.backfill import WeatherBackfill

    runtime = Runtime()
    audit = Audit()
    service = WeatherBackfill(runtime, audit=audit)
    work = _roundtrip(service.plan({}, started_at=NOW))
    weights = _roundtrip(service.prepare(work, orchestrator_run_id="run"))
    feb = _roundtrip(service.run_month(work, "2020-02", orchestrator_run_id="run"))
    jan = _roundtrip(service.run_month(work, "2020-01", orchestrator_run_id="run"))
    outcome = service.finalize(work, weights, [jan, feb], orchestrator_run_id="run")

    expected = weather_application_request(
        runtime.plan(),
        orchestrator_run_id="legacy",
        outputs=("silver.basin_weather_value",),
        batch_month="2020-01",
    )
    assert runtime.requests[-1] == expected
    assert outcome["status"] == "succeeded"
    assert outcome["selection_manifests"][0] == expected.output_manifest_uri
    request, outputs, _, quality = audit.published[0]
    assert request == audit.running[0]
    assert request.pipeline_run_id == runtime.plan().pipeline_run_id
    assert request.job_name == "silver_weather_aggregation"
    assert {item.table: item.snapshot_id for item in outputs} == {
        "silver.grid_basin_weight": 100,
        "silver.basin_weather_value": 300,
    }
    assert {row["rule_id"]: row["checked_at"] for row in quality} == {
        "None": NOW,
        "2020-01": NOW,
        "2020-02": NOW,
    }


def test_backfill_missing_mapped_batch_cannot_mark_run_success():
    from flashflood_data.pipelines.silver_weather.backfill import WeatherBackfill

    runtime = Runtime()
    audit = Audit()
    service = WeatherBackfill(runtime, audit=audit)
    work = service.plan({}, started_at=NOW)
    weights = service.prepare(work, orchestrator_run_id="run")
    batch = service.run_month(work, "2020-01", orchestrator_run_id="run")

    with pytest.raises(ValueError, match="missing"):
        service.finalize(work, weights, [batch], orchestrator_run_id="run")

    assert len(audit.failed) == 1
    assert audit.published == []


def test_backfill_normal_can_skip_completed_legacy_build():
    from flashflood_data.pipelines.silver_weather.backfill import WeatherBackfill

    base = Runtime().plan()
    runtime = Runtime(
        history=(
            BuildRecord(
                base.pipeline_run_id, "succeeded", base.build_signature, base.missing_outputs
            ),
        )
    )
    audit = Audit()
    service = WeatherBackfill(runtime, audit=audit)
    work = service.plan({}, started_at=NOW)
    weights = service.prepare(work, orchestrator_run_id="run")
    result = service.finalize(work, weights, [], orchestrator_run_id="run")

    assert result["status"] == "skipped"
    assert work["months"] == []
    assert runtime.requests == []
    assert (audit.running, audit.published) == ([], [])


def test_backfill_cannot_exceed_mapping_length_and_preserves_repair_scope():
    from flashflood_data.pipelines.silver_weather.backfill import WeatherBackfill

    service = WeatherBackfill(Runtime(), audit=Audit())
    with pytest.raises(ValueError, match="map length"):
        service.plan({}, started_at=NOW, max_map_length=1)
    work = service.plan(
        {
            "mode": "coverage_repair",
            "month_allowlist": ["2020-01"],
            "repair_plan_checksum": "a" * 64,
        },
        started_at=NOW,
        max_map_length=1,
    )

    assert work["months"] == ["2020-01"]
    assert work["plan"]["job_name"] == "silver_weather_coverage_repair"


def test_mapped_weather_backfill_is_an_independent_manual_dag():
    root = Path(__file__).resolve().parents[4]
    entrypoint = (root / "airflow/dags/silver_weather_backfill.py").read_text().lower()
    source = (root / "src/flashflood_data/pipelines/silver_weather/backfill_airflow.py").read_text()

    assert "airflow" in entrypoint and "dag" in entrypoint
    assert 'dag_id="silver_weather_backfill"' in source
    assert "schedule=None" in source and "is_paused_upon_creation=True" in source
    assert 'pool="silver_writer"' in source and "priority_weight=1" in source
    assert "max_active_tis_per_dag=1" in source
    assert any(
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "expand"
        and any(
            keyword.arg == "month" and isinstance(keyword.value, ast.Name)
            for keyword in node.keywords
        )
        for node in ast.walk(ast.parse(source))
    )
    assert 'trigger_rule="all_done"' in source
