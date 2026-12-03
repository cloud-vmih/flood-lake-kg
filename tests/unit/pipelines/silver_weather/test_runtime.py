"""Weather Spark request and manifest identity stay small across Airflow."""

from flashflood_data.pipelines.silver_weather.pipeline import plan_weather_build
from flashflood_data.pipelines.silver_weather.runtime import weather_application_request
from flashflood_data.shared.spark.models import PinnedSnapshot


def test_request_pins_inputs_and_uses_weather_spark_entrypoint() -> None:
    plan = plan_weather_build(
        (
            PinnedSnapshot("bronze.weather_raster_slice", 1),
            PinnedSnapshot("silver.source_grid", 2),
            PinnedSnapshot("silver.dim_basin", 3),
            PinnedSnapshot("meta.source_objects", 19),
        ),
        config_hash="b" * 64,
        history=(),
    )
    request = weather_application_request(
        plan,
        orchestrator_run_id="manual__1",
        outputs=("silver.basin_weather_value",),
        batch_month="2020-01",
    )
    assert request.snapshots == plan.snapshots
    assert request.entrypoint == "flashflood_data.pipelines.silver_weather.spark_job"
    assert request.output_manifest_uri.startswith("s3://staging/silver/silver_weather_aggregation/")
    assert request.arguments == ("outputs=silver.basin_weather_value", "batch_month=2020-01")
    assert "/batch=2020-01/" in request.output_manifest_uri


def test_repair_request_carries_bounded_scope_and_rejects_other_months():
    import pytest

    from flashflood_data.pipelines.silver_weather.spark_job import parse_job_arguments

    plan = plan_weather_build(
        (
            PinnedSnapshot("bronze.weather_raster_slice", 1),
            PinnedSnapshot("silver.source_grid", 2),
            PinnedSnapshot("silver.dim_basin", 3),
            PinnedSnapshot("meta.source_objects", 4),
        ),
        config_hash="b" * 64,
        history=(),
        month_allowlist=("2020-01",),
        repair_plan_checksum="c" * 64,
    )
    request = weather_application_request(
        plan,
        orchestrator_run_id="repair",
        outputs=("silver.basin_weather_value",),
        batch_month="2020-01",
    )
    assert request.pipeline == "silver_weather_coverage_repair"
    assert "repair_months=2020-01" in request.arguments
    assert parse_job_arguments(request) == (("silver.basin_weather_value",), "2020-01")
    with pytest.raises(ValueError, match="allowlist"):
        weather_application_request(
            plan,
            orchestrator_run_id="repair",
            outputs=("silver.basin_weather_value",),
            batch_month="2020-02",
        )


def test_cached_value_manifest_accepts_empty_selection_only_with_quarantine():
    import json
    from types import SimpleNamespace

    import pytest

    from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION
    from flashflood_data.pipelines.silver_weather.runtime import WeatherSilverRuntime
    snapshots = (
        PinnedSnapshot("bronze.weather_raster_slice", 1),
        PinnedSnapshot("silver.source_grid", 2),
        PinnedSnapshot("silver.dim_basin", 3),
        PinnedSnapshot("meta.source_objects", 4),
    )
    plan = plan_weather_build(snapshots, config_hash="b" * 64, history=())
    request = weather_application_request(plan, orchestrator_run_id="normal",
        outputs=("silver.basin_weather_value",), batch_month="2020-01")
    manifest = {"application_id": request.application_id,
                "pipeline_run_id": request.pipeline_run_id,
                "build_signature": request.build_signature,
                "algorithm_version": ALGORITHM_VERSION,
                "outputs": [{"table": "silver.basin_weather_value", "snapshot_id": 9,
                             "row_count": 1, "file_count": 1}],
                "quality_rows": [{"checked_at": "2026-11-08T00:00:00+00:00"}]}
    service = object.__new__(WeatherSilverRuntime)
    service.object_store = SimpleNamespace(exists=lambda key: True,
        read=lambda key: json.dumps(manifest).encode())
    with pytest.raises(ValueError, match="selection evidence"):
        service._run_application(request, ("silver.basin_weather_value",))
    manifest["selection_evidence"] = {
        "build_signature": request.build_signature,
        "algorithm_version": ALGORITHM_VERSION,
        "batch_month": "2020-01",
        "selected_slices_parts": [],
        "requirements_parts": [
            {"uri": "s3://staging/requirements.jsonl", "sha256": "a" * 64, "row_count": 1},
        ],
        "coverage_gap_count": 1,
    }
    with pytest.raises(ValueError, match="lacks quarantine"):
        service._run_application(request, ("silver.basin_weather_value",))
    manifest["outputs"].append({
        "table": "quarantine.rejected_rows", "snapshot_id": 20, "row_count": 1, "file_count": 1,
    })
    outputs, auxiliary, _ = service._run_application(request, ("silver.basin_weather_value",))
    assert outputs[0].snapshot_id == 9
    assert auxiliary[0].snapshot_id == 20


def test_stale_repair_plan_cannot_skip_predecessor_gate():
    from dataclasses import replace

    import pytest

    from flashflood_data.pipelines.silver_weather.runtime import WeatherSilverRuntime
    snapshots = (
        PinnedSnapshot("bronze.weather_raster_slice", 1),
        PinnedSnapshot("silver.source_grid", 2),
        PinnedSnapshot("silver.dim_basin", 3),
        PinnedSnapshot("meta.source_objects", 4),
    )
    plan = plan_weather_build(snapshots, config_hash="b" * 64, history=(),
                              month_allowlist=("2020-01",), repair_plan_checksum="c" * 64)
    stale = replace(plan, action="skip", missing_outputs=(), build_signature="0" * 64)
    service = object.__new__(WeatherSilverRuntime)
    service.config_hash = "b" * 64
    with pytest.raises(ValueError, match="signature"):
        service.execute(stale, orchestrator_run_id="stale-repair")
