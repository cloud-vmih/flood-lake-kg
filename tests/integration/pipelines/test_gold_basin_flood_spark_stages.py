"""Verify the bounded Gold Spark request and staged basin scoring."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    WEATHER,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    CURVE_NUMBER as CN,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.spark_job import (
    _plan_from_request,
    execute_stage,
)
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.parquet_staging import read_dataset

UTC = timezone.utc  # noqa: UP017 - The Spark image runs Python 3.10.


def _request(stage, *, previous=None, override=None, mode="retrospective"):
    pins = {BASIN: 100, CN: 200, WEATHER: 300}
    plan = {
        "request": {
            "warmup_start": "2026-07-26T00:00:00Z",
            "start": "2026-07-26T05:00:00Z",
            "end": "2026-07-26T07:00:00Z",
            "as_of_time": "2026-07-27T00:00:00Z",
            "run_mode": mode,
        },
        "config": {
            "contract_version": "v1",
            "algorithm_version": "fixture",
            "policy_id": "fixture",
            "dry_gap_hours": 2,
            "initial_abstraction_ratio": 0.2,
            "minimum_weather_coverage": 0.95,
            "minimum_cn_coverage": 0.95,
            "allow_era5_precipitation_fallback": True,
            "allow_pdir_now_fallback": True,
        },
        "basin_version": "basin-v1",
        "cn_build_version": "cn-v1",
        "basin_ids": ["101", "102"],
        "pins": pins,
        **(override or {}),
    }
    if previous is not None:
        plan["previous"] = previous
    return SparkApplicationRequest(
        application_id=f"fixture-{stage}",
        pipeline_run_id="fixture",
        pipeline="gold_basin_flood_assessment",
        entrypoint="flashflood_data.pipelines.gold_basin_flood_assessment.spark_job",
        snapshots=tuple(PinnedSnapshot(name, snap) for name, snap in pins.items()),
        build_signature="a" * 64,
        output_manifest_uri=f"s3://staging/gold/{stage}.json",
        arguments=(stage, json.dumps(plan)),
    )


def test_stage_rejects_pin_mismatch_before_reading_spark():
    request = _request(
        "stage_weather_windows", override={"pins": {BASIN: 100, CN: 200, WEATHER: 999}}
    )
    with pytest.raises(ValueError, match="snapshot pins"):
        _plan_from_request(request)


def test_assessment_accepts_all_three_windows_and_optional_reference():
    from flashflood_data.pipelines.gold_basin_flood_assessment.config import load_config
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest

    config = load_config(Path("config/pipelines/gold/basin_flood_assessment.yaml"))
    assert config.window_hours == (1, 3, 6)
    assert config.moisture_enabled is True
    request = AssessmentRequest.model_validate({
        "start": "2026-07-26T05:00:00Z", "end": "2026-07-26T07:00:00Z",
        "as_of_time": "2026-07-27T00:00:00Z", "reference_set_id": "cn-reference-fixture",
    })
    assert request.reference_set_id == "cn-reference-fixture"


def test_reference_period_must_finish_before_first_window():
    from flashflood_data.pipelines.gold_basin_flood_assessment.config import load_config
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import AssessmentRuntime

    runtime = object.__new__(AssessmentRuntime)
    runtime.config = load_config(Path("config/pipelines/gold/basin_flood_assessment.yaml"))
    metadata = {
        "reference_set_id": "ref-1", "basin_version": "basin-1", "run_mode": "retrospective",
        "reference_end": "2026-01-01T04:00:00Z", "published_at": "2026-01-01T08:00:00Z",
        "rain_source_policy_id": "gold-rain-retrospective-v1",
        "minimum_weather_coverage": 0.8, "allow_pdir_now_fallback": True,
        "allow_era5_precipitation_fallback": True,
    }
    runtime._audited_snapshots = lambda *args, **kwargs: [(301, metadata)]
    request = AssessmentRequest.model_validate({
        "start": "2026-01-01T10:00:00Z", "end": "2026-01-01T11:00:00Z",
        "as_of_time": "2026-01-02T00:00:00Z", "reference_set_id": "ref-1",
    })
    pin, identity = runtime._reference(request, "basin-1", None)
    assert pin == 301 and identity["reference_end"] == "2026-01-01T04:00:00+00:00"
    metadata["reference_end"] = "2026-01-01T05:00:00Z"
    with pytest.raises(ValueError, match="overlaps"):
        runtime._reference(request, "basin-1", None)


@pytest.mark.parametrize("mode", ["retrospective", "operational"])
def test_spark_stages_keep_basins_without_weather(tmp_path, mode):
    spark_session = pytest.importorskip("pyspark.sql").SparkSession
    spark = (
        spark_session.builder.master("local[2]")
        .appName("gold-basin-flood-spark-fixture")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        basins, cn, weather = _fixture_tables(spark, mode=mode)

        class FixtureSnapshots:
            def read(self, spark, snapshot):
                return {BASIN: basins, CN: cn, WEATHER: weather}[snapshot.table]

        weather_request = _request("stage_weather_windows", mode=mode)
        weather_receipt = execute_stage(
            spark, FixtureSnapshots(), weather_request, checkpoint_root=tmp_path,
        )
        compute_request = _request("compute_assessment", previous=weather_receipt, mode=mode)
        computed = execute_stage(
            spark, FixtureSnapshots(), compute_request, checkpoint_root=tmp_path,
        )
        output = read_dataset(
            spark, tmp_path, compute_request.build_signature, computed["stage"], "assessments",
            computed["datasets"]["assessments"], namespace="gold-basin-assessment",
        )
        rows = [json.loads(row.payload_json) for row in output.collect()]
        assert len(rows) == 4
        scored = [row for row in rows if row["basin_id"] == "101"]
        assert {row["rainfall_mm"] for row in scored} == {52.0}
        assert all(row["excess_rainfall_mm"] > 0 for row in scored)
        assert all("PDIR_NOW_FALLBACK" in row["reason_codes"] for row in scored)
        for row in scored:
            observations = [hour["rainfall"] for hour in row["source_refs"]["hours"]]
            assert sorted(ref["source_id"] for ref in observations) == ["gsmap", "gsmap", "pdir_now"]
        empty = [row for row in rows if row["basin_id"] == "102"]
        assert all(row["rainfall_mm"] is None and row["data_status"] == "NO_DATA" for row in empty)
        assert all(row["cn_selected"] is None for row in empty)
    finally:
        spark.stop()


def _fixture_tables(spark, *, mode):
    basins = spark.createDataFrame(
        [("101", "basin-v1", 12), ("102", "basin-v1", 12), ("103", "basin-v1", 12)],
        "basin_id string, basin_version string, hydrobasins_level int",
    )
    cn = spark.createDataFrame(
        [("101", "basin-v1", "cn-v1", 85.0, 0.98, "passed"),
         ("102", "basin-v1", "cn-v1", 90.0, 0.7, "warning")],
        "basin_id string, basin_version string, cn_build_version string, cn_ii double, "
        "coverage_fraction double, quality_status string",
    )
    start = datetime(2026, 7, 26, tzinfo=UTC)
    rows = []
    for hour, value in enumerate([0.0, 0.0, 30.0, 10.0, 20.0, 30.0]):
        row_start = start + timedelta(hours=hour)
        row_end = row_start + timedelta(hours=1)
        if hour != 4:
            rows.append((
                f"rain-{hour}", "101", "basin-v1", "gsmap", "gauge_standard_v8", "grid-v1",
                f"slice-{hour}", "cycle", None, row_end, row_start, row_end, "precipitation",
                "surface", value, "mm", "interval_sum", 1, row_end, 1.0, "[]",
            ))
        if mode == "operational" or hour == 4:
            source = ("pdir_now", "pdir_now_hourly") if hour == 4 else ("gsmap", "gauge_now_v8")
            actual = 12.0 if hour == 4 else value
            rows.append((
                f"live-rain-{hour}", "101", "basin-v1", *source, "grid-v1",
                f"live-slice-{hour}", "cycle", None, row_end, row_start, row_end, "precipitation",
                "surface", actual, "mm", "interval_sum", 1, row_end, 1.0, "[]",
            ))
    weather = spark.createDataFrame(rows, (
        "business_key_hash string, basin_id string, basin_version string, source_id string, "
        "source_product string, source_grid_version string, source_slice_id string, "
        "source_cycle_id string, model_run_time timestamp, valid_time timestamp, "
        "window_start timestamp, window_end timestamp, variable string, vertical_level string, "
        "value double, unit string, value_kind string, source_revision int, "
        "available_at timestamp, valid_coverage_fraction double, quality_flags_json string"
    ))
    return basins, cn, weather
