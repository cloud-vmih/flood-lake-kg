"""Verify the bounded Gold Spark request and staged basin scoring."""

import json
from datetime import datetime, timedelta, timezone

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


def _request(stage, *, previous=None, override=None):
    pins = {BASIN: 100, CN: 200, WEATHER: 300}
    plan = {
        "request": {
            "warmup_start": "2026-07-26T00:00:00Z",
            "start": "2026-07-26T05:00:00Z",
            "end": "2026-07-26T07:00:00Z",
            "as_of_time": "2026-07-27T00:00:00Z",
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


def test_spark_stages_keep_basins_without_weather(tmp_path):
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
        basins, cn, weather = _fixture_tables(spark)

        class FixtureSnapshots:
            def read(self, spark, snapshot):
                return {BASIN: basins, CN: cn, WEATHER: weather}[snapshot.table]

        weather_request = _request("stage_weather_windows")
        weather_receipt = execute_stage(
            spark, FixtureSnapshots(), weather_request, checkpoint_root=tmp_path,
        )
        compute_request = _request("compute_assessment", previous=weather_receipt)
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
        assert {row["rainfall_mm"] for row in scored} == {60.0}
        assert all(row["excess_rainfall_mm"] > 0 for row in scored)
        empty = [row for row in rows if row["basin_id"] == "102"]
        assert all(row["rainfall_mm"] is None and row["data_status"] == "NO_DATA" for row in empty)
        assert all(row["cn_selected"] is None for row in empty)
    finally:
        spark.stop()


def _fixture_tables(spark):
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
        rows.append((
            f"rain-{hour}", "101", "basin-v1", "gsmap", "gauge_standard_v8", "grid-v1",
            f"slice-{hour}", "cycle", None, row_end, row_start, row_end, "precipitation",
            "surface", value, "mm", "interval_sum", 1, row_end, 1.0, "[]",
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
