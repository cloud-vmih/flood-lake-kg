from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.silver_weather.incremental import (
    build_delta_signature,
    decode_delta_scope,
    delta_selectors,
    encode_delta_scope,
    plan_delta_scopes,
)
from flashflood_data.pipelines.silver_weather.pipeline import WEATHER_INPUTS
from flashflood_data.pipelines.silver_weather.spark_job import parse_job_arguments
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest


def group(source="gsmap", hour=12, minute=0, **extra):
    end = datetime(2026, 1, 31, hour, minute, tzinfo=UTC)
    return {
        "source_id": source,
        "source_product": "test-product",
        "source_grid_version": "grid-v1",
        "source_cycle_id": "cycle",
        "spatial_scope_id": "son-la",
        "model_run_time": None,
        "valid_time": end.isoformat(),
        "window_start": (end - timedelta(hours=1)).isoformat(),
        "window_end": end.isoformat(),
        "variable": "precipitation",
        "vertical_level": "surface",
    } | extra


def test_shifted_now_targets_exact_window_and_has_no_era5_dependency():
    now = group(minute=30)
    scope = plan_delta_scopes([now])["2026-01"]
    selectors = delta_selectors(scope)
    assert {s["source_id"] for s in selectors} == {"gsmap"}
    assert all(s["window_start"] == "2026-01-31T11:30:00Z" for s in selectors)
    assert all(s["is_output"] for s in selectors)


def test_pdir_now_targets_only_its_changed_hour_and_grid():
    change = group(
        "pdir_now", hour=23, source_product="pdir_now_hourly", source_grid_version="pdir-v1"
    )

    scopes = plan_delta_scopes([change])

    assert set(scopes) == {"2026-01"}
    assert delta_selectors(scopes["2026-01"]) == [
        {
            **change,
            "valid_time": "2026-01-31T23:00:00Z",
            "window_start": "2026-01-31T22:00:00Z",
            "window_end": "2026-01-31T23:00:00Z",
            "is_output": True,
        }
    ]


def test_hourly_rain_targets_fallback_and_only_reads_its_predecessor():
    scope = plan_delta_scopes([group()])["2026-01"]
    era5 = [s for s in delta_selectors(scope) if s["source_id"] == "era5_land"]
    assert {(s["valid_time"], s["is_output"]) for s in era5} == {
        ("2026-01-31T11:00:00Z", False),
        ("2026-01-31T12:00:00Z", True),
    }


def test_era5_cross_month_successor_and_daily_reset():
    item = group("era5_land", hour=23, variable="surface_runoff")
    scopes = plan_delta_scopes([item])
    assert set(scopes) == {"2026-01", "2026-02"}
    feb = delta_selectors(scopes["2026-02"])
    assert {(s["valid_time"], s["is_output"]) for s in feb} == {
        ("2026-01-31T23:00:00Z", False),
        ("2026-02-01T00:00:00Z", True),
    }
    midnight = group("era5_land", hour=0, variable="surface_runoff")
    selectors = delta_selectors(plan_delta_scopes([midnight])["2026-01"])
    assert not any(s["valid_time"].endswith("T01:00:00Z") for s in selectors)


def test_ifs_cycles_stay_separate_and_repeated_keys_deduplicate():
    a = group("ifs_openmeteo", source_cycle_id="ifs-00")
    b = group("ifs_openmeteo", source_cycle_id="ifs-06")
    scope = plan_delta_scopes([a, a, b])["2026-01"]
    assert {s["source_cycle_id"] for s in delta_selectors(scope)} == {"ifs-00", "ifs-06"}
    assert len(delta_selectors(scope)) == 2
    assert scope == decode_delta_scope(encode_delta_scope(scope))
    snapshots = tuple(PinnedSnapshot(name, 1) for name in WEATHER_INPUTS)
    signature = build_delta_signature(snapshots, "1" * 64, scope)
    assert signature == build_delta_signature(
        snapshots[::-1], "1" * 64, plan_delta_scopes([b, a])["2026-01"]
    )
    one = plan_delta_scopes([a])["2026-01"]
    assert signature != build_delta_signature(snapshots, "1" * 64, one)
    req = SparkApplicationRequest(
        "test",
        "test",
        "silver_weather_incremental",
        "example.run",
        snapshots,
        signature,
        "s3://staging/test.json",
        (
            "outputs=silver.basin_weather_value",
            "batch_month=2026-01",
            "incremental_scope=" + encode_delta_scope(scope),
        ),
    )
    assert parse_job_arguments(req) == (("silver.basin_weather_value",), "2026-01")
    with pytest.raises(ValueError):
        parse_job_arguments(
            replace(req, arguments=(req.arguments[0], "batch_month=2026-02", req.arguments[2]))
        )
