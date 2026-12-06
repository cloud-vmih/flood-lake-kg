"""Gold reads only an audited Silver hourly amount once per basin and signal."""

from datetime import datetime, timedelta, timezone

import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import select_weather_intervals

UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.
WARMUP = datetime(2022, 6, 24, tzinfo=UTC)
HOUR = timedelta(hours=1)
AS_OF = WARMUP + timedelta(days=100)
SCHEMA = (
    "business_key_hash STRING, basin_id STRING, basin_version STRING, "
    "source_id STRING, source_product STRING, source_grid_version STRING, "
    "source_slice_id STRING, source_cycle_id STRING, model_run_time TIMESTAMP, "
    "valid_time TIMESTAMP, window_start TIMESTAMP, window_end TIMESTAMP, variable STRING, "
    "vertical_level STRING, value DOUBLE, unit STRING, value_kind STRING, source_revision INT, "
    "available_at TIMESTAMP, valid_coverage_fraction DOUBLE, quality_flags_json STRING"
)


@pytest.fixture(scope="module")
def spark():
    pyspark = pytest.importorskip("pyspark.sql")
    session = (
        pyspark.SparkSession.builder.master("local[1]")
        .appName("Gold hourly weather input test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        yield session
    finally:
        session.stop()


def _row(key, *, hour=0, product="gauge_standard_v8", variable="precipitation", **overrides):
    start = WARMUP + hour * HOUR
    end = start + HOUR
    return {
        "business_key_hash": key,
        "basin_id": "4121010010",
        "basin_version": "basin-v1",
        "source_id": "gsmap" if product.startswith("gauge_") else "era5_land",
        "source_product": product,
        "source_grid_version": "grid-v1",
        "source_slice_id": f"slice-{key}",
        "source_cycle_id": "cycle-1",
        "model_run_time": None,
        "valid_time": end,
        "window_start": start,
        "window_end": end,
        "variable": variable,
        "vertical_level": "surface",
        "value": 1.0,
        "unit": "mm",
        "value_kind": "interval_sum",
        "source_revision": 1,
        "available_at": AS_OF - HOUR,
        "valid_coverage_fraction": 1.0,
        "quality_flags_json": "{}",
        **overrides,
    }


def _select(spark, rows, *, fallback=False):
    return select_weather_intervals(
        spark.createDataFrame(rows, SCHEMA),
        warmup_start=WARMUP,
        end=WARMUP + 5 * HOUR,
        as_of_time=AS_OF,
        min_valid_coverage_fraction=0.8,
        allow_era5_precipitation_fallback=fallback,
    )


def test_selects_hourly_standard_before_era5_fallback_and_keeps_surface_runoff(spark):
    era5 = "reanalysis-era5-land"
    rows = [
        _row("old-checksum", source_revision=900),
        _row("current", source_revision=2, value=0.0, available_at=AS_OF),
        _row("future", value=88.0, available_at=AS_OF + HOUR),
        _row("era5-covered", product=era5, value=8.0, available_at=AS_OF),
        _row("poor-coverage", hour=1, valid_coverage_fraction=0.79),
        _row("era5-fallback", hour=1, product=era5, value=2.0),
        _row("now-overlap", hour=1, product="gauge_now_v8", value=13.0),
        _row("surface", hour=1, product=era5, variable="surface_runoff", value=3.0),
        _row("subsurface", hour=1, product=era5, variable="subsurface_runoff", value=5.0),
        _row("missing", hour=2, value=None),
        _row("shifted", hour=2.5, value=13.0),
        _row("wrong-unit", hour=2, unit="mm/h"),
        _row("wrong-level", hour=2, vertical_level="soil-1"),
        _row("wrong-valid-time", hour=2, valid_time=WARMUP + 2 * HOUR),
        _row("nan", hour=3, value=float("nan")),
        _row("inf", hour=3, value=float("inf")),
        _row("negative", hour=3, value=-2.0),
        _row("too-much-coverage", hour=3, valid_coverage_fraction=1.01),
        _row("excluded-end", hour=4),
        _row("before-warmup", hour=-1),
    ]
    chosen = {
        row.business_key_hash: (row.source_id, row.variable, row.value)
        for row in _select(spark, rows, fallback=True).collect()
    }
    assert chosen == {
        "current": ("gsmap", "precipitation", 0.0),
        "era5-fallback": ("era5_land", "precipitation", 2.0),
        "surface": ("era5_land", "surface_runoff", 3.0),
    }
    assert {
        row.business_key_hash for row in _select(spark, rows, fallback=False).collect()
    } == {"current", "surface"}


def test_equally_authoritative_conflicts_fail_and_equivalent_rows_deduplicate(spark):
    rows = [_row("b"), _row("a"), _row("a")]
    result = _select(spark, rows).collect()
    assert [row.business_key_hash for row in result] == ["a"]

    with pytest.raises(Exception, match="ambiguous equally authoritative hourly weather"):
        _select(spark, [*rows, _row("c", value=3.0)]).collect()
