"""Select exact hourly weather intervals from a pinned Silver snapshot."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from functools import partial
from itertools import groupby
from math import isfinite
from typing import TYPE_CHECKING

from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import GFS_SURFACE, is_gfs_runoff

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_HOUR_MICROS = 3_600_000_000
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)  # noqa: UP017 - Spark uses Python 3.10.
WEATHER_TIME_FIELDS = ("window_start", "window_end", "valid_time", "available_at", "model_run_time")
STANDARD = ("gsmap", "gauge_standard_v8")
ERA5_LAND = ("era5_land", "reanalysis-era5-land")
GSMAP_NOW = ("gsmap", "gauge_now_v8")
PDIR_NOW = ("pdir_now", "pdir_now_hourly")
REPLAY_RAINFALL_SOURCES = (STANDARD, ERA5_LAND)


def eligible_moisture_rows(rows, *, start, end, as_of_time, minimum_coverage):
    """Keep every eligible ERA5 revision so event-open availability can be respected."""
    return [row for row in rows if (
        (row["source_id"], row["source_product"]) == ERA5_LAND
        and (row["variable"], row["vertical_level"], row["unit"], row["value_kind"])
        == ("soil_moisture", "layer_1", "m3/m3", "instantaneous")
        and start <= row["valid_time"] < end and row["available_at"] <= as_of_time
        and row["source_revision"] >= 0 and row.get("model_run_time") is None
        and row["value"] is not None and 0 <= row["value"] <= 1
        and minimum_coverage <= row["valid_coverage_fraction"] <= 1
    )]


def select_antecedent_moisture(frame, *, start, end, as_of_time, minimum_coverage):
    from pyspark.sql import functions as F

    return frame.where(
        (F.col("source_id") == ERA5_LAND[0]) & (F.col("source_product") == ERA5_LAND[1])
        & (F.col("variable") == "soil_moisture") & (F.col("vertical_level") == "layer_1")
        & (F.col("unit") == "m3/m3") & (F.col("value_kind") == "instantaneous")
        & (F.col("valid_time") >= F.lit(start)) & (F.col("valid_time") < F.lit(end))
        & (F.col("available_at") <= F.lit(as_of_time)) & (F.col("source_revision") >= 0)
        & F.col("model_run_time").isNull() & F.col("value").between(0, 1)
        & F.col("valid_coverage_fraction").between(minimum_coverage, 1)
    )


def _validate_bounds(warmup_start, end, as_of_time, minimum):
    if any(timestamp.utcoffset() != timedelta(0) for timestamp in (warmup_start, end, as_of_time)):
        raise ValueError("Gold weather bounds and as-of must be timezone-aware UTC timestamps")
    if warmup_start >= end or not 0 < minimum <= 1:
        raise ValueError("invalid Gold weather bounds or coverage requirement")


def operational_sources(allow_pdir_now_fallback):
    sources = {
        (*GSMAP_NOW, "precipitation"): 0,
        (*ERA5_LAND, "surface_runoff"): 0,
        (*GFS_SURFACE, "surface_runoff"): 0,
    }
    if allow_pdir_now_fallback:
        sources[(*PDIR_NOW, "precipitation")] = 1
    return sources


def operational_weather_rows(
    rows,
    *,
    warmup_start: datetime,
    end: datetime,
    as_of_time: datetime,
    min_valid_coverage_fraction: float,
    allow_pdir_now_fallback: bool,
):
    """Apply the same interval and revision policy in Spark and Gold's live receipt check."""
    _validate_bounds(warmup_start, end, as_of_time, min_valid_coverage_fraction)
    sources = operational_sources(allow_pdir_now_fallback)
    revisions = defaultdict(list)
    forecast = []
    for row in rows:
        source = (row["source_id"], row["source_product"], row["variable"])
        start, stop = row["window_start"], row["window_end"]
        if (
            source not in sources
            or (row["vertical_level"], row["unit"], row["value_kind"])
            != ("surface", "mm", "interval_sum")
            or start < warmup_start
            or stop >= end
            or stop > as_of_time
            or stop != row["valid_time"]
            or stop - start != timedelta(hours=1)
            or start.minute or start.second or start.microsecond
            or row["available_at"] > as_of_time
            or row["source_revision"] < 0
        ):
            continue
        cycle = row["model_run_time"]
        if is_gfs_runoff(row):
            if cycle is not None and cycle <= start and cycle <= row["available_at"]:
                forecast.append(row)
            continue
        if cycle is not None:
            continue
        interval = (row["basin_id"], row["basin_version"], row["variable"], start, stop)
        revisions[interval, sources[source]].append(row)

    selected = {}
    for (interval, priority), candidates in sorted(revisions.items()):
        if interval in selected:
            continue
        latest = max(row["available_at"] for row in candidates)
        current = [row for row in candidates if row["available_at"] == latest]
        usable = []
        for row in current:
            value, coverage = row["value"], row["valid_coverage_fraction"]
            if (
                value is not None and isfinite(value) and value >= 0
                and min_valid_coverage_fraction <= coverage <= 1.0
            ):
                usable.append(row)
        if not usable:
            continue
        if len({(row["value"], row["valid_coverage_fraction"]) for row in usable}) > 1:
            raise ValueError("ambiguous equally authoritative hourly weather")
        selected[interval] = min(
            usable,
            key=lambda row: (
                row["business_key_hash"], row["source_slice_id"], row["quality_flags_json"],
                row["source_grid_version"], row["source_cycle_id"], row["source_revision"],
            ),
        )
    return [*selected.values(), *forecast]


def _select_partition(items, options):
    for _, basin_rows in groupby(items, key=lambda row: row.basin_id):
        rows = []
        for item in basin_rows:
            row = item.asDict()
            for field in WEATHER_TIME_FIELDS:
                value = row[field]
                row[field] = None if value is None else _EPOCH + timedelta(microseconds=value)
            rows.append(row)
        for row in operational_weather_rows(rows, **options):
            yield tuple(row.values())


def select_operational_rainfall(
    frame: DataFrame,
    *,
    warmup_start: datetime,
    end: datetime,
    as_of_time: datetime,
    min_valid_coverage_fraction: float,
    allow_pdir_now_fallback: bool,
) -> DataFrame:
    """Select satellite rainfall and retain eligible runoff for window-level selection."""
    from pyspark.sql import functions as F

    _validate_bounds(warmup_start, end, as_of_time, min_valid_coverage_fraction)
    options = {
        "warmup_start": warmup_start,
        "end": end,
        "as_of_time": as_of_time,
        "min_valid_coverage_fraction": min_valid_coverage_fraction,
        "allow_pdir_now_fallback": allow_pdir_now_fallback,
    }
    sources = operational_sources(allow_pdir_now_fallback)
    candidates = frame.where(
        F.col("source_id").isin(*{source[0] for source in sources})
        & (F.col("window_start") >= F.lit(warmup_start))
        & (F.col("window_end") < F.lit(end))
        & (F.col("available_at") <= F.lit(as_of_time))
    )
    # Spark's Python converter uses the worker timezone. Use UTC epoch microseconds.
    ordered = candidates.withColumns({
        field: F.unix_micros(field) for field in WEATHER_TIME_FIELDS
    }).repartition("basin_id").sortWithinPartitions("basin_id")
    return frame.sparkSession.createDataFrame(
        ordered.rdd.mapPartitions(partial(_select_partition, options=options)), frame.schema,
    )


def select_weather_intervals(
    frame: DataFrame,
    *,
    warmup_start: datetime,
    end: datetime,
    as_of_time: datetime,
    min_valid_coverage_fraction: float,
    allow_era5_precipitation_fallback: bool,
    allow_pdir_now_fallback: bool = False,
) -> DataFrame:
    """Return one available, eligible amount per basin, signal and exact hourly window.

    `end` is exclusive for target timestamps. Keep the complete original input
    record for provenance. Numeric source revision is a payload fingerprint
    and only the recorded availability determines revision recency.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    _validate_bounds(warmup_start, end, as_of_time, min_valid_coverage_fraction)

    def source(identity: tuple[str, str]):
        source_id, product = identity
        return (F.col("source_id") == source_id) & (F.col("source_product") == product)

    rainfall = F.col("variable") == "precipitation"
    standard = source(STANDARD)
    pdir = source(PDIR_NOW)
    era5 = source(ERA5_LAND)
    surface_runoff = F.col("variable") == "surface_runoff"
    pdir_rain = pdir & rainfall & F.lit(allow_pdir_now_fallback) & F.col("model_run_time").isNull()
    supported = (
        (standard & rainfall) | pdir_rain
        | (era5 & (surface_runoff | (rainfall & F.lit(allow_era5_precipitation_fallback))))
    )
    start_us = F.unix_micros("window_start")
    end_us = F.unix_micros("window_end")
    coverage = F.col("valid_coverage_fraction")
    value = F.col("value")
    eligible = frame.where(
        supported
        & (F.col("vertical_level") == "surface")
        & (F.col("unit") == "mm")
        & (F.col("value_kind") == "interval_sum")
        & (F.col("window_start") >= F.lit(warmup_start))
        & (F.col("window_end") < F.lit(end))
        & (F.col("valid_time") == F.col("window_end"))
        & (end_us - start_us == _HOUR_MICROS)
        & (start_us % _HOUR_MICROS == 0)
        & (F.col("available_at") <= F.lit(as_of_time))
        & (F.col("source_revision") >= 0)
        & coverage.between(min_valid_coverage_fraction, 1.0)
        & value.isNotNull()
        & ~F.isnan(value)
        & (value >= 0.0)
        & (value < float("inf"))
    )
    window = Window.partitionBy("basin_id", "basin_version", "variable", "window_start")
    authoritative = eligible.withColumn(
        "_authority",
        F.dense_rank().over(
            window.orderBy(
                F.when(standard, 0).when(pdir, 1).otherwise(2), F.col("available_at").desc(),
            )
        ),
    ).where(F.col("_authority") == 1)

    # IDs provide stable selection only after tied candidates agree on the
    # physical amount and coverage; different amounts require reconciliation.
    conflict = (F.min(value).over(window) != F.max(value).over(window)) | (
        F.min(coverage).over(window) != F.max(coverage).over(window)
    )
    return (
        authoritative.withColumn("_conflict", conflict).where(
            F.when(
                F.col("_conflict"),
                F.raise_error(F.lit("ambiguous equally authoritative hourly weather")),
            ).otherwise(True)
        )
        .withColumn(
            "_choice",
            F.row_number().over(
                window.orderBy(
                    "business_key_hash", "source_slice_id", "quality_flags_json"
                )
            ),
        )
        .where(F.col("_choice") == 1)
        .select(*frame.columns)
    )
