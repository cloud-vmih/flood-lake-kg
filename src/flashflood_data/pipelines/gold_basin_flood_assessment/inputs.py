"""Select exact historical weather intervals from a pinned Silver snapshot."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

_HOUR_MICROS = 3_600_000_000
STANDARD = ("gsmap", "gauge_standard_v8")
ERA5_LAND = ("era5_land", "reanalysis-era5-land")


def select_weather_intervals(
    frame: DataFrame,
    *,
    warmup_start: datetime,
    end: datetime,
    as_of_time: datetime,
    min_valid_coverage_fraction: float,
    allow_era5_precipitation_fallback: bool,
) -> DataFrame:
    """Return one available, eligible amount per basin, signal and exact hourly window.

    `end` is exclusive for target timestamps. Keep the complete original input
    record for provenance. Numeric source revision is a payload fingerprint
    and only the recorded availability determines revision recency.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if any(
        timestamp.utcoffset() != timedelta(0)
        for timestamp in (warmup_start, end, as_of_time)
    ):
        raise ValueError("Gold weather bounds and as-of must be timezone-aware UTC timestamps")
    if warmup_start >= end or not 0 < min_valid_coverage_fraction <= 1:
        raise ValueError("invalid Gold weather bounds or coverage requirement")

    def source(identity: tuple[str, str]):
        source_id, product = identity
        return (F.col("source_id") == source_id) & (F.col("source_product") == product)

    rainfall = F.col("variable") == "precipitation"
    standard = source(STANDARD)
    era5 = source(ERA5_LAND)
    surface_runoff = F.col("variable") == "surface_runoff"
    supported = (standard & rainfall) | (
        era5 & (surface_runoff | (rainfall & F.lit(allow_era5_precipitation_fallback)))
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
            window.orderBy(F.when(standard, 0).otherwise(1), F.col("available_at").desc())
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
