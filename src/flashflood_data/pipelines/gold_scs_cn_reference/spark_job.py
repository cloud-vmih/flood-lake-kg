"""Fit bounded rainfall and moisture reference statistics from a pinned Silver snapshot."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import (
    select_antecedent_moisture,
    select_operational_rainfall,
    select_weather_intervals,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import BASIN, WEATHER, digest
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    JOB,
    RAIN_KIND,
    RAIN_WINDOWS,
    ReferenceRequest,
    expected_samples,
)
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

_ROOT = Path("/opt/flashflood")
_UTC = timezone.utc  # noqa: UP017 - Spark image compatibility.
_ACCURACY = 10_000


def _rain_stats(weather, request, policy):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    options = {
        "warmup_start": request.reference_start,
        "end": request.reference_end,
        "as_of_time": request.as_of_time,
        "min_valid_coverage_fraction": policy["minimum_weather_coverage"],
        "allow_pdir_now_fallback": policy["allow_pdir_now_fallback"],
    }
    precipitation = weather.where(F.col("variable") == "precipitation")
    if request.run_mode == "operational":
        selected = select_operational_rainfall(precipitation, **options)
    else:
        selected = select_weather_intervals(
            precipitation, **options,
            allow_era5_precipitation_fallback=policy["allow_era5_precipitation_fallback"],
        )
    selected = selected.select("basin_id", "valid_time", "value")
    clock = Window.partitionBy("basin_id").orderBy(F.unix_seconds("valid_time"))
    selected = selected.select("basin_id", *(
        F.when(F.count("value").over(frame) == hours, F.sum("value").over(frame))
        .alias(f"rain_{hours}")
        for hours in RAIN_WINDOWS
        for frame in (clock.rangeBetween(-(hours - 1) * 3600, 0),)
    ))
    return selected.groupBy("basin_id").agg(*(
        statistic
        for hours in RAIN_WINDOWS
        for statistic in (
            F.count(f"rain_{hours}").alias(f"samples_{hours}"),
            F.percentile_approx(f"rain_{hours}", 0.99, _ACCURACY).alias(f"p99_{hours}"),
        )
    ))


def _soil_stats(weather, request, policy):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    authority = Window.partitionBy("basin_id", "valid_time")
    candidates = select_antecedent_moisture(
        weather, start=request.reference_start, end=request.reference_end,
        as_of_time=request.as_of_time, minimum_coverage=policy["minimum_weather_coverage"],
    ).where(F.unix_micros("valid_time") % 3_600_000_000 == 0)
    # One equally authoritative value per hour. Conflicting tied observations are excluded.
    hourly = candidates.withColumn("latest", F.max("available_at").over(authority)).where(
        F.col("available_at") == F.col("latest")
    ).groupBy("basin_id", "valid_time").agg(
        F.min("value").alias("value"), F.max("value").alias("max_value"),
    ).where(F.col("value") == F.col("max_value"))
    local_month = F.month(F.from_utc_timestamp("valid_time", "Asia/Ho_Chi_Minh"))
    season = F.element_at(F.array(*(F.lit(name) for name in ("DJF", "MAM", "JJA", "SON"))),
                          (local_month % 12 / 3).cast("int") + 1)
    return hourly.withColumn("season", season).groupBy("basin_id", "season").agg(
        F.count("value").alias("samples"),
        F.percentile_approx("value", [0.33, 0.67], _ACCURACY).alias("quantiles"),
    )


def _reference_rows(spark, manager, plan, pins):
    from pyspark.sql import functions as F

    request = ReferenceRequest.model_validate(plan["request"])
    basin_ids = plan["basin_ids"]
    weather = manager.read(spark, pins[WEATHER]).where(
        (F.col("basin_version") == plan["basin_version"]) & F.col("basin_id").isin(*basin_ids)
        & (F.col("valid_time") >= request.reference_start)
        & (F.col("valid_time") < request.reference_end)
    )
    rain = {row.basin_id: row for row in _rain_stats(weather, request, plan["policy"]).collect()}
    soil = {(row.basin_id, row.season): row for row in
            _soil_stats(weather, request, plan["policy"]).collect()}
    bounds = {field: plan["request"][field] for field in (
        "reference_start", "reference_end", "as_of_time", "run_mode",
    )}
    counts = expected_samples(request.reference_start, request.reference_end)
    rows = []
    for basin in basin_ids:
        for (kind, hours, season), expected in counts.items():
            if kind == RAIN_KIND:
                aggregate = rain.get(basin)
                samples = aggregate[f"samples_{hours}"] if aggregate else 0
                p99 = aggregate[f"p99_{hours}"] if aggregate else None
                q33, q67 = None, None
                minimum = request.minimum_rain_samples
                usable = p99 is not None and p99 > 0
            else:
                aggregate = soil.get((basin, season))
                samples = aggregate.samples if aggregate else 0
                q33, q67 = aggregate.quantiles if aggregate else (None, None)
                p99 = None
                minimum = request.minimum_moisture_samples
                usable = q33 is not None and q67 is not None
            coverage = samples / expected if expected else 0.0
            passed = usable and samples >= minimum and coverage >= request.minimum_reference_coverage
            rows.append({
                "reference_id": "ref-" + digest([plan["reference_set_id"], basin, kind, hours, season]),
                "reference_set_id": plan["reference_set_id"],
                "basin_id": basin,
                "basin_version": plan["basin_version"],
                "reference_kind": kind,
                "window_hours": hours,
                "season": season,
                **bounds,
                "rain_source_policy_id": plan["policy"]["rain_source_policy_id"],
                "weather_snapshot_id": pins[WEATHER].snapshot_id,
                "minimum_weather_coverage": plan["policy"]["minimum_weather_coverage"],
                "minimum_reference_coverage": request.minimum_reference_coverage,
                "minimum_samples": minimum,
                "sample_count": samples,
                "expected_count": expected,
                "coverage_fraction": coverage,
                "p99_mm": p99 if passed else None,
                "q33_m3m3": q33 if passed else None,
                "q67_m3m3": q67 if passed else None,
                "quality_status": "passed" if passed else "warning",
                "pipeline_run_id": plan["reference_set_id"],
            })
    return rows


def run(request) -> SparkApplicationResult:
    if request.pipeline != JOB or len(request.arguments) != 1:
        raise ValueError("invalid Gold SCS-CN reference Spark request")
    plan = json.loads(request.arguments[0])
    pins = {pin.table: pin for pin in request.snapshots}
    if set(pins) != {BASIN, WEATHER} or len(request.snapshots) != 2 or not plan["basin_ids"]:
        raise ValueError("reference build requires pinned basin topology and weather")
    runtime = load_spark_runtime_config(_ROOT / "config/spark/local.yaml")
    spark = build_spark_session(
        request.application_id, config=runtime, pipeline=JOB,
        pipeline_run_id=request.pipeline_run_id, build_signature=request.build_signature,
    )
    try:
        manager = SparkSnapshotManager(runtime.catalog_name)
        rows = _reference_rows(spark, manager, plan, pins)
        put_json_manifest(
            request.output_manifest_uri,
            json.dumps({"build_signature": request.build_signature, "rows": rows}, allow_nan=False),
            now=datetime.now(_UTC), endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ["AWS_ACCESS_KEY_ID"], secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
    finally:
        spark.stop()
    return SparkApplicationResult(request.application_id, "succeeded", request.output_manifest_uri)
