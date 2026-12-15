"""Prepare bounded Silver inputs and score Gold assessment windows."""

import json
import os
import traceback
from datetime import datetime, timedelta, timezone
from functools import partial
from hashlib import sha256
from itertools import groupby
from pathlib import Path

from flashflood_data.pipelines.gold_basin_flood_assessment.config import AssessmentConfig
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import (
    WEATHER_TIME_FIELDS,
    select_antecedent_moisture,
    select_operational_rainfall,
    select_weather_intervals,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    INPUTS,
    JOB,
    REFERENCE,
    STAGING_NAMESPACE,
    WEATHER,
    AssessmentRequest,
)
from flashflood_data.shared.replay_contract import REPLAY_RAINFALL_POLICY
from flashflood_data.shared.spark.manifest import put_json_manifest
from flashflood_data.shared.spark.models import SparkApplicationResult, load_spark_runtime_config
from flashflood_data.shared.spark.parquet_staging import (
    CHECKPOINT_ROOT,
    read_dataset,
    write_dataset,
)
from flashflood_data.shared.spark.session import build_spark_session
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

STAGE_INPUTS = "stage_weather_windows"
STAGE_COMPUTE = "compute_assessment"
_RUNTIME_CONFIG = Path("/opt/flashflood/config/spark/local.yaml")
_UTC = timezone.utc  # noqa: UP017 - Spark workers use Python 3.10.
_EPOCH = datetime(1970, 1, 1, tzinfo=_UTC)
_BASIN_KEYS = ("basin_id", "basin_version")
_CN_FIELDS = ("cn_i", "cn_ii", "cn_iii", "cn_build_version", "cn_coverage_fraction", "cn_quality_status")


def _plan_from_request(request):
    if request.pipeline != JOB or len(request.arguments) != 2:
        raise ValueError("invalid Gold assessment Spark request")
    stage, payload = request.arguments
    if stage not in (STAGE_INPUTS, STAGE_COMPUTE):
        raise ValueError(f"unknown Gold assessment Spark stage: {stage}")
    plan = json.loads(payload)
    pins = {pin.table: pin for pin in request.snapshots}
    expected_pins = {*INPUTS, REFERENCE} if plan.get("reference_set_id") else set(INPUTS)
    if (
        len(request.snapshots) != len(expected_pins)
        or set(pins) != expected_pins
        or plan["pins"] != {name: pin.snapshot_id for name, pin in pins.items()}
    ):
        raise ValueError("Gold assessment Spark plan snapshot pins do not match its request")
    basins = plan["basin_ids"]
    if not basins or len(set(basins)) != len(basins):
        raise ValueError("Gold assessment Spark plan needs unique basin IDs")
    previous = plan.get("previous")
    if stage == STAGE_COMPUTE:
        if (
            not isinstance(previous, dict)
            or previous.get("stage") != STAGE_INPUTS
            or set(previous.get("datasets", {})) != {"basins", "weather"}
        ):
            raise ValueError("Gold compute requires a completed weather staging receipt")
    elif previous is not None:
        raise ValueError("Gold weather staging does not consume a previous stage")
    return (
        stage,
        plan,
        pins,
        AssessmentRequest.model_validate(plan["request"]),
        AssessmentConfig.model_validate(plan["config"]),
    )


def _stage_frames(spark, manager, pins, plan, request, config):
    from pyspark.sql import functions as F

    allowed_ids = tuple(plan["basin_ids"])
    basin_version = plan["basin_version"]
    basins = (
        manager.read(spark, pins[BASIN])
        .where(
            (F.col("basin_version") == basin_version)
            & (F.col("hydrobasins_level") == 12)
            & F.col("basin_id").isin(*allowed_ids)
        )
        .select(*_BASIN_KEYS)
    )
    cn = manager.read(spark, pins[CURVE_NUMBER]).where(
        (F.col("basin_version") == basin_version)
        & (F.col("cn_build_version") == plan["cn_build_version"])
        & F.col("basin_id").isin(*allowed_ids)
    )
    usable_cn = (
        F.col("coverage_fraction").between(config.minimum_cn_coverage, 1.0)
        & (F.col("cn_ii") > 0)
        & (F.col("cn_ii") <= 100.0)
        & F.col("quality_status").isin("passed", "warning")
    )
    extra_cn = [F.when(usable_cn, F.col(field)).alias(field) if field in cn.columns
                else F.lit(None).cast("double").alias(field) for field in ("cn_i", "cn_iii")]
    cn = cn.select(
        *_BASIN_KEYS,
        "cn_build_version",
        F.when(usable_cn, F.col("cn_ii")).alias("cn_ii"),
        *extra_cn,
        F.col("coverage_fraction").alias("cn_coverage_fraction"),
        F.col("quality_status").alias("cn_quality_status"),
    )
    basin_inputs = basins.join(cn, list(_BASIN_KEYS), "left")
    counts = basin_inputs.agg(
        F.count("*").alias("rows"), F.countDistinct("basin_id").alias("ids"),
    ).first()
    if counts.rows != len(allowed_ids) or counts.ids != len(allowed_ids):
        raise ValueError("pinned Gold Basin and CN snapshots do not contain the planned grain")

    weather = manager.read(spark, pins[WEATHER]).where(
        (F.col("basin_version") == basin_version) & F.col("basin_id").isin(*allowed_ids)
    )
    moisture = None
    if REFERENCE in pins and "seasonal_reference" not in plan:
        reference = manager.read(spark, pins[REFERENCE]).where(
            (F.col("reference_set_id") == plan["reference_set_id"])
            & (F.col("basin_version") == basin_version)
            & F.col("basin_id").isin(*allowed_ids)
            & (F.col("quality_status") == "passed")
        )
        refs = reference.groupBy(*_BASIN_KEYS).agg(F.collect_list(F.struct(
            "reference_kind", "reference_id", "window_hours", "season",
            "p99_mm", "q33_m3m3", "q67_m3m3",
            F.lit(plan["reference_end"]).alias("reference_end"),
            F.lit(plan["reference_published_at"]).alias("reference_published_at"),
        )).alias("reference_rows"))
        basin_inputs = basin_inputs.join(refs, list(_BASIN_KEYS), "left")
        if config.moisture_enabled:
            moisture = select_antecedent_moisture(
                weather, start=request.warmup_start - timedelta(hours=config.moisture_max_age_hours),
                end=request.end, as_of_time=request.as_of_time,
                minimum_coverage=config.minimum_weather_coverage,
            )
    options = {
        "warmup_start": request.warmup_start,
        "end": request.end,
        "as_of_time": request.as_of_time,
        "min_valid_coverage_fraction": config.minimum_weather_coverage,
    }
    if request.run_mode == "operational":
        weather = select_operational_rainfall(
            weather, **options, allow_pdir_now_fallback=config.allow_pdir_now_fallback,
        )
    else:
        replay_weather = plan.get("rainfall_source_policy") == REPLAY_RAINFALL_POLICY
        weather = select_weather_intervals(
            weather, **options,
            allow_era5_precipitation_fallback=replay_weather or config.allow_era5_precipitation_fallback,
            allow_pdir_now_fallback=not replay_weather and config.allow_pdir_now_fallback,
        )
    if moisture is not None:
        weather = weather.unionByName(moisture)
    return {"basins": basin_inputs, "weather": weather}


def _json_datetime(value: object) -> str:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Gold assessment output timestamps must be timezone aware")
        return value.astimezone(_UTC).isoformat()
    raise TypeError(f"cannot encode Gold assessment value of type {type(value).__name__}")


def _score_partition(items, *, targets, dry_gap_hours, initial_abstraction_ratio, run_mode,
                     window_hours, moisture_enabled, moisture_max_age_hours, as_of_time,
                     minimum_weather_coverage,
                     include_threshold_profile=False, dry_gap_policy=None, seasonal=False):
    from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin

    for _, chunk in groupby(items, key=lambda row: row.basin_id):
        weather = []
        reference_rows = ()
        for item in chunk:
            row = item.asDict(recursive=True)
            basin = {field: row.pop(field) for field in _CN_FIELDS}
            basin.update({field: row[field] for field in _BASIN_KEYS})
            reference_rows = row.pop("reference_rows", None) or ()
            if row["variable"] is not None:
                for field in WEATHER_TIME_FIELDS:
                    instant = row[field]
                    row[field] = None if instant is None else _EPOCH + timedelta(microseconds=instant)
                weather.append(row)
        rain_refs = {}
        moisture_refs = {}
        for ref in reference_rows:
            if ref["reference_kind"] == "rain_p99":
                key, mapping = ref["window_hours"], rain_refs
            else:
                key, mapping = ref["season"], moisture_refs
            if key in mapping:
                raise ValueError("Gold reference has multiple rows for one basin, season or window")
            mapping[key] = ref
        outputs = score_basin(
            basin,
            weather,
            targets,
            dry_gap_hours=dry_gap_hours,
            initial_abstraction_ratio=initial_abstraction_ratio,
            dry_gap_policy=dry_gap_policy,
            run_mode=run_mode,
            window_hours=window_hours,
            rain_references=None if seasonal else rain_refs,
            moisture_references=moisture_refs,
            moisture_enabled=moisture_enabled,
            moisture_max_age_hours=moisture_max_age_hours,
            as_of_time=as_of_time,
            include_threshold_profile=include_threshold_profile,
            minimum_weather_coverage=minimum_weather_coverage,
        )
        for row in outputs:
            yield (json.dumps(row, default=_json_datetime, sort_keys=True, allow_nan=False),)


def _compute_frame(spark, basins, weather, request, config, *, seasonal=False):
    from pyspark.sql import functions as F

    # Spark's Python timestamp converter uses the worker process timezone.
    # Carry UTC epoch microseconds across that boundary instead.
    weather = weather.withColumns({field: F.unix_micros(field) for field in WEATHER_TIME_FIELDS})
    ordered = (
        basins.join(weather, list(_BASIN_KEYS), "left")
        .repartition("basin_id")
        .sortWithinPartitions("basin_id", "window_start", "variable", "source_slice_id")
    )
    payloads = ordered.rdd.mapPartitions(
        partial(
            _score_partition,
            targets=request.targets,
            dry_gap_hours=config.dry_gap_hours,
            initial_abstraction_ratio=config.initial_abstraction_ratio,
            dry_gap_policy=config.retrospective_dry_gap,
            run_mode=request.run_mode,
            window_hours=config.window_hours,
            moisture_enabled=config.moisture_enabled,
            moisture_max_age_hours=config.moisture_max_age_hours,
            as_of_time=request.as_of_time,
            minimum_weather_coverage=config.minimum_weather_coverage,
            include_threshold_profile=seasonal or config.classification_thresholds_file is not None,
            seasonal=seasonal,
        )
    )
    return spark.createDataFrame(payloads, "payload_json string")


def execute_stage(spark, manager, request, *, checkpoint_root=CHECKPOINT_ROOT):
    stage, plan, pins, assessment_request, config = _plan_from_request(request)
    if stage == STAGE_INPUTS:
        frames = _stage_frames(spark, manager, pins, plan, assessment_request, config)
    else:
        inputs = {
            name: read_dataset(
                spark, checkpoint_root, request.build_signature, STAGE_INPUTS, name, receipt,
                namespace=STAGING_NAMESPACE,
            )
            for name, receipt in plan["previous"]["datasets"].items()
        }
        frames = {
            "assessments": _compute_frame(
                spark, inputs["basins"], inputs["weather"], assessment_request, config,
                seasonal="seasonal_reference" in plan,
            ),
        }
    receipts = {
        name: write_dataset(
            frame, checkpoint_root, request.build_signature, stage, name, namespace=STAGING_NAMESPACE,
        )
        for name, frame in frames.items()
    }
    return {
        "request_checksum": sha256(request.to_json().encode()).hexdigest(),
        "stage": stage,
        "datasets": receipts,
    }


def run(request) -> SparkApplicationResult:
    spark = None
    try:
        runtime = load_spark_runtime_config(_RUNTIME_CONFIG)
        spark = build_spark_session(
            request.application_id,
            config=runtime,
            pipeline=request.pipeline,
            pipeline_run_id=request.pipeline_run_id,
            build_signature=request.build_signature,
        )
        receipt = execute_stage(spark, SparkSnapshotManager(runtime.catalog_name), request)
        put_json_manifest(
            request.output_manifest_uri,
            json.dumps(receipt, sort_keys=True, separators=(",", ":"), allow_nan=False),
            now=datetime.now(_UTC),
            endpoint=os.environ["MINIO_ENDPOINT"],
            access_key=os.environ.get("MINIO_ROOT_USER") or os.environ["AWS_ACCESS_KEY_ID"],
            secret_key=os.environ.get("MINIO_ROOT_PASSWORD") or os.environ["AWS_SECRET_ACCESS_KEY"],
            region=os.environ.get("AWS_REGION", "us-east-1"),
        )
        return SparkApplicationResult(request.application_id, "succeeded", request.output_manifest_uri)
    except Exception as error:  # noqa: BLE001 - Spark gateway translates domain failures.
        traceback.print_exc()
        return SparkApplicationResult(
            request.application_id,
            "failed",
            None,
            error_code="gold_basin_flood_assessment_" + type(error).__name__.lower(),
        )
    finally:
        if spark is not None:
            spark.stop()
