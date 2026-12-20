"""Compare rainy-season Live decisions on the same inputs for one basin."""

import json
import os
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path

from fastapi import APIRouter, Request, Response
from pydantic import AwareDatetime
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from flashflood_data.live.grid_cache import trial_key
from flashflood_data.live.threshold_policy import decision, rainfall_excess_decision, read_reference
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import (
    PDIR_NOW,
    WEATHER_TIME_FIELDS,
    operational_weather_rows,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import LIVE_DEADLINE
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import _profile
from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import GFS_SURFACE, HOUR
from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin
from flashflood_data.pipelines.gold_scs_cn_reference.models import RAIN_WINDOWS, VIETNAM
from flashflood_data.serving.impact.api import BasinId, Identifier, Repository
from flashflood_data.serving.trino import ServingUnavailable, sql_text, weather_snapshot

router = APIRouter(prefix="/api/v1")


@cache
def load_reference():
    return read_reference()


def _time_sql(value):
    return f"from_iso8601_timestamp({sql_text(value.isoformat())})"


def read_inputs(trino, reference, basin_id, target, cutoff, snapshot):
    basin_version = sql_text(reference["basin_version"])
    basin = sql_text(basin_id)
    build = sql_text(reference["cn_build_version"])
    cn_snapshot = int(reference["cn_snapshot"])
    cn_rows = trino.query(f"""
        SELECT cn_build_version, coverage_fraction AS cn_coverage_fraction,
            quality_status AS cn_quality_status,
            CASE WHEN coverage_fraction BETWEEN {reference["minimum_cn_coverage"]} AND 1
                AND quality_status IN ('passed', 'warning')
                AND cn_ii > 0 AND cn_ii <= 100 THEN cn_ii END AS cn_ii
        FROM lakehouse.silver.basin_curve_number FOR VERSION AS OF {cn_snapshot}
        WHERE basin_id = {basin} AND basin_version = {basin_version} AND cn_build_version = {build}
    """, max_rows=1)
    cn = cn_rows[0] if cn_rows else {
        "cn_build_version": reference["cn_build_version"], "cn_ii": None,
        "cn_coverage_fraction": None, "cn_quality_status": None,
    }
    basin_row = {"basin_id": basin_id, "basin_version": reference["basin_version"], **cn}
    start = target - timedelta(hours=reference["warmup_hours"])
    times = ", ".join(f"to_iso8601(at_timezone({name}, 'UTC')) AS {name}" for name in WEATHER_TIME_FIELDS)
    pdir = ", ".join(sql_text(value) for value in PDIR_NOW)
    gfs = ", ".join(sql_text(value) for value in GFS_SURFACE)
    weather = trino.query(f"""
        SELECT basin_id, basin_version, source_id, source_product, variable, vertical_level,
            unit, value_kind, value, valid_coverage_fraction, source_grid_version, source_revision,
            business_key_hash, source_slice_id, source_cycle_id, quality_flags_json, {times}
        FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {int(snapshot)}
        WHERE basin_id = {basin} AND basin_version = {basin_version}
          AND window_start >= {_time_sql(start)} AND window_end <= {_time_sql(target)}
          AND available_at <= {_time_sql(cutoff)}
          AND window_start = date_trunc('hour', window_start)
          AND window_end = date_add('hour', 1, window_start)
          AND ((ROW(source_id, source_product) = ROW({pdir}) AND variable = 'precipitation')
            OR (ROW(source_id, source_product) = ROW({gfs}) AND variable = 'surface_runoff'
                AND window_start >= {_time_sql(target - 6 * HOUR)}))
    """, max_rows=512)
    for row in weather:
        for field in WEATHER_TIME_FIELDS:
            if row[field] is not None:
                row[field] = datetime.fromisoformat(row[field]).astimezone(UTC)
    return basin_row, operational_weather_rows(
        weather, warmup_start=start, end=target + HOUR, as_of_time=cutoff,
        min_valid_coverage_fraction=reference["minimum_weather_coverage"],
        allow_pdir_now_fallback=True,
    )


def trial_signals(reference, basin, weather, target, cutoff):
    candidates = reference["thresholds"][basin["basin_id"]]
    rows = score_basin(
        basin, weather, (target,), window_hours=RAIN_WINDOWS, run_mode="operational",
        dry_gap_hours=reference["dry_gap_hours"], initial_abstraction_ratio=reference["initial_abstraction_ratio"],
        as_of_time=cutoff, minimum_weather_coverage=reference["minimum_weather_coverage"],
    )

    def compare(name, value, refs):
        # The whole evidence chain matters for mưa dư, including its initialization.
        profile = (tuple(reference["profiles"][name]),)
        threshold = candidates.get(name) if _profile(refs) == profile else None
        return {
            "value_mm": value, "threshold_mm": threshold,
            "exceeds": value >= threshold if threshold is not None and value is not None else None,
        }

    rainfall = {}
    for row in rows:
        refs = row["source_refs"]
        hours = row["window_hours"]
        rain = [item["rainfall"] for item in refs["hours"]]
        rainfall[str(hours)] = compare(f"rain_{hours}h_mm", row["rainfall_mm"], rain)
        if hours == 3:
            reason_codes = row["reason_codes"]
            excess = compare("excess_3h_mm", row["excess_rainfall_mm"], [*refs["storm_warmup"], *rain])
            runoff = compare("runoff_3h_mm", row["runoff_mm"], [item["runoff"] for item in refs["hours"]])
    return {
        **decision(excess["exceeds"], runoff["exceeds"]),
        "rainfall_excess_policy": rainfall_excess_decision(
            {hours: signal["exceeds"] for hours, signal in rainfall.items()}, excess["exceeds"],
        ),
        "reason_codes": reason_codes,
        "rainfall": rainfall, "excess": excess, "runoff": runoff,
    }


def read_trial(trino, reference, scope_id, basin_id, now):
    if scope_id != reference["scope_id"] or basin_id not in reference["thresholds"]:
        return {"status": "OUTSIDE_SCOPE"}
    target = (now.astimezone(UTC) - LIVE_DEADLINE).replace(minute=0, second=0, microsecond=0)
    if target.astimezone(VIETNAM).month not in reference["months"]:
        return {"status": "OUT_OF_SEASON"}
    snapshot = weather_snapshot(trino)
    if snapshot is None:
        return {"status": "NO_DATA"}
    cutoff = target + LIVE_DEADLINE
    basin, weather = read_inputs(trino, reference, basin_id, target, cutoff, snapshot)
    return {
        "status": "EXPERIMENTAL", "publication": "SILVER", "threshold_version": reference["version"],
        "basin_id": basin_id,
        "dry_gap_hours": reference["dry_gap_hours"], "target_time": target.isoformat(),
        "as_of_time": cutoff.isoformat(), "weather_snapshot_id": str(snapshot),
        **trial_signals(reference, basin, weather, target, cutoff),
    }


async def _scope_trial(request, scope_id, *, demo_target=None):
    if os.getenv("DASHBOARD_LIVE_TRIAL_ENABLED", "false").lower() != "true":
        return {"status": "DISABLED"}
    reference = load_reference()
    if scope_id != reference["scope_id"]:
        return {"status": "OUTSIDE_SCOPE"}
    now = datetime.now(UTC)
    if demo_target is not None:
        directory = Path(os.getenv("DASHBOARD_LIVE_TRIAL_DEMO_DIR", "/opt/live-trial-demo"))
        path = directory / f"{demo_target.astimezone(UTC):%Y%m%dT%H%M%SZ}.json"
        try:
            trial = json.loads(await run_in_threadpool(path.read_bytes))
        except FileNotFoundError:
            return {"status": "NO_DATA"}
        if (trial.get("publication") == "DEMO" and trial["scope_id"] == scope_id
                and trial["threshold_version"] == reference["version"]
                and datetime.fromisoformat(trial["target_time"]) == demo_target):
            return trial
        return {"status": "UNAVAILABLE"}
    if now.astimezone(VIETNAM).month not in reference["months"]:
        return {"status": "OUT_OF_SEASON", "basin_version": reference["basin_version"]}
    redis = getattr(request.app.state, "grid_redis", None)
    if redis is not None:
        try:
            payload = await redis.get(trial_key(scope_id))
        except RedisError:
            payload = None
        if payload:
            trial = json.loads(payload)
            if (trial["threshold_version"] == reference["version"]
                    and trial["basin_version"] == reference["basin_version"]
                    and datetime.fromisoformat(trial["target_time"]) <= now
                    and (not os.getenv("LIVE_PDIR_REFERENCE_SET_ID")
                         or trial.get("reference_set_id") == os.getenv("LIVE_PDIR_REFERENCE_SET_ID"))):
                return trial
    return {"status": "NO_DATA", "basin_version": reference["basin_version"]}


@router.get("/live/threshold-map")
async def threshold_map(request: Request, response: Response, scope_id: Identifier,
                        demo_target: AwareDatetime | None = None):
    response.headers["Cache-Control"] = "no-store"
    trial = await _scope_trial(request, scope_id, demo_target=demo_target)
    if trial["status"] != "EXPERIMENTAL":
        return trial
    levels = {}
    for basin, values in trial["basins"].items():
        policy = values["rainfall_excess_policy"]
        levels[basin] = policy["priority_level"] or (
            "UNCLASSIFIED" if policy["policy_data_status"] == "PARTIAL" else "NO_DATA"
        )
    return {
        **{key: trial[key] for key in (
            "status", "publication", "scope_id", "basin_version", "target_time", "threshold_version", "revision",
        )},
        "reference_set_id": trial.get("reference_set_id"),
        "levels": levels,
        "signals": {
            basin: {key: values[key] for key in ("rainfall", "excess", "rainfall_excess_policy") if key in values}
            for basin, values in trial["basins"].items()
        },
    }


@router.get("/live/threshold-trial")
async def threshold_trial(request: Request, response: Response, repository: Repository,
                          scope_id: Identifier, basin_id: BasinId, demo_target: AwareDatetime | None = None):
    response.headers["Cache-Control"] = "no-store"
    trial = await _scope_trial(request, scope_id, demo_target=demo_target)
    if trial["status"] == "EXPERIMENTAL":
        basin = trial["basins"].get(basin_id)
        if basin is None:
            return {"status": "OUTSIDE_SCOPE"}
        return {
            **{key: value for key, value in trial.items() if key not in {"basins", "stream_inputs", "silver_inputs"}},
            "basin_id": basin_id, **basin,
        }
    if trial["status"] != "NO_DATA" or demo_target is not None:
        return {"status": trial["status"]}
    reference = load_reference()
    try:
        return await run_in_threadpool(read_trial, repository.trino, reference, scope_id, basin_id, datetime.now(UTC))
    except ServingUnavailable:
        return {"status": "UNAVAILABLE"}
