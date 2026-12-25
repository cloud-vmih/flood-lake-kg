"""Provisional grid weather and published release notifications for Live."""

import asyncio
import json
import logging
import os
from collections import OrderedDict
from datetime import UTC, datetime, timedelta
from time import monotonic
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from pydantic import AwareDatetime
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from flashflood_data.live.grid_cache import SOURCES, latest_key, trial_key
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.trino import ServingUnavailable, sql_text, weather_snapshot

_LOG = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1/live/grid")
Scope = Annotated[str, Query(pattern=r"^basins-[0-9a-f]{24}$")]
Basin = Annotated[str, Query(min_length=1, max_length=64)]
_SERIES = {
    "gsmap_now": ("gsmap", "gauge_now_v8", "precipitation"),
    "pdir_now": ("pdir_now", "pdir_now_hourly", "precipitation"),
    "gfs_surface": ("gfs_surface", "noaa_gfs_surface_flux", "surface_runoff"),
    "ifs_precip": ("ifs_openmeteo", "ecmwf_ifs", "precipitation"),
}
_ARCHIVE = {
    **_SERIES,
    "gsmap_standard": ("gsmap", "gauge_standard_v8", "precipitation"),
    "era5_rain": ("era5_land", "reanalysis-era5-land", "precipitation"),
    "era5_runoff": ("era5_land", "reanalysis-era5-land", "surface_runoff"),
}


class _ReadCache:
    """Bound successful reads and share one pending query per key."""

    def __init__(self, *, size, ttl):
        self.size = size
        self.ttl = ttl
        self.values = OrderedDict()
        self.pending = {}

    async def read(self, key, loader, *args):
        entry = self.values.pop(key, None)
        if entry is not None and monotonic() < entry[0]:
            self.values[key] = entry
            return entry[1]
        task = self.pending.get(key)
        if task is None:
            task = asyncio.create_task(self._load(key, loader, args))
            self.pending[key] = task
            task.add_done_callback(self._observe)
        return await asyncio.shield(task)

    async def _load(self, key, loader, args):
        try:
            result = await run_in_threadpool(loader, *args)
            self.values[key] = (monotonic() + self.ttl, result)
            if len(self.values) > self.size:
                self.values.popitem(last=False)
            return result
        finally:
            self.pending.pop(key, None)

    @staticmethod
    def _observe(task):
        # A disconnected caller may leave no awaiter to retrieve a failed read.
        if not task.cancelled():
            task.exception()


def _cache(state, attribute, *, size, ttl):
    cache = getattr(state, attribute, None)
    if cache is None:
        cache = _ReadCache(size=size, ttl=ttl)
        setattr(state, attribute, cache)
    return cache


async def snapshots(redis, scope):
    if redis is None:
        return {}
    try:
        documents = await redis.mget([latest_key(scope, source) for source in SOURCES])
    except RedisError:
        return None
    return {
        source: json.loads(document)
        for source, document in zip(SOURCES, documents, strict=True) if document
    }


def project_snapshot(snapshot, basin_id):
    result = {key: snapshot[key] for key in (
        "status", "source", "event_id", "object_id", "basin_version",
        "available_at", "generated_at", "expires_at", "model_run_time",
    )}
    result["detected_at"] = snapshot.get("detected_at")
    result["windows"] = [
        {
            "window_start": item["window_start"], "window_end": item["window_end"],
            "variable": item["variable"],
            **item["basins"].get(basin_id, {"value_mm": None, "coverage": None}),
        }
        for item in snapshot["windows"]
    ]
    return result


async def _current(state, scope):
    # In a Silver-only deployment Redis DNS can be unavailable. Avoid blocking every click.
    if monotonic() < getattr(state, "grid_redis_retry_at", 0):
        return {}
    try:
        current = await asyncio.wait_for(snapshots(getattr(state, "grid_redis", None), scope), timeout=1)
    except TimeoutError:
        current = None
    if current is None:
        state.grid_redis_retry_at = monotonic() + 5
        return {}
    now = datetime.now(UTC)
    return {key: item for key, item in current.items()
            if not item.get("expires_at") or datetime.fromisoformat(item["expires_at"]) > now}


def _silver(repository, scope):
    """Load recent observations and forecasts for a verified basin scope."""
    return _read_silver(
        repository.trino, repository.basin_scope(scope), weather_snapshot(repository.trino),
    )


def _read_silver(trino, context, snapshot, target=None, hours=1, products=None, observed_only=False):
    by_basin = {row["basin_id"]: {} for row in context["rows"]}
    basin_version = context["basin_version"]
    if snapshot is None:
        return by_basin
    series = _ARCHIVE if target is not None else _SERIES
    if products is not None:
        series = {key: series[key] for key in products}
    conditions = " OR ".join("(source_id, source_product, variable) = (" + ", ".join(map(sql_text, identity)) + ")"
                             for identity in series.values())
    time_filter = """valid_time BETWEEN current_timestamp - INTERVAL '24' HOUR
        AND IF(source_id IN ('gfs_surface', 'ifs_openmeteo'), current_timestamp + INTERVAL '12' HOUR, current_timestamp)"""
    cycle_partition = "basin_id, source_id, source_product, variable"
    slot_limit = 12
    if target is not None:
        start = f"from_iso8601_timestamp({sql_text((target - timedelta(hours=hours)).isoformat())})"
        end = f"from_iso8601_timestamp({sql_text(target.isoformat())})"
        cycle_filter = "model_run_time IS NULL" if observed_only else """
            (model_run_time IS NULL OR (model_run_time <= window_start AND available_at <= window_start))
        """
        time_filter = f"""valid_time > {start} AND valid_time <= {end}
            AND valid_time = window_end
            AND window_end = date_trunc('hour', window_end)
            AND window_start = date_add('hour', -1, window_end)
            AND {cycle_filter}"""
        cycle_partition = "source_id, source_product, variable, window_end"
        slot_limit = hours
    rows = trino.query(f"""
        WITH candidates AS (
            SELECT *, dense_rank() OVER (
                PARTITION BY {cycle_partition} ORDER BY model_run_time DESC NULLS LAST
            ) AS cycle_rank,
            row_number() OVER (
                PARTITION BY basin_id, source_id, source_product, variable, model_run_time, window_end
                ORDER BY available_at DESC, source_revision DESC, source_slice_id DESC
            ) AS revision_rank
            FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {snapshot}
            WHERE basin_version = {sql_text(basin_version)}
              AND {time_filter}
              AND available_at <= current_timestamp
              AND ({conditions})
        ), readings AS (
            SELECT *, row_number() OVER (
                PARTITION BY basin_id, source_id, source_product, variable ORDER BY window_end DESC
            ) AS slot_rank
            FROM candidates WHERE revision_rank = 1 AND cycle_rank = 1
        )
        SELECT basin_id, source_id, source_product, variable, value, valid_coverage_fraction, source_slice_id,
               to_iso8601(window_start) AS window_start, to_iso8601(window_end) AS window_end,
               to_iso8601(available_at) AS available_at, to_iso8601(model_run_time) AS model_run_time
        FROM readings WHERE slot_rank <= {slot_limit}
        ORDER BY basin_id, source_id, window_end
    """, max_rows=slot_limit * len(series) * len(by_basin))
    source_keys = {identity: key for key, identity in series.items()}
    for row in rows:
        if row["basin_id"] not in by_basin:
            continue
        result = by_basin[row["basin_id"]]
        source = source_keys[row["source_id"], row["source_product"], row["variable"]]
        weather = result.setdefault(source, {
            "status": "SILVER", "source": source,
            "event_id": row["source_slice_id"], "basin_version": basin_version,
            "model_run_time": row["model_run_time"], "available_at": row["available_at"],
            "generated_at": None, "expires_at": None, "windows": [],
        })
        weather["windows"].append({
            "window_start": row["window_start"], "window_end": row["window_end"],
            "variable": row["variable"], "value_mm": row["value"],
            "coverage": row["valid_coverage_fraction"],
        })
    return by_basin


async def _silver_readings(state, scope):
    return await _cache(state, "grid_silver_reads", size=8, ttl=30).read(
        scope, _silver, state.repository, scope,
    )


async def _historical_interval(
    repository, state, scope, target, *, hours=1, release=None, products=None, observed_only=False,
):
    """Resolve one Silver snapshot for all slots and keep release geometry in scope."""
    target = target.astimezone(UTC)
    if target > datetime.now(UTC) or any((target.minute, target.second, target.microsecond)):
        raise HTTPException(status_code=422, detail="Chọn giờ tròn đã qua.")
    if hours not in {1, 3, 6}:
        raise ValueError("Historical weather interval must span 1, 3 or 6 hours")

    def load_context():
        context = repository.basin_scope(scope, release) if release else repository.basin_scope(scope)
        return context, weather_snapshot(repository.trino)

    key = (scope, release.snapshot("silver.dim_basin") if release else None)
    context, snapshot = await _cache(state, "grid_history_contexts", size=12, ttl=5).read(key, load_context)
    key = (scope, context["basin_version"], snapshot, target, hours, products, observed_only)
    readings = await _cache(state, "grid_history_reads", size=12, ttl=60).read(
        key, _read_silver, repository.trino, context, snapshot, target, hours, products, observed_only,
    )
    return readings, snapshot


async def _historical_readings(state, scope, target):
    readings, _ = await _historical_interval(state.repository, state, scope, target)
    return readings


@router.get("/history")
async def grid_history(request: Request, response: Response, scope_id: Scope,
                       target_time: AwareDatetime, basin_id: Basin | None = None):
    response.headers["Cache-Control"] = "no-store"
    readings = await _historical_readings(request.app.state, scope_id, target_time)
    return {"scope_id": scope_id, "basin_ids": sorted(readings),
            "sources": list(readings.get(basin_id, {}).values())}


@router.get("")
async def grid_latest(request: Request, response: Response, scope_id: Scope, basin_id: Basin | None = None):
    response.headers["Cache-Control"] = "no-store"
    state = request.app.state
    current = await _current(state, scope_id)
    basin_ids = {basin for snap in current.values() for window in snap["windows"] for basin in window["basins"]}
    projected = {
        source: project_snapshot(snap, basin_id)
        for source, snap in current.items()
        if basin_id is None or any(basin_id in w["basins"] for w in snap["windows"])
    }
    missing = set(_SERIES).difference(projected)
    partial = False
    if basin_id and missing:
        try:
            readings = await _silver_readings(state, scope_id)
        except (ServingUnavailable, UnknownRelease, ValueError):
            if not projected:
                raise
            _LOG.warning("Silver weather unavailable for %s, returning provisional readings", scope_id)
            partial = True
        else:
            basin_ids.update(readings)
            for source, item in readings.get(basin_id, {}).items():
                if source in missing:
                    projected[source] = item
    return {"scope_id": scope_id, "basin_ids": sorted(basin_ids), "sources": list(projected.values()),
            "silver_unavailable": partial}


def _sse(name, payload):
    return f"event: {name}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def _latest_operational_release(state, scope):
    key = (scope, "operational", "CURRENT")
    return await _cache(state, "grid_release_reads", size=16, ttl=5).read(
        key, state.repository.latest, *key,
    )


async def _watch(request, scope):
    seen = None
    trial_revision = None
    trial_enabled = os.getenv("DASHBOARD_LIVE_TRIAL_ENABLED", "false").lower() == "true"
    release_id = None
    checked_release = -5.0
    heartbeat = monotonic()
    while not await request.is_disconnected():
        if not request.app.state.access.preview:
            from flashflood_data.serving.access import session_principal

            principal = await session_principal(request)
            if principal is None or scope not in principal.scopes:
                return
        current = await _current(request.app.state, scope)
        revisions = {source: snapshot["event_id"] for source, snapshot in current.items()}
        if revisions != seen:
            seen = revisions
            yield _sse("provisional.updated", {"scope_id": scope, "revisions": revisions})
        redis = getattr(request.app.state, "grid_redis", None)
        if trial_enabled and redis is not None:
            try:
                revision = await asyncio.wait_for(redis.get(f"{trial_key(scope)}:revision"), timeout=1)
            except (RedisError, TimeoutError):
                pass
            else:
                if revision != trial_revision:
                    trial_revision = revision
                    yield _sse("live_assessment.updated", {"scope_id": scope, "revision": revision})
        now = monotonic()
        if now - checked_release >= 5:
            checked_release = now
            try:
                release = await _latest_operational_release(request.app.state, scope)
            except (ServingUnavailable, ValueError):
                release = None
            if release and release.release_id != release_id:
                release_id = release.release_id
                yield _sse("release.published", {
                    "scope_id": scope, "release_id": release_id, "run_mode": release.run_mode,
                    "product_view": release.product_view, "target_time": max(release.target_times).isoformat(),
                    "published_at": release.published_at.isoformat(), "sse_sent_at": datetime.now(UTC).isoformat(),
                })
        if now - heartbeat >= 15:
            heartbeat = now
            yield ": heartbeat\n\n"
        await asyncio.sleep(2)


@router.get("/events")
async def grid_events(request: Request, scope_id: Scope):
    return StreamingResponse(
        _watch(request, scope_id), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def map_window(readings, source, target, *, now=None):
    """Use one product, interval, forecast cycle and publication tier for the whole map."""
    now = now or datetime.now(UTC)
    candidates = {}
    for basin, products in readings.items():
        for key, product in products.items():
            if key not in (("gsmap_now", "pdir_now") if source == "rain" else (source,)):
                continue
            for window in product["windows"]:
                end = datetime.fromisoformat(window["window_end"])
                if target is not None and end != target:
                    continue
                # Forecast default is the first upcoming hour, then the most recent expired one.
                upcoming = key in ("gfs_surface", "ifs_precip") and end > now
                group = (
                    upcoming, -end.timestamp() if upcoming else end.timestamp(),
                    key == "gsmap_now", product["model_run_time"] or "",
                    product["status"], key, product["basin_version"], window["window_start"],
                )
                entry = candidates.setdefault(group, {
                    "source": key, "status": product["status"], "model_run_time": product["model_run_time"],
                    "window_start": window["window_start"], "window_end": window["window_end"],
                    "basin_version": product["basin_version"], "values": {},
                    "expires_at": product.get("expires_at"),
                })
                if window["value_mm"] is not None:
                    entry["values"][basin] = window["value_mm"]
    return candidates[max(candidates)] if candidates else {"values": {}}


@router.get("/map")
async def grid_map(
    request: Request, response: Response, scope_id: Scope,
    source: Literal["rain", "runoff", "gsmap_now", "pdir_now", "gfs_surface", "ifs_precip", "gsmap_standard", "era5_rain", "era5_runoff"],
    target_time: AwareDatetime | None = None,
    historical: bool = False,
):
    response.headers["Cache-Control"] = "no-store"
    state = request.app.state
    if historical:
        if target_time is None:
            raise HTTPException(status_code=422, detail="Thiếu giờ muốn xem.")
        readings = await _historical_readings(state, scope_id, target_time)
        sources = {
            "rain": ("gsmap_standard", "era5_rain", "gsmap_now", "pdir_now"),
            "runoff": ("era5_runoff", "gfs_surface"),
        }.get(source, (source,))
        for product in sources:
            selected = map_window(readings, product, target_time)
            if selected["values"]:
                return selected
        return {"values": {}}
    current = await _current(state, scope_id)
    provisional = {}
    for key, snapshot in current.items():
        for basin in {bid for w in snapshot["windows"] for bid in w["basins"]}:
            provisional.setdefault(basin, {})[key] = project_snapshot(snapshot, basin)
    live = map_window(provisional, source, target_time)
    if live["values"]:
        return live
    return map_window(await _silver_readings(state, scope_id), source, target_time)
