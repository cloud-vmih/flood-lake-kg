"""Provisional grid weather and published release notifications for Live."""

import asyncio
import json
from datetime import UTC, datetime
from time import monotonic
from typing import Annotated

from fastapi import APIRouter, Query, Request, Response
from fastapi.responses import StreamingResponse
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool

from flashflood_data.live.grid_cache import SOURCES, latest_key
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.trino import ServingUnavailable, sql_text

router = APIRouter(prefix="/api/v1/live/grid")
Scope = Annotated[str, Query(pattern=r"^basins-[0-9a-f]{24}$")]
Basin = Annotated[str, Query(min_length=1, max_length=64)]
_SERIES = {
    "gsmap_now": ("gsmap", "gauge_now_v8", "precipitation"),
    "pdir_now": ("pdir_now", "pdir_now_hourly", "precipitation"),
    "gfs_surface": ("gfs_surface", "noaa_gfs_surface_flux", "surface_runoff"),
    "ifs_precip": ("ifs_openmeteo", "ecmwf_ifs", "precipitation"),
}


async def snapshots(redis, scope):
    if redis is None:
        return {}
    try:
        documents = await redis.mget([latest_key(scope, source) for source in SOURCES])
    except RedisError:
        return {}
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


def _silver(repository, scope, basin, sources):
    context = repository.basin_scope(scope)
    if basin not in {row["basin_id"] for row in context["rows"]}:
        return {}
    basin_version = context["basin_version"]
    audited = repository.trino.query("""
        SELECT ref.iceberg_snapshot_id
        FROM lakehouse.meta.table_snapshot_ref ref
        JOIN lakehouse.meta.pipeline_runs run ON run.pipeline_run_id = ref.pipeline_run_id
        WHERE ref.table_name IN ('silver.basin_weather_value', 'flood_lakehouse.silver.basin_weather_value')
          AND ref.role = 'output' AND run.status IN ('succeeded', 'succeeded_with_warning')
        ORDER BY run.finished_at DESC, ref.iceberg_snapshot_id DESC
        LIMIT 1
    """, max_rows=1)
    if not audited:
        return {}
    snapshot = int(audited[0]["iceberg_snapshot_id"])
    conditions = " OR ".join(
        "(source_id, source_product, variable) = (" + ", ".join(map(sql_text, _SERIES[source])) + ")"
        for source in sources
    )
    rows = repository.trino.query(f"""
        WITH candidates AS (
            SELECT *, dense_rank() OVER (
                PARTITION BY source_id, source_product ORDER BY model_run_time DESC NULLS LAST
            ) AS cycle_rank,
            row_number() OVER (
                PARTITION BY source_id, source_product, model_run_time, window_end
                ORDER BY available_at DESC, source_revision DESC, source_slice_id DESC
            ) AS revision_rank
            FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {snapshot}
            WHERE basin_id = {sql_text(basin)}
              AND basin_version = {sql_text(basin_version)}
              AND valid_time BETWEEN current_timestamp - INTERVAL '24' HOUR
                  AND IF(source_id IN ('gfs_surface', 'ifs_openmeteo'), current_timestamp + INTERVAL '12' HOUR, current_timestamp)
              AND available_at <= current_timestamp
              AND ({conditions})
        ), readings AS (
            SELECT *, row_number() OVER (
                PARTITION BY source_id, source_product ORDER BY window_end DESC
            ) AS slot_rank
            FROM candidates WHERE revision_rank = 1 AND cycle_rank = 1
        )
        SELECT source_id, source_product, variable, value, valid_coverage_fraction, source_slice_id,
               to_iso8601(window_start) AS window_start, to_iso8601(window_end) AS window_end,
               to_iso8601(available_at) AS available_at, to_iso8601(model_run_time) AS model_run_time
        FROM readings WHERE slot_rank <= IF(source_id IN ('gfs_surface', 'ifs_openmeteo'), 12, 1)
        ORDER BY source_id, window_end
    """, max_rows=26)
    source_keys = {identity: key for key, identity in _SERIES.items()}
    result = {}
    for row in rows:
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
    return result


@router.get("")
async def grid_latest(request: Request, response: Response, scope_id: Scope, basin_id: Basin | None = None):
    response.headers["Cache-Control"] = "no-store"
    current = await snapshots(getattr(request.app.state, "grid_redis", None), scope_id)
    basin_ids = sorted({basin for snap in current.values() for window in snap["windows"] for basin in window["basins"]})
    projected = {source: project_snapshot(snap, basin_id) for source, snap in current.items()}
    missing = set(_SERIES).difference(projected)
    if basin_id and missing:
        try:
            projected.update(await run_in_threadpool(_silver, request.app.state.repository, scope_id, basin_id, missing))
        except (ServingUnavailable, UnknownRelease, ValueError):
            pass
    return {"scope_id": scope_id, "basin_ids": basin_ids, "sources": list(projected.values())}


def _sse(name, payload):
    return f"event: {name}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def _watch(request, scope):
    seen = None
    release_id = None
    checked_release = -5.0
    heartbeat = monotonic()
    while not await request.is_disconnected():
        current = await snapshots(getattr(request.app.state, "grid_redis", None), scope)
        revisions = {source: snapshot["event_id"] for source, snapshot in current.items()}
        if revisions != seen:
            seen = revisions
            yield _sse("provisional.updated", {"scope_id": scope, "revisions": revisions})
        now = monotonic()
        if now - checked_release >= 5:
            checked_release = now
            try:
                release = await run_in_threadpool(request.app.state.repository.latest, scope, "operational", "CURRENT")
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
