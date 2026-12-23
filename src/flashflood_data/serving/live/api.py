"""Local pilot FastAPI routes for Tomorrow.io point forecasts."""

import asyncio
import json
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from time import monotonic
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from redis.asyncio import Redis
from redis.exceptions import RedisError

from flashflood_data.serving.live.forecast_outlook import point_outlook, reference_data
from flashflood_data.serving.live.notifications import ForecastNotifications, consume_notifications
from flashflood_data.serving.live.repository import PRODUCT, SOURCE_ID, read_forecast
from flashflood_data.serving.live.session_api import SCOPE, configured_points
from flashflood_data.serving.live.session_api import router as session_router

Identifier = Annotated[str, Query(min_length=1, max_length=128)]
RevisionId = Annotated[str, Query(pattern=r"^[a-f0-9]{64}$")]


@asynccontextmanager
async def lifespan(application: FastAPI):
    client = Redis.from_url(
        os.getenv("LIVE_REDIS_URL", "redis://redis:6379/0"),
        decode_responses=True, socket_timeout=2, socket_connect_timeout=2,
    )
    application.state.redis = client
    application.state.notifications = ForecastNotifications()
    bootstrap = os.getenv("LIVE_KAFKA_BOOTSTRAP")
    stop = Event()
    listener = None
    if bootstrap:
        listener = asyncio.create_task(
            consume_notifications(bootstrap, application.state.notifications, stop)
        )
    try:
        yield
    finally:
        stop.set()
        if listener is not None:
            await listener
        await client.aclose()


app = FastAPI(title="FloodLakeKG Live Pilot", lifespan=lifespan)
app.include_router(session_router)
dashboard = Path(__file__).resolve().parents[4] / "web" / "live_pilot"
if dashboard.is_dir():
    app.mount("/live", StaticFiles(directory=dashboard, html=True), name="live-pilot")


@app.get("/health")
async def health(request: Request):
    try:
        await request.app.state.redis.ping()
    except RedisError as exc:
        raise HTTPException(503, "Forecast cache unavailable") from exc
    return {"status": "ok"}


@app.get("/api/v1/live/provisional")
async def provisional(
    request: Request, response: Response, scope_id: Identifier,
    location_id: Identifier | None = None, provisional_id: RevisionId | None = None,
    source_id: Literal[SOURCE_ID] = SOURCE_ID, product: Literal[PRODUCT] = PRODUCT,
):
    if location_id is None and provisional_id is None:
        raise HTTPException(422, "Provide location_id or provisional_id")
    response.headers["Cache-Control"] = "no-store"
    try:
        result = await read_forecast(
            request.app.state.redis, scope_id=scope_id, location_id=location_id,
            provisional_id=provisional_id,
        )
    except RedisError as exc:
        raise HTTPException(503, "Forecast cache unavailable") from exc
    if result["forecast"] is not None and scope_id == SCOPE:
        try:
            points = configured_points()
        except HTTPException:
            return result
        matches = [point for point in points if point.location_id == result["forecast"]["location_id"]]
        if len(matches) == 1:
            result["outlook"] = point_outlook(result["forecast"], matches[0], reference_data(), datetime.now(UTC))
    return result


@app.get("/api/v1/live/points")
async def monitoring_points(basin_id: Identifier | None = None):
    points = configured_points()
    if basin_id is not None:
        return {"points": [
            {"scope_id": SCOPE, "location_id": location}
            for location in sorted({point.location_id for point in points if point.basin_id == basin_id})
        ]}
    return {"points": [
        {"scope_id": SCOPE, "basin_id": basin, "location_id": location}
        for basin, location in sorted({(point.basin_id, point.location_id) for point in points})
    ]}


def _sse(event: str, payload: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(payload, separators=(',', ':'))}\n\n"


async def _watch(request: Request, scope_id: str, location_id: str) -> AsyncIterator[str]:
    last = None
    heartbeat = monotonic()
    changes = getattr(request.app.state, "notifications", None)
    while not await request.is_disconnected():
        notice = changes.changed if changes else None
        context = {"source_id": SOURCE_ID, "product": PRODUCT, "scope_id": scope_id,
                   "location_id": location_id}
        try:
            result = await read_forecast(
                request.app.state.redis, scope_id=scope_id, location_id=location_id,
            )
        except RedisError:
            yield _sse("provisional.status", {**context, "status": "UNAVAILABLE"})
            return
        snapshot = result["forecast"]
        revision = snapshot["provisional_id"] if snapshot else None
        current = (result["status"], revision)
        if current != last:
            last = current
            if snapshot:
                yield _sse("provisional.updated", {
                    **context, "provisional_id": revision,
                    "forecast_revision_id": snapshot["forecast_revision_id"],
                    "window_start": snapshot["window_start"], "window_end": snapshot["window_end"],
                    "generated_at": snapshot["generated_at"], "expires_at": snapshot["expires_at"],
                })
            else:
                yield _sse("provisional.status", {**context, "status": result["status"]})
        if monotonic() - heartbeat >= 15:
            yield ": heartbeat\n\n"
            heartbeat = monotonic()
        if changes and notice is not None:
            await changes.wait(notice, 2)
        else:
            await asyncio.sleep(1)


@app.get("/api/v1/live/events")
async def events(
    request: Request, scope_id: Identifier, location_id: Identifier,
    source_id: Literal[SOURCE_ID] = SOURCE_ID, product: Literal[PRODUCT] = PRODUCT,
):
    return StreamingResponse(
        _watch(request, scope_id, location_id), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
