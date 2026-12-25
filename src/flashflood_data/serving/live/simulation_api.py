"""Opt-in controls and change notifications for isolated Live simulations."""

import asyncio
import json
import os
import secrets
from datetime import datetime
from functools import lru_cache
from typing import Annotated, Literal
from uuid import UUID

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Path
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from redis import Redis, RedisError

from flashflood_data.live.simulation import (
    SimulationSpec,
    command_session,
    create_session,
    get_frame,
    get_session,
    sim_key,
)
from flashflood_data.live.simulation_dispatch import enabled, gold_enabled, queue_impact
from flashflood_data.serving.trino import ServingUnavailable
from flashflood_data.shared.simulation_preview import PreviewQuery, PreviewRequest

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
BASE = "/api/v1/simulations"
SessionId = Annotated[str, Path(pattern=r"^sim-[0-9a-f]{32}$")]


@lru_cache(maxsize=1)
def store():
    return Redis.from_url(os.environ["LIVE_REDIS_URL"], decode_responses=True, socket_timeout=5)


def available():
    if not enabled():
        raise HTTPException(404, "Chưa bật mô phỏng.")


def operator(authorization: str | None = Header(default=None)):
    available()
    token = os.getenv("LIVE_SIMULATION_OPERATOR_TOKEN", "").strip()
    if not token or not secrets.compare_digest((authorization or "").encode(), f"Bearer {token}".encode()):
        raise HTTPException(403, "Cần mã điều khiển mô phỏng.")


@app.exception_handler(KeyError)
def missing(request, exc):
    return JSONResponse({"detail": "Phiên hoặc mốc chưa có hoặc đã hết hạn."}, status_code=404)


@app.exception_handler(ValueError)
def invalid(request, exc):
    return JSONResponse({"detail": str(exc)}, status_code=409)


@app.exception_handler(ServingUnavailable)
@app.exception_handler(RedisError)
def unavailable(request, exc):
    return JSONResponse({"detail": "Chưa kết nối được kho mô phỏng."}, status_code=503)


@app.get(BASE + "/capabilities")
def capabilities():
    return {"enabled": enabled(), "gold_enabled": gold_enabled()}


@app.get("/ready")
def ready():
    if not enabled():
        return {"status": "DISABLED"}
    try:
        store().ping()
    except RedisError:
        return JSONResponse({"status": "DOWN", "reason_code": "redis_unavailable"}, status_code=503)
    return {"status": "OK"}


@app.post(BASE, status_code=201, dependencies=[Depends(operator)])
def create(spec: SimulationSpec):
    if spec.impact_steps and not gold_enabled():
        raise HTTPException(409, "Chưa bật công bố Gold mô phỏng.")
    return create_session(store(), spec)


class Command(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    command: Literal["start", "pause", "resume", "step", "stop", "request_impact"]
    sequence: int | None = Field(default=None, strict=True, ge=1, le=24)


@app.post(BASE + "/{sid}/commands", dependencies=[Depends(operator)])
def control(sid: SessionId, body: Command):
    db = store()
    if body.command == "request_impact":
        status = get_session(db, sid)
        if not gold_enabled() or status["status"] in {"stopped", "failed"}:
            raise HTTPException(409, "Không thể yêu cầu tác động cho phiên này.")
        if not body.sequence or body.sequence > status["sequence"]:
            raise HTTPException(409, "Chọn một giờ đã chạy.")
        queue_impact(db, sid, body.sequence, str(body.request_id))
        return get_session(db, sid)
    return command_session(db, sid, body.command, body.sequence, str(body.request_id))


@app.get(BASE + "/{sid}", dependencies=[Depends(available)])
def status(sid: SessionId):
    return get_session(store(), sid)


@app.get(BASE + "/{sid}/frames/{sequence}", dependencies=[Depends(available)])
def frame(sid: SessionId, sequence: Annotated[int, Path(ge=1, le=24)]):
    return get_frame(store(), sid, sequence)


def _notification(db, sid):
    state = db.get(sim_key(sid, "state"))
    if state is None:
        return None
    return json.dumps({
        "simulation_id": sid,
        "state": json.loads(state),
        "revisions": db.hlen(sim_key(sid, "committed")),
        "preview_version": db.get(sim_key(sid, "preview-version")),
        "impacts": db.hgetall(sim_key(sid, "impacts")),
    }, sort_keys=True)


@app.get(BASE + "/{sid}/events", dependencies=[Depends(available)])
def events(sid: SessionId):
    db = store()
    if not db.exists(sim_key(sid, "session")):
        raise KeyError(sid)

    async def listen():
        previous = None
        ticks = 0
        while True:
            current = await asyncio.to_thread(_notification, db, sid)
            if not current:
                return
            if current != previous:
                yield f"data: {current}\n\n"
                previous = current
            elif ticks % 15 == 0:
                yield ": keepalive\n\n"
            ticks += 1
            await asyncio.sleep(1)

    return StreamingResponse(listen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no"})


def read_preview(request):
    url = os.getenv("DASHBOARD_ROUTING_URL", "http://dashboard-routing:8099")
    try:
        response = httpx.post(
            url + "/api/v1/routing/preview", json=request.model_dump(mode="json"),
            timeout=80, trust_env=False,
        )
        if response.status_code == 400:
            raise HTTPException(409, "Kiểm tra phiên, mốc và điểm đã chọn.")
        return response.raise_for_status().json()
    except httpx.HTTPError as exc:
        raise HTTPException(503, "Chưa đọc được tác động tạm.") from exc


@app.post(BASE + "/{sid}/previews/{sequence}/{revision}", dependencies=[Depends(available)])
def preview(
    sid: SessionId, sequence: Annotated[int, Path(ge=1, le=24)],
    revision: Annotated[str, Path(pattern="^[a-f0-9]{64}$")],
    body: PreviewQuery, x_simulation_id: str | None = Header(default=None),
):
    if not gold_enabled() or sid != x_simulation_id:
        raise HTTPException(409, "Phiên mô phỏng không khớp.")
    request = PreviewRequest(simulation_id=sid, sequence=sequence, revision=revision, query=body)

    def check():
        frame = get_frame(store(), sid, sequence)
        if (not frame.get("preview") or frame["revision"] != revision
                or frame.get("simulation_id") != sid or frame.get("sequence") != sequence
                or datetime.fromisoformat(frame["target_time"]) != body.target_time):
            raise HTTPException(409, "Kết quả tạm đã thay đổi. Chọn lại mốc.")
        return frame["graph_version"]

    version = check()
    result = read_preview(request)
    if check() != version or result.get("graph_version", version) != version or "release_id" in result:
        raise HTTPException(409, "Phiên bản đồ thị đã thay đổi.")
    return {
        **result, "simulation_id": sid, "target_time": body.target_time.isoformat(),
        "graph_version": version, "result_stage": "PROVISIONAL", "preview_id": request.preview_id,
    }
