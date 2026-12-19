"""Forward pinned-release routing requests to the internal graph service."""

from typing import Annotated

import httpx
from fastapi import APIRouter, HTTPException, Query, Request

from flashflood_data.serving.simulation_scope import identity, matches
from flashflood_data.serving.trino import ServingUnavailable
from flashflood_data.shared.release_routing import ReleaseRoadContext, ReleaseRouteRequest

router = APIRouter(prefix="/api/v1/routing")


def _scope(request):
    sid = request.headers.get("X-Simulation-ID")
    if sid is not None and not matches("simulation", sid, sid):
        raise HTTPException(status_code=404, detail="Phiên mô phỏng không khả dụng.")
    return sid, ({"headers": {"X-Simulation-ID": sid}} if sid else {})


def _read_response(response: httpx.Response):
    if response.status_code == 400:
        raise HTTPException(status_code=400, detail="Kiểm tra giờ, điểm đi và điểm đến trong release.")
    try:
        response.raise_for_status()
        return response.json()
    except (httpx.HTTPError, ValueError) as error:
        raise ServingUnavailable("Release routing is unavailable") from error


@router.get("/release-points")
def release_points(request: Request, context: Annotated[ReleaseRoadContext, Query()]) -> dict:
    sid, options = _scope(request)
    args = context.model_dump(mode="json")
    try:
        response = request.app.state.routing.get("/api/v1/routing/release-points", params=args, **options)
    except httpx.RequestError as error:
        raise ServingUnavailable("Release routing points are unavailable") from error
    return {**identity(sid), **args, "points": _read_response(response)}


@router.post("/release-compare")
def release_compare(request: Request, route: ReleaseRouteRequest) -> dict:
    _, options = _scope(request)
    try:
        response = request.app.state.routing.post(
            "/api/v1/routing/release-compare", json=route.model_dump(mode="json"), **options,
        )
    except httpx.RequestError as error:
        raise ServingUnavailable("Release routing comparison is unavailable") from error
    return _read_response(response)
