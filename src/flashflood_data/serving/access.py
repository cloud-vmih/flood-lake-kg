"""Dashboard permission policy and the server-side request principal."""

import json
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path

from fastapi import HTTPException, Request
from redis.exceptions import RedisError
from starlette.responses import JSONResponse
from starlette.routing import compile_path

_LOG = logging.getLogger(__name__)
SCOPE = "basins-2c75c47118ca1bb22cf92dbd"
COOKIE = "floodlake_session"
SESSION_PREFIX = "dashboard:session:"
ROLE_PERMISSIONS = {
    "analyst": frozenset({"analysis.read", "impact.read", "routing.compare", "pilot.read"}),
    "officer": frozenset({"briefing.read", "briefing.export", "impact.read", "routing.compare"}),
}
ADDITIONAL = frozenset({
    "event.review", "event.publish", "simulation.run", "pilot.control", "scenario.write",
    "road_status.report", "road_status.verify", "road_status.publish", "dataops.read",
})
PUBLIC = frozenset({
    "/health", "/ready", "/api/v1/me", "/api/v1/auth/login", "/api/v1/auth/callback",
    "/api/v1/public/releases/latest", "/api/v1/public/releases/{release_id}",
    "/api/v1/public/history/release", "/api/v1/public/basins", "/api/v1/public/basins/base",
    "/api/v1/public/basins/communes",
    "/api/v1/public/weather", "/api/v1/public/weather/history", "/api/v1/public/rain",
    "/api/v1/public/events", "/api/v1/public/events/{event_id}",
    "/api/v1/public/replays", "/api/v1/public/replays/{replay_run_id}/slots",
    "/api/v1/public/inventory/{section}",
    "/api/v1/public/facilities",
})
RULES = {
    "/api/v1/auth/logout": "session",
    "/api/v1/dataops": "dataops.read",
    "/api/v1/dataops/runs": "dataops.read",
    "/api/v1/dataops/run": "dataops.read",
    "/api/v1/dataops/quality": "dataops.read",
    "/api/v1/dataops/lineage": "dataops.read",
    "/api/v1/impact/releases/latest": "workspace.read",
    "/api/v1/impact/releases/{release_id}": "workspace.read",
    "/api/v1/live/history/release": "workspace.read",
    "/api/v1/map/layers/basins": "workspace.read",
    "/api/v1/map/layers/basins/base": "workspace.read",
    "/api/v1/map/layers/basins/communes": "workspace.read",
    "/api/v1/map/layers/facilities": "impact.read",
    "/api/v1/map/layers/moisture": "workspace.read",
    "/api/v1/map/rain": "workspace.read",
    "/api/v1/map/inventory/{section}": "workspace.read",
    "/api/v1/impact/basins/{basin_id}": "impact.read",
    "/api/v1/impact/basins/{basin_id}/explain": "impact.read",
    "/api/v1/impact/basins/{basin_id}/route-graph": "routing.compare",
    "/api/v1/impact/route-graph": "routing.compare",
    "/api/v1/impact/graph/links": "impact.read",
    "/api/v1/routing/release-points": "routing.compare",
    "/api/v1/routing/release-compare": "routing.compare",
    "/api/v1/live/grid": "workspace.read",
    "/api/v1/live/grid/map": "workspace.read",
    "/api/v1/live/grid/history": "workspace.read",
    "/api/v1/live/grid/events": "workspace.read",
    "/api/v1/live/impact": "impact.read",
    "/api/v1/live/impact/query": "impact.read",
    "/api/v1/live/threshold-map": "analysis.read",
    "/api/v1/live/threshold-trial": "analysis.read",
    "/api/v1/events": "workspace.read",
    "/api/v1/events/{event_id}": "workspace.read",
    "/api/v1/events/{event_id}/graph": "impact.read",
    "/api/v1/replays": "workspace.read",
    "/api/v1/replays/{replay_run_id}/slots": "workspace.read",
    "/api/v1/replays/{replay_run_id}/basins/{basin_id}": "analysis.read",
    "/api/v1/replays/{replay_run_id}/basins/{basin_id}/forecast": "analysis.read",
    "/api/v1/replays/{replay_run_id}/priority-trend": "workspace.read",
    "/api/v1/flood-reviews": "event.review",
    "/api/v1/flood-reviews/publication": "event.review",
    "/api/v1/officer/briefing": "briefing.read",
    "/api/v1/officer/briefing.csv": "briefing.export",
    "/api/v1/officer/accessibility": "briefing.read",
    "/api/v1/analysis/basin-evidence": "analysis.read",
    "/api/v1/analysis/raster/frame": "analysis.read",
    "/api/v1/analysis/raster/tiles/{token}/{z}/{x}/{y}.png": "analysis.read",
    "/api/v1/analysis/raster/frames/{token}/sample": "analysis.read",
    "/api/v1/operations/scenarios": "scenario.write",
    "/api/v1/operations/scenarios/{key}": "scenario.write",
    "/api/v1/operations/road-reports": "road_status.read",
    "/api/v1/operations/road-reports/{key}/decision": "road_status.verify",
    "/api/v1/operations/road-reports/{key}/publish": "road_status.publish",
    "/api/v1/operations/road-reports/{key}/publication": "road_status.read",
    "/api/v1/auth/check/simulation": "simulation.run",
    "/api/v1/auth/check/pilot": "pilot.read",
    "/api/v1/auth/check/pilot-control": "pilot.control",
    "/api/v1/auth/check/routing-assets": "routing.compare",
}
_PATHS = [(compile_path(path)[0], path) for path in sorted(PUBLIC | RULES.keys(), key=lambda p: ("{" in p, p))]


@dataclass(frozen=True)
class Principal:
    subject: str
    roles: frozenset[str]
    scopes: frozenset[str]
    permissions: frozenset[str]


@dataclass(frozen=True)
class Access:
    public_scope: str
    origin: str
    grants_file: Path | None = None
    preview: bool = False
    session_seconds: int = 8 * 3600
    public_products: frozenset[str] = frozenset({"CURRENT", "PROJECTED"})
    public_releases: frozenset[str] = frozenset()

    @classmethod
    def from_env(cls):
        path = os.getenv("DASHBOARD_GRANTS_FILE")
        origin = os.getenv("DASHBOARD_PUBLIC_ORIGIN", "http://127.0.0.1:8097").rstrip("/")
        return cls(os.getenv("DASHBOARD_PUBLIC_SCOPE", SCOPE), origin,
                   Path(path) if path else None, os.getenv("DASHBOARD_LOCAL_PREVIEW") == "true",
                   public_products=frozenset(os.getenv("DASHBOARD_PUBLIC_PRODUCTS", "CURRENT,PROJECTED").split(",")),
                   public_releases=frozenset(filter(None, os.getenv("DASHBOARD_PUBLIC_RELEASES", "").split(","))))

    def allows_public_release(self, release_id: str, product: str) -> bool:
        return product in self.public_products and (not self.public_releases or release_id in self.public_releases)

    def principal(self, subject: str) -> Principal | None:
        # Read assignments on each request so revocation also applies to active sessions.
        if not self.grants_file:
            return None
        try:
            record = json.loads(self.grants_file.read_text(encoding="utf-8")).get(subject)
        except FileNotFoundError:
            return None
        if not isinstance(record, dict):
            return None
        roles = frozenset(record.get("roles", ())) & ROLE_PERMISSIONS.keys()
        scopes = frozenset(record.get("scopes", ()))
        if not roles or not scopes:
            return None
        permissions = frozenset().union(*(ROLE_PERMISSIONS[role] for role in roles),
                                        frozenset(record.get("permissions", ())) & ADDITIONAL)
        return Principal(subject, frozenset(roles), scopes, permissions)


async def session_principal(request: Request) -> Principal | None:
    access = request.app.state.access
    session = request.cookies.get(COOKIE, "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{43}", session):
        return None
    redis = getattr(request.app.state, "session_redis", None)
    if redis is None:
        return None
    subject = await redis.get(SESSION_PREFIX + session)
    return access.principal(subject) if subject else None


def check_scope(request: Request, scope: str) -> None:
    access = request.app.state.access
    if access.preview:
        return
    principal = request.state.principal
    scopes = {access.public_scope} if request.state.public or principal is None else principal.scopes
    if scope not in scopes:
        raise HTTPException(403, "Địa bàn nằm ngoài quyền truy cập.")


async def access_middleware(request: Request, call_next):
    access = request.app.state.access
    if access.preview:
        if request.url.hostname not in {"127.0.0.1", "localhost", "::1"}:
            return JSONResponse({"detail": "Chế độ xem thử chỉ dùng trên máy local."}, 403)
        request.state.principal = None
        request.state.public = False
        return await call_next(request)
    path = next((path for pattern, path in _PATHS if pattern.fullmatch(request.url.path)), "")
    if not path:
        return JSONResponse({"detail": "Không tìm thấy tài nguyên."}, 404)
    request.state.public = path in PUBLIC
    request.state.principal = None
    try:
        request.state.principal = await session_principal(request) if not request.state.public or path == "/api/v1/me" else None
        principal = request.state.principal
        if not request.state.public:
            if path not in RULES:
                raise HTTPException(403, "Chức năng chưa được cấp quyền.")
            if principal is None:
                raise HTTPException(401, "Cần đăng nhập.")
            permission = RULES[path]
            if path == "/api/v1/flood-reviews/publication" and request.method == "POST":
                permission = "event.publish"
            if path == "/api/v1/operations/road-reports" and request.method == "POST":
                permission = "road_status.report"
            may_read_roads = permission == "road_status.read" and bool(principal.permissions & {
                "road_status.report", "road_status.verify", "road_status.publish",
            })
            if not may_read_roads and permission not in {"session", "workspace.read"} and permission not in principal.permissions:
                raise HTTPException(403, "Tài khoản thiếu quyền thực hiện thao tác.")
            if path.startswith(("/api/v1/auth/check/", "/api/v1/flood-reviews")):
                check_scope(request, access.public_scope)
            is_write = request.method not in {"GET", "HEAD", "OPTIONS"} or (
                path.startswith("/api/v1/auth/check/") and request.headers.get("X-Dashboard-Write") == "1"
            )
            if is_write and request.headers.get("Origin") != access.origin:
                raise HTTPException(403, "Yêu cầu ghi phải đến từ dashboard.")
        if "scope_id" in request.query_params:
            check_scope(request, request.query_params["scope_id"])
        if request.state.public and request.headers.get("X-Simulation-ID"):
            raise HTTPException(404, "Tài nguyên không có trong cổng công khai.")
        response = await call_next(request)
    except HTTPException as error:
        response = JSONResponse({"detail": error.detail}, error.status_code)
    except (OSError, ValueError, RedisError):
        response = JSONResponse({"detail": "Không xác minh được quyền truy cập."}, 503)
    if not request.state.public or path == "/api/v1/me":
        response.headers["Cache-Control"] = "no-store"
    if request.state.principal and (request.method not in {"GET", "HEAD"} or "Content-Disposition" in response.headers):
        _LOG.info("dashboard_access subject=%s action=%s status=%s",
                  request.state.principal.subject, path, response.status_code)
    return response
