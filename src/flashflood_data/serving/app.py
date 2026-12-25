"""Dashboard API for published lakehouse data and scoped operations."""

import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from neo4j import GraphDatabase
from redis.asyncio import Redis

from flashflood_data.serving.access import Access, access_middleware
from flashflood_data.serving.dataops import router as dataops_router
from flashflood_data.serving.events import router as event_router
from flashflood_data.serving.flood_review import router as review_router
from flashflood_data.serving.identity import configure_identity
from flashflood_data.serving.identity import router as identity_router
from flashflood_data.serving.impact.api import Repository, router
from flashflood_data.serving.impact.explain import router as explain_router
from flashflood_data.serving.impact.repository import ReleaseRepository, UnknownRelease
from flashflood_data.serving.inventory import router as inventory_router
from flashflood_data.serving.live.grid import router as grid_router
from flashflood_data.serving.live.threshold_trial import router as live_trial_router
from flashflood_data.serving.officer import router as officer_router
from flashflood_data.serving.operations import router as operations_router
from flashflood_data.serving.public import router as public_router
from flashflood_data.serving.rain import rain_map
from flashflood_data.serving.raster import RasterFrames
from flashflood_data.serving.raster import router as raster_router
from flashflood_data.serving.replay.api import router as replay_router
from flashflood_data.serving.routing.dashboard import live_router as live_impact_router
from flashflood_data.serving.routing.dashboard import router as routing_router
from flashflood_data.serving.trino import ServingUnavailable, TrinoReader, TrinoTableMissing

_LOG = logging.getLogger(__name__)


def create_app(reader: TrinoReader | None = None, *, access: Access | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        with httpx.Client(
            base_url=os.getenv("DASHBOARD_ROUTING_URL", "http://127.0.0.1:8099"),
            timeout=httpx.Timeout(110, connect=4),
            trust_env=False,
        ) as routing_client:
            app.state.routing = routing_client
            if reader is not None:
                app.state.repository = ReleaseRepository(reader)
                yield
                return
            with httpx.Client(
                base_url=os.getenv("DASHBOARD_TRINO_URL", "http://127.0.0.1:8083"),
                headers={"X-Trino-User": "floodlakekg"},
                follow_redirects=False,
                trust_env=False,
            ) as client:
                app.state.repository = ReleaseRepository(TrinoReader(client))
                yield

    @asynccontextmanager
    async def dashboard_lifespan(app: FastAPI):
        url = os.getenv("DASHBOARD_REDIS_URL")
        session_url = os.getenv("DASHBOARD_SESSION_REDIS_URL")
        options = {"decode_responses": True, "socket_timeout": 2, "socket_connect_timeout": 2}
        grid_redis = Redis.from_url(url, **options) if url else None
        session_redis = Redis.from_url(session_url, **options) if session_url and session_url != url else grid_redis
        app.state.grid_redis = grid_redis
        app.state.session_redis = session_redis
        kg_uri = os.getenv("DASHBOARD_NEO4J_URI")
        kg_password = os.getenv("NEO4J_PASSWORD")
        driver = GraphDatabase.driver(
            kg_uri, auth=("neo4j", kg_password), connection_timeout=4, max_transaction_retry_time=1,
        ) if kg_uri and kg_password else None
        app.state.kg_driver = driver
        try:
            async with lifespan(app):
                yield
        finally:
            if session_redis is not None and session_redis is not grid_redis:
                await session_redis.aclose()
            if grid_redis is not None:
                await grid_redis.aclose()
            if driver is not None:
                driver.close()

    app = FastAPI(title="FloodLakeKG dashboard API", lifespan=dashboard_lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None, redirect_slashes=False)
    app.state.raster_frames = RasterFrames()
    configure_identity(app, access or Access.from_env())
    app.middleware("http")(access_middleware)

    @app.exception_handler(UnknownRelease)
    async def unknown_release(_request: Request, error: UnknownRelease):
        return JSONResponse({"status": "NO_DATA", "detail": str(error)}, status_code=404)

    @app.exception_handler(ServingUnavailable)
    @app.exception_handler(ValueError)
    async def unavailable(_request: Request, error: Exception):
        _LOG.warning("Dashboard data unavailable (%s)", type(error).__name__)
        return JSONResponse({"status": "UNAVAILABLE"}, status_code=503)

    @app.get("/health")
    def health():
        return {"status": "OK"}

    @app.get("/ready")
    def ready(repository: Repository):
        try:
            repository.ready()
        except TrinoTableMissing:
            # A fresh catalog can serve HTTP before the first release is published.
            return {"status": "NO_DATA", "reason_code": "release_manifest_missing"}
        return {"status": "OK"}

    app.include_router(router)
    app.include_router(replay_router)
    app.include_router(routing_router)
    app.include_router(live_impact_router)
    app.include_router(grid_router)
    app.include_router(live_trial_router)
    app.include_router(event_router)
    app.include_router(review_router)
    app.include_router(explain_router)
    app.include_router(inventory_router)
    app.include_router(identity_router)
    app.include_router(public_router)
    app.include_router(officer_router)
    app.include_router(raster_router)
    app.include_router(operations_router)
    app.include_router(dataops_router)
    app.add_api_route("/api/v1/map/rain", rain_map, methods=["GET"])
    return app


app = create_app()
