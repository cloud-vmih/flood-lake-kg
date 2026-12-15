"""Read-only dashboard API for the FloodLakeKG lakehouse."""

import logging
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from flashflood_data.serving.impact.api import Repository, router
from flashflood_data.serving.impact.repository import ReleaseRepository, UnknownRelease
from flashflood_data.serving.replay.api import router as replay_router
from flashflood_data.serving.routing.dashboard import router as routing_router
from flashflood_data.serving.trino import ServingUnavailable, TrinoReader

_LOG = logging.getLogger(__name__)


def create_app(reader: TrinoReader | None = None) -> FastAPI:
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

    app = FastAPI(title="FloodLakeKG dashboard API", lifespan=lifespan)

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
        repository.ready()
        return {"status": "OK"}

    app.include_router(router)
    app.include_router(replay_router)
    app.include_router(routing_router)
    return app


app = create_app()
