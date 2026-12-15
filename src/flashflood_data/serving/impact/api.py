"""HTTP endpoints for published basin assessments and map layers."""

from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request
from pydantic import AwareDatetime, StringConstraints

from flashflood_data.serving.impact.repository import Release, ReleaseRepository

Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,128}$")]
BasinId = Annotated[str, StringConstraints(pattern=r"^[0-9]{1,24}$")]
router = APIRouter(prefix="/api/v1")


def get_repository(request: Request) -> ReleaseRepository:
    return request.app.state.repository


Repository = Annotated[ReleaseRepository, Depends(get_repository)]


def _release_response(release: Release | None) -> dict:
    if release is None:
        return {"status": "NO_DATA", "release": None}
    return {
        "status": release.status_at(datetime.now(UTC)),
        "release": release.model_dump(mode="json"),
    }


@router.get("/impact/releases/latest")
def latest_release(
    repository: Repository,
    scope_id: Identifier,
    run_mode: Literal["operational", "retrospective"] = "operational",
    product_view: Literal["CURRENT", "PROJECTED"] = "CURRENT",
) -> dict:
    return _release_response(repository.latest(scope_id, run_mode, product_view))


@router.get("/impact/releases/{release_id}")
def pinned_release(repository: Repository, release_id: Identifier) -> dict:
    return _release_response(repository.get(release_id))


@router.get("/map/layers/basins")
def basin_map(
    repository: Repository, release_id: Identifier, target_time: AwareDatetime | None = None,
) -> dict:
    release = repository.get(release_id)
    target = release.target(target_time)
    return {
        "type": "FeatureCollection",
        "release_id": release.release_id,
        "target_time": target.isoformat(),
        "status": release.status_at(datetime.now(UTC)),
        "features": repository.basin_map(release, target),
    }


@router.get("/impact/basins/{basin_id}")
def basin_detail(
    repository: Repository,
    basin_id: BasinId,
    release_id: Identifier,
    target_time: AwareDatetime | None = None,
) -> dict:
    release = repository.get(release_id)
    target = release.target(target_time)
    return {
        "release_id": release.release_id,
        "target_time": target.isoformat(),
        "status": release.status_at(datetime.now(UTC)),
        **repository.basin_detail(release, target, basin_id),
    }
