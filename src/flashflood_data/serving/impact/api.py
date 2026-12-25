"""HTTP endpoints for published basin assessments and map layers."""

import json
from datetime import UTC, datetime
from enum import IntEnum
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, StringConstraints

from flashflood_data.serving.access import check_scope
from flashflood_data.serving.communes import admin_snapshot, commune_membership
from flashflood_data.serving.impact.repository import Release, ReleaseRepository, UnknownRelease
from flashflood_data.serving.simulation_scope import identity, matches
from flashflood_data.serving.trino import TrinoTableMissing, sql_text, weather_snapshot

Identifier = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,128}$")]
BasinId = Annotated[str, StringConstraints(pattern=r"^[0-9]{1,24}$")]
router = APIRouter(prefix="/api/v1")


def get_repository(request: Request) -> ReleaseRepository:
    repository = request.app.state.repository
    sid = request.headers.get("X-Simulation-ID")
    if sid is not None and (not matches("simulation", sid, sid) or not request.url.path.startswith(
        ("/api/v1/impact/", "/api/v1/map/layers/basins", "/api/v1/kg/", "/api/v1/routing/")
    )):
        raise UnknownRelease("Simulation unavailable")
    access = request.app.state.access
    if sid is not None and not access.preview:
        principal = request.state.principal
        if principal is None or "simulation.run" not in principal.permissions:
            raise UnknownRelease("Simulation unavailable")
    return ReleaseRepository(repository.trino, sid, lambda scope: check_scope(request, scope),
                             access.allows_public_release if request.state.public else None)


Repository = Annotated[ReleaseRepository, Depends(get_repository)]


class AssessmentWindow(IntEnum):
    ONE_HOUR = 1
    THREE_HOURS = 3
    SIX_HOURS = 6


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


@router.get("/live/history/release")
def release_at_hour(repository: Repository, scope_id: Identifier, target_time: AwareDatetime) -> dict:
    release = repository.at_hour(scope_id, target_time)
    # Historical viewing deliberately pins a published fact even after its Live TTL.
    return {"status": "PUBLISHED", "release": release.model_dump(mode="json")} if release else _release_response(None)


@router.get("/map/layers/basins")
def basin_map(
    repository: Repository, release_id: Identifier, target_time: AwareDatetime | None = None,
    window_hours: AssessmentWindow = AssessmentWindow.THREE_HOURS,
) -> dict:
    release = repository.get(release_id)
    target = release.target(target_time)
    available_windows = release.available_assessment_windows(target)
    return {
        "type": "FeatureCollection",
        **identity(release.simulation_id),
        "release_id": release.release_id,
        "target_time": target.isoformat(),
        "status": release.status_at(datetime.now(UTC)),
        "window_hours": window_hours,
        "available_assessment_windows": available_windows,
        "assessment_window_status": "PUBLISHED" if window_hours in available_windows else "MISSING",
        "features": repository.basin_map(release, target, window_hours),
    }


@router.get("/map/layers/basins/base")
def basin_base(repository: Repository, scope_id: Identifier, reference_release_id: Identifier | None = None) -> dict:
    release = repository.get(reference_release_id) if reference_release_id else None
    context = repository.basin_scope(scope_id, release, geometry=True)
    return {
        "type": "FeatureCollection", "scope_id": scope_id,
        "basin_version": context["basin_version"], "snapshot_id": str(context["snapshot_id"]),
        "features": repository.basin_features(context["rows"]),
    }


@router.get("/map/layers/basins/communes")
def basin_communes(repository: Repository, scope_id: Identifier, reference_release_id: Identifier | None = None):
    repository.authorize_scope(scope_id)
    release = repository.get(reference_release_id) if reference_release_id else None
    if release and (release.scope_id != scope_id or release.run_mode == "simulation"):
        raise UnknownRelease("Địa giới cần bản công bố thuộc đúng địa bàn.")
    try:
        boundary, pinned = admin_snapshot(repository.trino, release)
        if boundary is not None:
            context = repository.basin_scope(scope_id, release)
            version, basin = context["basin_version"], context["snapshot_id"]
            rows = commune_membership(repository.trino, version, basin, boundary)
            return {"status": "OK", "scope_id": scope_id, "basin_version": version,
                    "basin_snapshot_id": str(basin), "admin_snapshot_id": str(boundary),
                    "admin_is_release_pinned": pinned, "rows": rows}
    except TrinoTableMissing:
        pass
    return {"status": "NO_DATA", "scope_id": scope_id, "rows": []}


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
        **identity(release.simulation_id),
        "release_id": release.release_id,
        "target_time": target.isoformat(),
        "status": release.status_at(datetime.now(UTC)),
        **repository.basin_detail(release, target, basin_id),
    }


@router.get("/analysis/basin-evidence")
def basin_evidence(repository: Repository, release_id: Identifier, target_time: AwareDatetime, basin_id: BasinId):
    release = repository.get(release_id)
    target = release.target(target_time)
    data = repository.basin_detail(release, target, basin_id)
    return JSONResponse({
        "release_id": release_id, "target_time": target.isoformat(), "basin_id": basin_id,
        "basin_version": release.basin_version, "graph_version": release.graph_version,
        "input_snapshots": [ref.model_dump() for ref in release.input_snapshot_refs],
        "output_snapshots": [ref.model_dump() for ref in release.output_snapshot_refs],
        "assessments": data["assessments"], "missing_window_hours": data["missing_window_hours"],
    }, headers={"Content-Disposition": 'attachment; filename="basin-evidence.json"'})


@router.get("/map/layers/facilities")
def facilities_map(repository: Repository, scope_id: Identifier, reference_release_id: Identifier | None = None):
    """Silver inventory, independent of whether Impact flagged an asset."""
    return facility_inventory(repository, scope_id, reference_release_id)


def facility_inventory(repository, scope_id, reference_release_id=None, *, public=False):
    release = repository.get(reference_release_id) if reference_release_id else None
    version = repository.basin_scope(scope_id, release)["basin_version"]

    def table(name):
        suffix = f" FOR VERSION AS OF {release.snapshot(name)}" if release else ""
        return f"lakehouse.{name}{suffix}"

    join = "JOIN" if public else "LEFT JOIN"
    public_filter = "WHERE NULLIF(trim(name), '') IS NOT NULL" if public else ""
    rows = repository.trino.query(f"""
        WITH links AS (
            SELECT facility_id, facility_version, array_sort(array_agg(DISTINCT basin_id)) AS basins
            FROM {table("silver.facility_basin")}
            WHERE basin_version = {sql_text(version)}
            GROUP BY facility_id, facility_version
        ), assets AS (
            SELECT facility_id, facility_version, name, facility_type, ST_GeomFromBinary(geometry_wkb) AS geom
            FROM {table("silver.dim_facility")}
            WHERE is_current AND crs = 'EPSG:4326'
        )
        SELECT facility_id, facility_type, name, basins, to_geojson_geometry(geom) AS geometry_json,
            ST_X(ST_Centroid(geom)) AS lon, ST_Y(ST_Centroid(geom)) AS lat
        FROM assets {join} links USING (facility_id, facility_version)
        {public_filter}
        ORDER BY facility_type, facility_id
    """, max_rows=10000)
    return {
        "type": "FeatureCollection", "basin_version": version,
        "features": [{
            "type": "Feature", **({} if public else {"id": row["facility_id"]}),
            "geometry": json.loads(row["geometry_json"]),
            "properties": {
                "name": row["name"], "category": row["facility_type"], "basins": row["basins"] or [],
                "center": [row["lon"], row["lat"]],
            },
        } for row in rows],
    }


@router.get("/map/layers/moisture")
def moisture_map(repository: Repository, scope_id: Identifier, target_time: AwareDatetime | None = None,
                 reference_release_id: Identifier | None = None):
    """Instantaneous ERA5-Land reference, distinct from Gold's event-start moisture."""
    release = repository.get(reference_release_id) if reference_release_id else None
    context = repository.basin_scope(scope_id, release) if release else repository.basin_scope(scope_id)
    version = context["basin_version"]
    snapshot = weather_snapshot(repository.trino)
    if snapshot is None:
        return {"values": {}}
    interval = (
        f"valid_time = from_iso8601_timestamp({sql_text(target_time.isoformat())})" if target_time
        else "valid_time BETWEEN current_timestamp - INTERVAL '60' DAY AND current_timestamp"
    )
    rows = repository.trino.query(f"""
        WITH readings AS (
            SELECT basin_id, value, valid_time,
                   dense_rank() OVER (ORDER BY valid_time DESC) AS time_rank,
                   row_number() OVER (PARTITION BY basin_id ORDER BY valid_time DESC,
                       available_at DESC, source_revision DESC, source_slice_id DESC) AS revision_rank
            FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {snapshot}
            WHERE basin_version = {sql_text(version)} AND {interval} AND available_at <= current_timestamp
              AND source_id = 'era5_land' AND source_product = 'reanalysis-era5-land'
              AND variable = 'soil_moisture' AND vertical_level = 'layer_1'
              AND unit = 'm3/m3' AND value_kind = 'instantaneous' AND model_run_time IS NULL
              AND source_revision >= 0 AND valid_coverage_fraction > 0 AND valid_coverage_fraction <= 1
        )
        SELECT basin_id, value, to_iso8601(valid_time) AS valid_at
        FROM readings WHERE time_rank = 1 AND revision_rank = 1 AND value BETWEEN 0 AND 1
    """, max_rows=len(context["rows"]))
    return {
        "basin_version": version, "source": "era5_land", "status": "SILVER", "snapshot_id": str(snapshot),
        "window_end": rows[0]["valid_at"] if rows else None,
        "values": {row["basin_id"]: row["value"] for row in rows},
    }
