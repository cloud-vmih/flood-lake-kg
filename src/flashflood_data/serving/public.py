"""Read-only, field-filtered maps and reviewed content for the public dashboard."""

from typing import Literal

from fastapi import APIRouter, Request, Response
from pydantic import AwareDatetime

from flashflood_data.serving import events
from flashflood_data.serving.impact.api import (
    AssessmentWindow,
    BasinId,
    Identifier,
    Repository,
    basin_base,
    basin_communes,
    basin_map,
    facility_inventory,
    release_at_hour,
)
from flashflood_data.serving.inventory import inventory
from flashflood_data.serving.live.grid import grid_history, grid_latest
from flashflood_data.serving.rain import rain_map
from flashflood_data.serving.replay.api import list_replays, replay_timeline

router = APIRouter(prefix="/api/v1/public")
_RELEASE = "release_id scope_id run_mode product_view target_times published_at freshness_deadline basin_version"
_BASIN = "basin_id priority_level data_status rainfall_mm runoff_mm soil_moisture_at_event_start"
_EVENT = "flood_event_id event_revision event_type start_time end_time time_precision admin_name footprint_verified basins replay_runs"
_REPLAY = "replay_run_id flood_event_id event_revision replay_kind spatial_scope_id timeline_start timeline_end published_at slot_step_minutes"


def fields(value, names):
    return {key: value[key] for key in names.split() if key in value}


def release_summary(result):
    return {"status": result["status"],
            "release": fields(result["release"], _RELEASE) if result["release"] else None}


@router.get("/releases/latest")
def latest(repository: Repository, scope_id: Identifier, run_mode: Literal["operational", "retrospective"] = "operational",
           product_view: Literal["CURRENT", "PROJECTED"] = "CURRENT"):
    from flashflood_data.serving.impact.api import latest_release

    return release_summary(latest_release(repository, scope_id, run_mode, product_view))


@router.get("/releases/{release_id}")
def pinned(repository: Repository, release_id: Identifier):
    from flashflood_data.serving.impact.api import pinned_release

    return release_summary(pinned_release(repository, release_id))


@router.get("/history/release")
def historical_release(repository: Repository, scope_id: Identifier, target_time: AwareDatetime):
    return release_summary(release_at_hour(repository, scope_id, target_time))


@router.get("/basins")
def basins(repository: Repository, release_id: Identifier, target_time: AwareDatetime | None = None,
           window_hours: AssessmentWindow = AssessmentWindow.THREE_HOURS):
    result = basin_map(repository, release_id, target_time, window_hours)
    for feature in result["features"]:
        feature["properties"] = fields(feature["properties"], _BASIN)
    return result


@router.get("/basins/base")
def base(repository: Repository, scope_id: Identifier, reference_release_id: Identifier | None = None):
    result = basin_base(repository, scope_id, reference_release_id)
    result.pop("snapshot_id", None)
    for feature in result["features"]:
        feature["properties"] = fields(feature["properties"], "basin_id")
    return result


@router.get("/basins/communes")
def communes(repository: Repository, scope_id: Identifier, reference_release_id: Identifier | None = None):
    result = basin_communes(repository, scope_id, reference_release_id)
    return fields(result, "status scope_id basin_version rows")


@router.get("/facilities")
def facilities(repository: Repository, scope_id: Identifier):
    return facility_inventory(repository, scope_id, public=True)


def public_weather(result):
    return {**result, "sources": [fields(source, "source status model_run_time available_at expires_at windows")
                                  for source in result["sources"]]}


@router.get("/weather")
async def weather(request: Request, response: Response, scope_id: Identifier, basin_id: BasinId | None = None):
    return public_weather(await grid_latest(request, response, scope_id, basin_id))


@router.get("/weather/history")
async def weather_history(request: Request, response: Response, scope_id: Identifier, target_time: AwareDatetime,
                          basin_id: BasinId | None = None):
    return public_weather(await grid_history(request, response, scope_id, target_time, basin_id))


router.add_api_route("/rain", rain_map, methods=["GET"])


@router.get("/events")
def event_list(repository: Repository, scope_id: Identifier, basin_id: BasinId | None = None):
    result = events.events(repository, scope_id, basin_id, linked_only=True)
    return {"events": [fields(item, _EVENT) for item in result["events"]], "truncated": result["truncated"]}


@router.get("/events/{event_id}")
def event_record(repository: Repository, event_id: Identifier, scope_id: Identifier,
                 replay_run_id: Identifier | None = None):
    result = events.event_detail(repository, event_id, scope_id, replay_run_id, linked_only=True)
    return {"event": fields(result["event"], _EVENT),
            "evidence": [fields(row, "title time_text place_text source_url published_at") for row in result["evidence"]],
            "basins": [fields(row, "basin_id relation_type footprint_verified affected_area_km2") for row in result["basins"]]}


@router.get("/replays")
def replays(repository: Repository, scope_id: Identifier):
    return {"runs": [fields(row, _REPLAY) for row in list_replays(repository, scope_id)["runs"]]}


@router.get("/replays/{replay_run_id}/slots")
def replay(repository: Repository, replay_run_id: Identifier):
    result = replay_timeline(repository, replay_run_id)
    slots = []
    for slot in result["slots"]:
        row = fields(slot, "slot_index slot_time data_status")
        row["release_refs"] = [fields(ref, "release_id target_time product_view") for ref in slot["release_refs"]
                               if repository.published(ref["release_id"], ref["product_view"])]
        slots.append(row)
    return {"run": fields(result["run"], _REPLAY), "slots": slots}


@router.get("/inventory/{section}")
def inventory_summary(repository: Repository, scope_id: Identifier,
                      section: Literal["population", "rivers", "roads", "facilities"]):
    return inventory(repository=repository, section=section, scope_id=scope_id)
