"""Read immutable replay timelines and their pinned slots."""

import json
from datetime import datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, Query, Request

from flashflood_data.serving.impact.api import AssessmentWindow, BasinId, Identifier, Repository
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.replay.forecast import replay_forecast
from flashflood_data.serving.replay.series import replay_basin_series, replay_priority_trend
from flashflood_data.serving.trino import ServingUnavailable, TrinoTableMissing, sql_text
from flashflood_data.shared.replay_contract import REPLAY_RAINFALL_POLICY

router = APIRouter(prefix="/api/v1/replays")
_RUNS = "lakehouse.gold.flood_replay_run"
_SLOTS = "lakehouse.gold.flood_replay_slot"
_PUBLISHED_REPLAY = (
    "status = 'READY' AND json_extract_scalar(exposure_context, '$.rainfall_source_policy') = "
    + sql_text(REPLAY_RAINFALL_POLICY)
)
_PROJECTION = """
    replay_run_id, flood_event_id, event_revision, replay_kind, spatial_scope_id,
    to_iso8601(timeline_start) AS timeline_start, to_iso8601(timeline_end) AS timeline_end,
    to_iso8601(published_at) AS published_at, slot_step_minutes, slot_snapshot_id
"""


@router.get("")
def list_replays(repository: Repository, scope_id: Identifier) -> dict:
    try:
        runs = repository.trino.query(
            f"""
            SELECT {_PROJECTION}
            FROM {_RUNS} WHERE {_PUBLISHED_REPLAY} AND spatial_scope_id = {sql_text(scope_id)}
            ORDER BY timeline_start DESC, published_at DESC, replay_run_id LIMIT 50
        """,
            max_rows=50,
        )
    except TrinoTableMissing:
        runs = []
    return {"runs": runs}


@router.get("/{replay_run_id}/slots")
def replay_timeline(repository: Repository, replay_run_id: Identifier) -> dict:
    condition = "replay_run_id = " + sql_text(replay_run_id)
    try:
        runs = repository.trino.query(
            f"""
            SELECT {_PROJECTION}, exposure_context, input_snapshot_refs FROM {_RUNS}
            WHERE {_PUBLISHED_REPLAY} AND {condition} LIMIT 2
        """,
            max_rows=2,
        )
    except TrinoTableMissing as error:
        raise UnknownRelease("Replay has no published timeline") from error
    if not runs:
        raise UnknownRelease("Replay has no published timeline")
    if len(runs) != 1:
        raise ServingUnavailable("Published replay identifier is duplicated")
    run = runs[0]
    repository.authorize_scope(run["spatial_scope_id"])
    snapshot = int(run["slot_snapshot_id"])
    start = datetime.fromisoformat(run["timeline_start"])
    end = datetime.fromisoformat(run["timeline_end"])
    step = timedelta(minutes=int(run["slot_step_minutes"]))
    if snapshot < 1 or step != timedelta(hours=1) or not step <= end - start <= step * 72:
        raise ServingUnavailable("Published replay clock is invalid")
    rows = repository.trino.query(
        f"""
        SELECT slot_index, to_iso8601(slot_time) AS slot_time,
               assessment_set_refs, release_refs, data_status, coverage_summary, reason_codes
        FROM {_SLOTS} FOR VERSION AS OF {snapshot} WHERE {condition}
        ORDER BY slot_index
    """,
        max_rows=72,
    )
    if len(rows) != (end - start) // step or any(
        row["slot_index"] != index
        or datetime.fromisoformat(row["slot_time"]) != start + step * index
        for index, row in enumerate(rows)
    ):
        raise ServingUnavailable("Published replay slots do not match the pinned clock")
    for row in rows:
        for field in ("assessment_set_refs", "release_refs", "coverage_summary"):
            row[field] = json.loads(row[field])
    run["exposure_context"] = json.loads(run["exposure_context"])
    run["input_snapshot_refs"] = json.loads(run["input_snapshot_refs"])
    return {"run": run, "slots": rows}


@router.get("/{replay_run_id}/basins/{basin_id}")
def replay_basin(repository: Repository, replay_run_id: Identifier, basin_id: BasinId) -> dict:
    return replay_basin_series(repository, replay_timeline(repository, replay_run_id), basin_id)


@router.get("/{replay_run_id}/basins/{basin_id}/forecast")
def forecast(
    request: Request,
    repository: Repository,
    replay_run_id: Identifier,
    basin_id: BasinId,
    window_hours: AssessmentWindow = AssessmentWindow.THREE_HOURS,
    lead_hours: Annotated[int, Query(ge=1, le=24)] = 3,
    availability: Literal["recorded", "estimated"] = "recorded",
    snapshot_id: Annotated[int | None, Query(gt=0, le=2**63 - 1)] = None,
) -> dict:
    return replay_forecast(
        repository,
        replay_timeline(repository, replay_run_id),
        basin_id,
        hours=int(window_hours),
        lead=lead_hours,
        availability=availability,
        pinned=snapshot_id,
        driver=getattr(request.app.state, "kg_driver", None),
    )


@router.get("/{replay_run_id}/priority-trend")
def priority_trend(repository: Repository, replay_run_id: Identifier) -> dict:
    return replay_priority_trend(repository, replay_timeline(repository, replay_run_id))
