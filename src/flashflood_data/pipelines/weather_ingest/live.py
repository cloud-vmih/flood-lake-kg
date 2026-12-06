"""Bound operational requests to files and forecast runs confirmed by the providers."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime, time, timedelta
from hashlib import sha256
from zoneinfo import ZoneInfo

from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects

IFS_LIVE_STREAM = "hres_live_day"
NOW_LIVE_CURSOR = "gauge_now_live"
_VIETNAM = ZoneInfo("Asia/Ho_Chi_Minh")
_HALF_HOUR = timedelta(minutes=30)
_CYCLE = timedelta(hours=6)
_LIVE_NOW_LIMIT = 4
TRANSPORT_OPTIONS = {
    "provider_asset_url", "provider_listing_revision", "provider_first_seen_at",
    "historical_gap_recovery",
}


def half_hour_floor(now: datetime) -> datetime:
    return now.replace(minute=now.minute // 30 * 30, second=0, microsecond=0)


def live_ifs_stream(stream):
    return stream.model_copy(update={"stream_id": IFS_LIVE_STREAM})


def _planned(config, stream, grid, bounds, start, end, options=None):
    return plan_expected_objects(
        source_id=config.source_id, source_version=config.source_version,
        spatial_scope_id=grid.scope_id, stream=stream, start=start, end=end,
        request_options={**stream.options, "aoi_bounds": list(bounds), **(options or {})},
        source_grid_version=grid.source_grid_version,
        cell_indices=tuple(grid.cell_index_by_grid_id.values()),
    )[0]


def _matching_rows(rows, config, stream, grid):
    for row in rows:
        if row.source_version != config.source_version or row.product != stream.product:
            continue
        selection = json.loads(row.selection_json)
        if (
            selection.get("stream_id") == stream.stream_id
            and selection.get("spatial_scope_id") == grid.scope_id
            and selection.get("cell_selection_digest") == grid.cell_selection_digest
        ):
            yield row, selection


def _now_plan(
    config, grid, now, bounds, inventory, available, limit, now_cursor, archive_scan_end,
    archive_exists, validated_revisions,
):
    from flashflood_data.pipelines.weather_ingest.gsmap_live import select_now_windows

    current_end = half_hour_floor(now)
    stream = config.streams[0]
    cursor = now_cursor or max(current_end - _HALF_HOUR, stream.start_at + _HALF_HOUR)
    cursor_ends = {
        cursor + index * _HALF_HOUR for index in range(1, 49)
        if cursor + index * _HALF_HOUR <= current_end
    }
    oldest_archive = cursor + _HALF_HOUR
    newest_archive = current_end - timedelta(hours=24)
    if oldest_archive <= newest_archive and archive_exists is not None and limit > 1:
        next_archive = oldest_archive if archive_scan_end is None else archive_scan_end + _HALF_HOUR
        if not oldest_archive <= next_archive <= newest_archive:
            next_archive = oldest_archive
        cursor_ends.add(next_archive)
    else:
        next_archive = None
    listed = tuple(
        asset for asset in available
        if now - timedelta(hours=24) <= asset.window.end <= current_end
    )
    valid_times = tuple(
        sorted({asset.window.start for asset in listed}
               | {current_end - index * _HALF_HOUR for index in range(1, 50)}
               | {end - timedelta(hours=1) for end in cursor_ends})
    )
    latest_rows = {}
    for row, selection in _matching_rows(inventory(valid_times), config, stream, grid):
        end = datetime.fromisoformat(selection["window_end"])
        current = latest_rows.get(end)
        if current is None or row.retrieved_at > current.retrieved_at:
            latest_rows[end] = row
    committed = {
        end: json.loads(row.provider_metadata_json or "{}").get("provider_listing_revision")
        for end, row in latest_rows.items()
    }
    committed.update({
        end: validated_revisions[end.isoformat()]
        for end in latest_rows if end.isoformat() in validated_revisions
    })
    selected = select_now_windows(
        listed, committed, expected_end=current_end, limit=limit, start_at=stream.start_at,
    )
    archive = None
    if (
        next_archive is not None and next_archive not in committed
        and all(asset.window.end != next_archive for asset in listed)
    ):
        candidate = _planned(
            config, stream, grid, bounds, next_archive - timedelta(hours=1), next_archive,
        )
        if archive_exists(candidate):
            archive = candidate
            selected = selected[:limit - 1]
    planned = []
    for asset in selected:
        item = _planned(config, stream, grid, bounds, asset.window.start, asset.window.end)
        options = {
            **item.options, "provider_asset_url": asset.url, "provider_first_seen_at": now.isoformat(),
        }
        if asset.revision is not None:
            options["provider_listing_revision"] = asset.revision
        planned.append(item.model_copy(update={"options": options}))
    if archive is not None:
        planned.append(archive.model_copy(update={
            "options": {
                **archive.options, "provider_first_seen_at": now.isoformat(),
                "historical_gap_recovery": True,
            },
        }))
    return planned, [row.object_id for row in latest_rows.values()], {
        "cursor": cursor.isoformat(),
        "expected_end": current_end.isoformat(),
        "archive_scan_end": next_archive.isoformat() if next_archive else None,
        "validated_revisions": {
            end.isoformat(): revision for end, revision in committed.items()
            if revision is not None and end >= newest_archive
        },
        "objects_by_end": {
            end.isoformat(): row.object_id for end, row in sorted(latest_rows.items())
        },
    }


def _ifs_plan(config, grid, now, bounds, inventory, cycle_lookup):
    from flashflood_data.pipelines.weather_ingest.ifs_live import plan_ifs_day

    stream = live_ifs_stream(config.streams[0])
    cycle_floor = now.replace(hour=now.hour // 6 * 6, minute=0, second=0, microsecond=0)
    candidates = tuple(cycle_floor - index * _CYCLE for index in range(8))
    stored = tuple(_matching_rows(inventory(candidates), config, stream, grid))
    known = max(
        (datetime.fromisoformat(selection["window_start"]) for _, selection in stored),
        default=None,
    )
    cycle = cycle_lookup(known)
    if cycle is None:
        return [], []
    local_now = now.astimezone(_VIETNAM)
    days = [local_now.date()]
    if local_now.time() >= time(23, 45):
        days.append(days[0] + timedelta(days=1))
    by_asset = {}
    for row, _ in stored:
        previous = by_asset.get(row.asset_id)
        if previous is None or row.retrieved_at > previous.retrieved_at:
            by_asset[row.asset_id] = row
    planned, raw = [], []
    for day in days:
        if cycle + timedelta(hours=35) < datetime.combine(day, time.min, _VIETNAM):
            continue
        options = plan_ifs_day(cycle, day)
        if not options:
            continue
        item = _planned(config, stream, grid, bounds, cycle, cycle + _CYCLE, options)
        # A cycle may supply separate local-day payloads at midnight.
        token = sha256(item.request_fingerprint.encode()).hexdigest()[:12]
        item = item.model_copy(update={"asset_id": f"{item.asset_id}-{day.isoformat()}-{token}"})
        if item.asset_id in by_asset:
            raw.append(by_asset[item.asset_id].object_id)
        else:
            planned.append(item.model_copy(update={
                "options": {**item.options, "provider_first_seen_at": now.isoformat()},
            }))
    # Finish earlier Raw commits even if a new cycle was announced while Bronze retried.
    for row, selection in stored:
        if selection.get("options", {}).get("target_day") in {day.isoformat() for day in days}:
            raw.append(row.object_id)
    return planned, raw


def plan_live_weather(
    config, grid, *, now, bounds, inventory, available=(), cycle_lookup=None, limit=None,
    now_cursor=None, archive_scan_end=None, archive_exists=None, validated_revisions=None,
):
    """Return a bounded source plan without touching the historical watermarks."""
    now = now.astimezone(UTC)
    if limit is not None and limit < 1:
        raise ValueError("live weather object limit must be positive")
    now_progress = None
    if config.provider == "gsmap" and config.streams[0].stream_id == "gauge_now":
        planned, raw, now_progress = _now_plan(
            config, grid, now, bounds, inventory, available,
            min(limit or _LIVE_NOW_LIMIT, _LIVE_NOW_LIMIT),
            now_cursor, archive_scan_end, archive_exists, validated_revisions or {},
        )
    elif config.provider == "ifs_openmeteo" and cycle_lookup is not None:
        planned, raw = _ifs_plan(config, grid, now, bounds, inventory, cycle_lookup)
    else:
        raise ValueError("live mode requires GSMaP NOW or IFS")
    return {
        "mode": "live",
        "spatial_scope_id": grid.scope_id,
        "streams": [],
        "missing": [item.model_dump(mode="json") for item in planned[:limit]],
        "existing_object_ids": list(dict.fromkeys(raw)),
        "now_progress": now_progress,
    }


def advance_now_cursor(progress, published_ids) -> datetime:
    """Advance only across consecutive windows with Bronze publication evidence."""
    cursor = datetime.fromisoformat(progress["cursor"])
    end = datetime.fromisoformat(progress["expected_end"])
    committed = {
        datetime.fromisoformat(value) for value, object_id in progress["objects_by_end"].items()
        if object_id in published_ids
    }
    while cursor < end and cursor + _HALF_HOUR in committed:
        cursor += _HALF_HOUR
    return cursor


def log_archive_deferred(error: Exception) -> None:
    logging.getLogger(__name__).warning(
        "weather_now_archive_deferred error_type=%s", type(error).__name__,
    )
