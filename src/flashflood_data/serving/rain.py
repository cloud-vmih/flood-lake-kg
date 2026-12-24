"""Basin rainfall maps with exact intervals and a single source per map."""

from datetime import UTC, datetime, timedelta
from typing import Literal

from fastapi import HTTPException, Request, Response
from pydantic import AwareDatetime
from starlette.concurrency import run_in_threadpool

from flashflood_data.serving.impact.api import AssessmentWindow, Identifier, Repository
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.live.forecast_outlook import ifs_outlook, reference_data
from flashflood_data.serving.live.grid import (
    _current,
    _historical_readings,
    _silver_readings,
    project_snapshot,
)

RainSource = Literal["rain", "gsmap_now", "pdir_now", "ifs_precip", "gsmap_standard", "era5_rain"]


def rain_surface(readings, products, end, hours, *, forecast, now):
    groups = {}
    span = timedelta(hours=hours)
    for basin, sources in readings.items():
        for source in products:
            item = sources.get(source)
            if item is None:
                continue
            group = (source, item["basin_version"], item["status"], item["model_run_time"], item.get("expires_at"))
            windows = groups.setdefault(group, {}).setdefault(basin, {})
            for window in item["windows"]:
                last = datetime.fromisoformat(window["window_end"])
                start = datetime.fromisoformat(window["window_start"])
                if start < last and window["value_mm"] is not None:
                    prior = windows.get(last)
                    if prior is None or start > prior[0]:
                        windows[last] = (start, window["value_mm"], window.get("coverage"))

    ranked = []
    for (source, version, status, cycle, expiry), by_basin in groups.items():
        times = {end} if end is not None else {stamp for windows in by_basin.values() for stamp in windows}
        for stamp in times:
            if (stamp > now) != forecast:
                continue
            start = stamp - span
            values, coverage = {}, {}
            for basin, windows in by_basin.items():
                cursor, total, fractions = stamp, 0.0, []
                while cursor > start and (window := windows.get(cursor)) is not None:
                    cursor, value, fraction = window
                    total += value
                    fractions.append(fraction)
                if cursor == start:
                    values[basin] = total
                    coverage[basin] = min(fractions) if all(fraction is not None for fraction in fractions) else None
            if values:
                rank = (-stamp.timestamp() if forecast else stamp.timestamp(), -products.index(source),
                        cycle or "", status == "PROVISIONAL", len(values))
                ranked.append((rank, {"values": values, "coverage": coverage, "source": source,
                                     "basin_version": version, "availability": status, "status": status,
                                     "model_run_time": cycle, "expires_at": expiry,
                                     "window_start": start.isoformat(), "window_end": stamp.isoformat()}))
    return max(ranked, key=lambda item: item[0])[1] if ranked else None


async def rain_map(request: Request, response: Response, repository: Repository, scope_id: Identifier,
                   source: RainSource = "rain", target_time: AwareDatetime | None = None,
                   window_hours: AssessmentWindow = AssessmentWindow.THREE_HOURS, release_id: Identifier | None = None,
                   historical: bool = False):
    repository.authorize_scope(scope_id)
    response.headers["Cache-Control"] = "no-store"
    now = datetime.now(UTC)
    common = {"scope_id": scope_id, "unit": "mm", "window_hours": int(window_hours)}
    basin_version = None
    if release_id:
        release = await run_in_threadpool(repository.get, release_id)
        if release.scope_id != scope_id or release.run_mode != "retrospective":
            raise UnknownRelease("Mưa phát lại cần release hồi cứu thuộc đúng địa bàn.")
        end = release.target(target_time)
        features = await run_in_threadpool(repository.basin_map, release, end, window_hours)
        values = {feature["properties"]["basin_id"]: feature["properties"]["rainfall_mm"] for feature in features
                  if feature["properties"].get("rainfall_mm") is not None}
        if values:
            return {**common, "release_id": release_id, "basin_version": release.basin_version,
                    "window_start": (end - timedelta(hours=window_hours)).isoformat(), "window_end": end.isoformat(),
                    "source": "published_assessment", "status": "PUBLISHED", "availability": "PUBLISHED",
                    "quality": "PARTIAL" if len(values) < len(features) else "OK", "values": values, "coverage": {}}
        # A replay release can publish fewer assessment windows than the original weather covers.
        target_time, historical, source = end, True, "rain"
        basin_version = release.basin_version

    state = request.app.state
    forecast = source == "ifs_precip"
    products = (("gsmap_standard", "era5_rain") if historical else ("gsmap_now", "pdir_now")) if source == "rain" else (source,)
    if historical:
        if target_time is None or target_time > now:
            raise HTTPException(422, "Chọn giờ đã qua để xem mưa lịch sử.")
        readings = {}
        for offset in range(window_hours):
            part = await _historical_readings(state, scope_id, target_time - timedelta(hours=offset))
            for basin, sources in part.items():
                output = readings.setdefault(basin, {})
                for key, item in sources.items():
                    if (key in products and item["model_run_time"] is None
                            and (basin_version is None or item["basin_version"] == basin_version)):
                        combined = output.setdefault(key, {**item, "windows": []})
                        combined["windows"].extend(item["windows"])
        surface = rain_surface(readings, products, target_time, window_hours, forecast=False, now=now)
    else:
        snapshots = await _current(state, scope_id)
        provisional = {}
        for source_id in products:
            item = snapshots.get(source_id)
            if item:
                for basin in {key for window in item["windows"] for key in window["basins"]}:
                    provisional.setdefault(basin, {})[source_id] = project_snapshot(item, basin)
        surface = rain_surface(provisional, products, target_time, window_hours, forecast=forecast, now=now)
        if surface is None:
            readings = await _silver_readings(state, scope_id)
            surface = rain_surface(readings, products, target_time, window_hours, forecast=forecast, now=now)
    if surface is None:
        return {**common, "status": "NO_DATA", "availability": "NO_DATA", "quality": "UNKNOWN", "values": {}, "coverage": {}}
    if forecast and not historical:
        surface["outlook"] = ifs_outlook(surface, reference_data(), scope_id, int(window_hours), now)
    return {**common, **surface, "quality": "PARTIAL"}
