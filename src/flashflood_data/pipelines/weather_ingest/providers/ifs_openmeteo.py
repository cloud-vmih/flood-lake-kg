"""IFS HRES individual-cycle acquisition through Open-Meteo Single Runs."""

import json
import math
import os
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import sleep

import httpx

from flashflood_data.pipelines.weather_ingest.grids import GridRegistration, grid_cell_center
from flashflood_data.pipelines.weather_ingest.ifs_live import (
    IFS_CYCLE_STEP,
    ifs_cycle_time,
    ifs_forecast_hour,
)
from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherPipelineConfig,
    WeatherStreamConfig,
)
from flashflood_data.pipelines.weather_ingest.providers.base import target_path
from flashflood_data.storage.atomic import atomic_target

_REQUEST_INTERVAL_SECONDS = 8
_CLOCK_PROBE_LAG = timedelta(hours=4)
_PROBE_HOURS = 3


def ifs_request_points(grid: GridRegistration) -> list[tuple[int, float, float]]:
    cells = sorted(grid.cell_index_by_grid_id.items(), key=lambda item: item[1])
    return [(index, *grid_cell_center(grid.definition, grid_id)) for grid_id, index in cells]


def tag_ifs_point_responses(
    payload: object, points: list[tuple[int, float, float]]
) -> list[dict[str, object]]:
    """Attach the requested grid point to each Open-Meteo location result."""
    entries = payload if isinstance(payload, list) else [payload]
    if len(entries) != len(points) or any(not isinstance(row, dict) for row in entries):
        raise ValueError("Open-Meteo response count does not match the requested points")
    # Open-Meteo omits location_id for the first location (ID 0).
    has_ids = any("location_id" in row for row in entries)
    by_id = {}
    for order, row in enumerate(entries):
        index = row.get("location_id", 0) if has_ids else order
        if type(index) is not int or not 0 <= index < len(points) or index in by_id:
            raise ValueError("Open-Meteo returned invalid or duplicate location_id")
        by_id[index] = row
    return [
        {**by_id[i], "cell_index": cell, "requested_latitude": lat, "requested_longitude": lon}
        for i, (cell, lat, lon) in enumerate(points)
    ]


class IfsOpenMeteoProvider:
    """Download one archived IFS cycle over the configured AOI sampling grid."""

    def __init__(
        self,
        config: WeatherPipelineConfig,
        stream: WeatherStreamConfig,
        *,
        grid: GridRegistration,
        environment: Mapping[str, str] | None = None,
        client: object | None = None,
        sleeper: Callable[[float], None] = sleep,
    ) -> None:
        self.config = config
        self.stream = stream
        self.grid = grid
        self.environment = os.environ if environment is None else environment
        self.client = httpx.Client(timeout=180, follow_redirects=True) if client is None else client
        self.sleep = sleeper

    def discover_cycle(
        self,
        now: datetime,
        *,
        metadata_url: str | None = None,
        known_cycle: datetime | None = None,
    ) -> datetime | None:
        """Confirm a newly advertised or scheduled cycle at one AOI point."""
        if now.tzinfo is None:
            raise ValueError("IFS discovery time must be timezone-aware")
        now = now.astimezone(UTC)
        if known_cycle is not None:
            known_cycle = ifs_cycle_time(known_cycle)
        advertised = self._metadata_cycle(metadata_url, now) if metadata_url else None
        clock_hint = now - _CLOCK_PROBE_LAG
        recent = clock_hint.replace(
            hour=clock_hint.hour // 6 * 6, minute=0, second=0, microsecond=0,
        )
        latest = max(advertised, recent) if advertised else recent
        for candidate in (latest, latest - IFS_CYCLE_STEP):
            if known_cycle is not None and candidate <= known_cycle:
                break
            if self._probe_cycle(candidate):
                return candidate
        return known_cycle

    def _metadata_cycle(self, url: str, now: datetime) -> datetime | None:
        response = self.client.get(url, timeout=15)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        try:
            raw = response.json()["last_run_initialisation_time"]
            if type(raw) is not int:
                return None
            candidate = ifs_cycle_time(datetime.fromtimestamp(raw, tz=UTC))
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            return None
        return candidate if candidate <= now else None

    def _probe_cycle(self, cycle: datetime) -> bool:
        points = ifs_request_points(self.grid)
        if not points:
            raise ValueError("Open-Meteo cycle probe requires an AOI point")
        response = self._request_forecast(cycle, points[:1], ("precipitation",), _PROBE_HOURS)
        if response.status_code in {400, 404}:
            try:
                payload = response.json()
            except ValueError:
                payload = {}
            reason = payload.get("reason") if isinstance(payload, dict) else None
            if isinstance(reason, str) and reason.casefold() in {
                "the requested model run is not available",
                "the requested model run is not available.",
            }:
                return False
        response.raise_for_status()
        [row] = tag_ifs_point_responses(response.json(), points[:1])
        hourly = row["hourly"]
        return any(
            cycle < ifs_forecast_hour(hour) < cycle + timedelta(hours=_PROBE_HOURS)
            and type(value) in {float, int}
            and math.isfinite(value)
            and value >= 0
            for hour, value in zip(hourly["time"], hourly["precipitation"], strict=True)
        )

    def fetch(self, planned: PlannedWeatherObject, target_dir: Path) -> FetchedWeatherObject:
        batch_size = int(self.stream.options.get("point_batch_size", 50))
        responses: list[dict[str, object]] = []
        points = ifs_request_points(self.grid)
        if not points or batch_size < 1:
            raise ValueError("Open-Meteo fetch requires at least one point and a positive batch size")
        run = (planned.model_run_time or planned.window.start).astimezone(UTC)
        path = target_path(target_dir, planned, self.stream.filename_suffix)
        checkpoint_times: list[float] = []
        for offset in range(0, len(points), batch_size):
            batch = points[offset : offset + batch_size]
            checkpoint = path.with_name(f".{path.name}.{planned.request_fingerprint}.{offset}.json")
            try:
                saved = json.loads(checkpoint.read_text(encoding="utf-8"))
                responses.extend(tag_ifs_point_responses(saved, batch))
            except (OSError, ValueError):
                tagged, payload = self._fetch_points(planned, run, batch)
                with atomic_target(checkpoint) as temporary:
                    temporary.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
                responses.extend(tagged)
            checkpoint_times.append(checkpoint.stat().st_mtime)
        document = {
            "schema_version": 2,
            "source_cycle_id": planned.source_cycle_id,
            "model_run_time": run.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "responses": responses,
        }
        with atomic_target(path) as temporary:
            temporary.write_text(json.dumps(document, separators=(",", ":")), encoding="utf-8")
        now = datetime.fromtimestamp(max(checkpoint_times), tz=UTC)
        return FetchedWeatherObject(
            planned=planned,
            path=path,
            filename=path.name,
            media_type=self.stream.media_type,
            source_uri=str(self.stream.endpoint),
            retrieved_at=now,
            available_at=now,
            provider_issued_at=run,
            provider_metadata={
                "provider": "Open-Meteo",
                "model": self.stream.options.get("model", "ecmwf_ifs"),
                "point_count": len(points),
            },
        )

    def _fetch_points(
        self,
        planned: PlannedWeatherObject,
        run: datetime,
        batch: list[tuple[int, float, float]],
    ) -> tuple[list[dict[str, object]], object]:
        hours = int(planned.options.get("forecast_hours", self.stream.options.get("forecast_hours", 360)))
        response = self._request_forecast(run, batch, planned.variables, hours)
        response.raise_for_status()
        payload = response.json()
        return tag_ifs_point_responses(payload, batch), payload

    def _request_forecast(
        self,
        run: datetime,
        batch: list[tuple[int, float, float]],
        variables: tuple[str, ...],
        forecast_hours: int,
    ) -> httpx.Response:
        params: dict[str, object] = {
            "latitude": ",".join(str(lat) for _, lat, _ in batch),
            "longitude": ",".join(str(lon) for _, _, lon in batch),
            "hourly": ",".join(variables),
            "models": str(self.stream.options.get("model", "ecmwf_ifs")),
            "run": run.strftime("%Y-%m-%dT%H:%M"),
            "timezone": "UTC",
            "forecast_hours": forecast_hours,
        }
        api_key = self.environment.get("OPEN_METEO_API_KEY")
        if api_key:
            params["apikey"] = api_key
        # Pace the first request too so mapped cycles share the same spacing.
        self.sleep(_REQUEST_INTERVAL_SECONDS)
        return self.client.get(str(self.stream.endpoint), params=params)
