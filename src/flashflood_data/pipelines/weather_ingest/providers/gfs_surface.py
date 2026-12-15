"""Read SSRUN messages from the NOAA GFS public surface-flux archive."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherStreamConfig,
)
from flashflood_data.pipelines.weather_ingest.providers.base import target_path
from flashflood_data.storage.atomic import atomic_target

PRODUCT = "noaa_gfs_surface_flux"
VARIABLE = "surface_runoff"
NATIVE_UNIT = "kg/m2"
ACCUMULATION = "forecast_accumulation"


def forecast_hour_count(options) -> int:
    hours = options.get("forecast_hours")
    if type(hours) is not int or not 6 <= hours <= 24:
        raise ValueError("GFS scope requires 6 to 24 hourly forecast steps per cycle")
    return hours


def runoff_message(client: httpx.Client, url: str, index: str) -> bytes:
    rows = [line.split(":") for line in index.splitlines() if line.strip()]
    matches = [offset for offset, row in enumerate(rows) if row[3:5] == ["SSRUN", "surface"]]
    if len(matches) != 1 or matches[0] == len(rows) - 1:
        raise ValueError("GFS index must identify exactly one bounded SSRUN message")
    idx = matches[0]
    start, stop = int(rows[idx][1]), int(rows[idx + 1][1])
    if start < 0 or not 0 < stop - start <= 16 * 1024 * 1024:
        raise ValueError("GFS indexed message length exceeds the supported range")
    with client.stream("GET", url, headers={"Range": f"bytes={start}-{stop - 1}"}) as response:
        response.raise_for_status()
        if response.status_code != 206 or not response.headers.get("Content-Range", "").startswith(
            f"bytes {start}-{stop - 1}/"
        ):
            raise ValueError("GFS server did not return the requested byte range")
        payload = bytearray()
        for chunk in response.iter_bytes():
            payload.extend(chunk)
            if len(payload) > stop - start:
                raise ValueError("GFS response exceeds its indexed message")
    if len(payload) != stop - start or payload[:4] != b"GRIB" or payload[-4:] != b"7777":
        raise ValueError("GFS response is not a complete indexed GRIB message")
    return bytes(payload)


class GfsSurfaceProvider:
    def __init__(self, stream: WeatherStreamConfig, *, client: httpx.Client | None = None):
        self.stream = stream
        self.client = client

    def cycle_available(self, cycle: datetime, *, forecast_hours: int) -> bool:
        """Probe the last required lead before downloading the cycle."""
        if not self.stream.endpoint:
            raise ValueError("GFS requires an archive endpoint")
        base = self.stream.endpoint.rstrip("/")
        index = f"{base}/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/gfs.t{cycle:%H}z.sfluxgrbf{forecast_hours:03d}.grib2.idx"
        session = nullcontext(self.client) if self.client is not None else httpx.Client(timeout=10)
        with session as client:
            response = client.head(index)
            if response.status_code in (403, 404):
                return False
            response.raise_for_status()
        return True

    def fetch(self, planned: PlannedWeatherObject, target_dir: Path) -> FetchedWeatherObject:
        cycle = planned.model_run_time
        if (
            cycle is None or cycle != planned.window.start or cycle.utcoffset() != timedelta(0)
            or cycle.hour not in (0, 6, 12, 18) or cycle.minute or cycle.second or cycle.microsecond
            or planned.window.end != cycle + timedelta(hours=6)
            or planned.product != PRODUCT or planned.variables != (VARIABLE,)
        ):
            raise ValueError("GFS requires one aligned six-hour cycle anchor and the SSRUN variable")
        if not self.stream.endpoint:
            raise ValueError("GFS requires an archive endpoint")
        hours = forecast_hour_count(planned.options)
        prefix = (
            f"{self.stream.endpoint.rstrip('/')}/gfs.{cycle:%Y%m%d}/{cycle:%H}/atmos/"
            f"gfs.t{cycle:%H}z.sfluxgrbf"
        )
        path = target_path(target_dir, planned, ".grib2")
        indexes = {}
        session = nullcontext(self.client) if self.client is not None else httpx.Client(timeout=45)
        with session as client, atomic_target(path) as temporary, temporary.open("wb") as output:
            for lead in range(1, hours + 1):
                url = f"{prefix}{lead:03d}.grib2"
                index = client.get(f"{url}.idx").raise_for_status()
                output.write(runoff_message(client, url, index.text))
                indexes[str(lead)] = index.headers.get("Last-Modified")
        received = datetime.now(UTC)
        return FetchedWeatherObject(
            planned=planned, path=path, filename=path.name, media_type="application/x-grib2",
            source_uri=f"{prefix}{hours:03d}.grib2", retrieved_at=received, available_at=received,
            provider_metadata={"archive_index_last_modified_by_lead": indexes},
        )
