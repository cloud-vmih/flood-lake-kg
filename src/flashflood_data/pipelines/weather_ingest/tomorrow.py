"""Tomorrow.io Timelines v4 capture and normalization for the minute pilot."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from tempfile import mkdtemp
from typing import TYPE_CHECKING

from flashflood_data.pipelines.weather_ingest.openweather import Capture, _number

if TYPE_CHECKING:
    import httpx

TIMELINES_URL = "https://api.tomorrow.io/v4/timelines"
PRODUCT = "precipitation_1min"
UTC = timezone.utc  # noqa: UP017 - the Spark image uses Python 3.10.


class TomorrowHTTPError(RuntimeError):
    def __init__(self, status_code: int):
        super().__init__(f"Tomorrow.io returned HTTP {status_code}")
        self.status_code = status_code


class TomorrowRateLimited(TomorrowHTTPError):
    def __init__(self, retry_after: str | None):
        super().__init__(429)
        self.retry_after = retry_after

    def resume_at(self, now: datetime) -> datetime:
        if self.retry_after:
            if self.retry_after.isdecimal():
                return now + timedelta(seconds=max(1, int(self.retry_after)))
            try:
                parsed = parsedate_to_datetime(self.retry_after)
                if parsed.utcoffset() is not None:
                    return max(parsed, now + timedelta(seconds=1))
            except (TypeError, ValueError, OverflowError):
                pass
        return now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)


@dataclass(frozen=True)
class TomorrowCapture(Capture):
    source_id = "tomorrow_io"
    source_version = "v4"
    product = PRODUCT
    source_uri = TIMELINES_URL

    def parse(self, raw: bytes | None = None) -> list[dict]:
        payload = json.loads(self.raw if raw is None else raw)
        timelines = payload["data"]["timelines"]
        minute_timelines = [timeline for timeline in timelines if timeline["timestep"] == "1m"]
        if len(minute_timelines) != 1 or not minute_timelines[0]["intervals"]:
            raise ValueError("expected one non-empty Tomorrow.io 1m timeline")
        if not self.location_id.strip():
            raise ValueError("location_id is required")

        minutes = {}
        for item in minute_timelines[0]["intervals"]:
            stamp = item["startTime"]
            if stamp.endswith("Z"):
                stamp = stamp[:-1] + "+00:00"
            start = datetime.fromisoformat(stamp)
            if start.utcoffset() is None or start.second or start.microsecond:
                raise ValueError("startTime must be timezone-aware and minute-aligned")
            start = start.astimezone(UTC)
            if start in minutes:
                raise ValueError("duplicate Tomorrow.io interval")
            values = item["values"]
            rate = values.get("rainIntensity")
            probability = values.get("precipitationProbability")
            rate = None if rate is None else _number(rate, "rainIntensity")
            probability = (
                None if probability is None else _number(probability, "precipitationProbability")
            )
            if probability is not None and probability > 100:
                raise ValueError("precipitationProbability must be at most 100")
            minutes[start] = rate, probability

        ordered = sorted(minutes.items())
        revision = hashlib.sha256(json.dumps([
            self.source_id, self.source_version, self.product, self.location_id,
            [(start.isoformat(), rate, probability) for start, (rate, probability) in ordered],
        ]).encode()).hexdigest()
        return [{
            "location_id": self.location_id,
            "forecast_revision_id": revision,
            "valid_start": start.isoformat(),
            "valid_end": (start + timedelta(minutes=1)).isoformat(),
            "rain_raw": rate,
            "raw_unit": "mm/h",
            "rain_rate_mm_h": rate,
            "rainfall_mm": None if rate is None else rate / 60,
            "precipitation_probability_pct": probability,
            "issued_at": None,
            "retrieved_at": self.retrieved_at.astimezone(UTC).isoformat(),
            "object_id": self.object_id,
            "quality_status": "NO_DATA" if rate is None else "PASS",
        } for start, (rate, probability) in ordered]


def fetch_minute_timeline(
    client: httpx.Client, *, api_key: str, latitude: float, longitude: float,
    start: datetime,
) -> bytes:
    """Fetch one location and one hour, without retries or credential-bearing errors."""
    import httpx

    if not api_key or any(char.isspace() for char in api_key):
        raise ValueError("set TOMORROW_API_KEY in .env")
    try:
        response = client.post(
            TIMELINES_URL,
            headers={"apikey": api_key},
            json={
                "location": [latitude, longitude],
                "fields": ["rainIntensity", "precipitationProbability"],
                "timesteps": ["1m"],
                "units": "metric",
                "startTime": start.isoformat(),
                "endTime": (start + timedelta(minutes=59)).isoformat(),
            },
        )
    except httpx.RequestError as exc:
        raise RuntimeError(f"Tomorrow.io connection failed: {type(exc).__name__}") from None
    if response.status_code == 429:
        raise TomorrowRateLimited(response.headers.get("Retry-After"))
    if response.status_code != 200:
        raise TomorrowHTTPError(response.status_code)
    return response.content.replace(api_key.encode(), b"REDACTED")


def collect_minute_capture(
    client: httpx.Client, *, api_key: str, latitude: float, longitude: float,
    location_id: str, output_dir: Path, request_id: str | None = None,
) -> Path:
    """Save the response and sidecar consumed by the existing Raw-to-Silver command."""
    start = datetime.now(UTC).replace(second=0, microsecond=0) + timedelta(minutes=1)
    raw = fetch_minute_timeline(
        client, api_key=api_key, latitude=latitude, longitude=longitude, start=start,
    )
    retrieved_at = datetime.now(UTC)
    prefix = ".tomorrow-stage." if request_id else "tomorrow-1min."
    capture = Path(mkdtemp(prefix=prefix, dir=output_dir))
    (capture / "response.json").write_bytes(raw)
    (capture / "metadata.txt").write_text(
        f"location_id={location_id}\nlatitude={latitude}\nlongitude={longitude}\n"
        f"source_id=tomorrow_io\nsource_version=v4\nproduct={PRODUCT}\n"
        f"request_id={request_id or capture.name}\nretrieved_at={retrieved_at.isoformat()}\n",
        encoding="utf-8",
    )
    if request_id:
        destination = output_dir / f"tomorrow-1min.{request_id}"
        capture.rename(destination)
        return destination
    return capture
