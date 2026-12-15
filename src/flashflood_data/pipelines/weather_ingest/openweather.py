"""Parse an archived OpenWeather One Call 4.0 minute timeline."""

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

UTC = timezone.utc  # noqa: UP017 - the Spark image uses Python 3.10.


def parse_minute_timeline(
    raw: bytes, *, location_id: str, retrieved_at: datetime, object_id: str,
    interval_minutes: int = 1,
) -> list[dict]:
    if not location_id.strip() or not object_id.strip():
        raise ValueError("location_id and object_id are required")
    if retrieved_at.utcoffset() is None:
        raise ValueError("retrieved_at must include a timezone")
    payload = json.loads(raw)
    minutes = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(minutes, list) or not minutes:
        raise ValueError("expected a non-empty One Call 4.0 data array")

    values: dict[int, tuple[float | None, float | None]] = {}
    for record in minutes:
        if not isinstance(record, dict):
            raise TypeError("each forecast minute must be an object")
        timestamp = record.get("dt")
        if type(timestamp) is not int or timestamp < 0 or timestamp % (60 * interval_minutes):
            raise ValueError("dt must be a minute-aligned Unix timestamp")
        if timestamp in values:
            raise ValueError(f"duplicate forecast minute: {timestamp}")
        if interval_minutes == 15:
            rain = record.get("rain", {})
            if not isinstance(rain, dict):
                raise TypeError("rain must be an object")
            rate = _number(rain["1h"], "rain.1h") if "1h" in rain else None
            pop = _number(record["pop"], "pop") if "pop" in record else None
            if pop is not None and pop > 1:
                raise ValueError("pop must be at most 1")
        else:
            rate = _number(record.get("precipitation"), "precipitation")
            pop = None
        values[timestamp] = rate, pop

    ordered = sorted(values.items())
    revision_values = (
        [(timestamp, rate) for timestamp, (rate, _) in ordered]
        if interval_minutes == 1 else ordered
    )
    canonical = json.dumps(
        [f"one_call_4_{interval_minutes}min", location_id, revision_values],
        separators=(",", ":"),
    )
    revision = hashlib.sha256(canonical.encode()).hexdigest()
    rows = []
    for timestamp, (rate, pop) in ordered:
        try:
            start = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=timestamp)
            end = start + timedelta(minutes=interval_minutes)
        except OverflowError as exc:
            raise ValueError("dt is outside the supported timestamp range") from exc
        rows.append({
            "location_id": location_id,
            "forecast_revision_id": revision,
            "valid_start": start.isoformat(),
            "valid_end": end.isoformat(),
            "rain_raw": rate,
            "raw_unit": "mm/h",
            "rain_rate_mm_h": rate if interval_minutes == 1 else None,
            **({"pop": pop} if interval_minutes == 15 else {}),
            "issued_at": None,
            "retrieved_at": retrieved_at.astimezone(UTC).isoformat(),
            "object_id": object_id,
            "quality_status": "PASS",
        })
    return rows


def _number(value, field):
    try:
        number = float(value) if type(value) in (float, int) else math.nan
    except OverflowError as exc:
        raise ValueError(f"{field} is outside the numeric range") from exc
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{field} must be a finite non-negative number")
    return number or 0.0


@dataclass(frozen=True)
class Capture:
    raw: bytes
    location_id: str
    request_id: str
    retrieved_at: datetime
    interval_minutes: int = 1

    source_id = "openweather"
    source_version = "4.0"

    @property
    def product(self):
        return f"one_call_{self.interval_minutes}min"

    @property
    def source_uri(self):
        return f"https://api.openweathermap.org/data/4.0/onecall/timeline/{self.interval_minutes}min"

    def __post_init__(self):
        if self.interval_minutes not in (1, 15):
            raise ValueError("supported forecast intervals are 1 and 15 minutes")
        if not self.request_id.strip():
            raise ValueError("request_id is required")
        if self.retrieved_at.utcoffset() is None:
            raise ValueError("retrieved_at must include a timezone")

    @property
    def checksum(self):
        return hashlib.sha256(self.raw).hexdigest()

    @property
    def object_id(self):
        identity = json.dumps([self.location_id, self.request_id, self.checksum])
        return hashlib.sha256(identity.encode()).hexdigest()

    def parse(self, raw: bytes | None = None):
        return parse_minute_timeline(
            self.raw if raw is None else raw,
            location_id=self.location_id,
            retrieved_at=self.retrieved_at,
            object_id=self.object_id,
            interval_minutes=self.interval_minutes,
        )
