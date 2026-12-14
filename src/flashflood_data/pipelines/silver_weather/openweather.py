"""Offline assembly of basin forecasts from archived OpenWeather revisions."""

import hashlib
import json
import math
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

Identifier = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class MonitoringPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    basin_id: Identifier
    basin_version: Identifier
    sampling_version: Identifier
    location_id: Identifier
    latitude: Annotated[float, Field(ge=-90, le=90)]
    longitude: Annotated[float, Field(ge=-180, le=180)]
    weight: Annotated[float, Field(gt=0, le=1)]


def _group_points(points):
    groups = defaultdict(dict)
    coordinates = {}
    for point in points:
        key = point.basin_id, point.basin_version, point.sampling_version
        location = point.location_id
        if location in groups[key]:
            raise ValueError(f"duplicate monitoring point {location} in mapping {key}")
        coordinate = point.latitude, point.longitude
        if coordinates.setdefault(location, coordinate) != coordinate:
            raise ValueError(f"inconsistent coordinates for {location}")
        groups[key][location] = point.weight
    if not groups:
        raise ValueError("monitoring point mapping is empty")
    for key, weights in groups.items():
        if not math.isclose(math.fsum(weights.values()), 1, rel_tol=0, abs_tol=1e-9):
            raise ValueError(f"monitoring point weights must sum to 1 for mapping {key}")
    return groups


def _select_revisions(captures, as_of):
    first_seen = {}
    for rows in captures:
        first = rows[0]
        retrieved = datetime.fromisoformat(first["retrieved_at"])
        if retrieved > as_of:
            continue
        key = first["location_id"], first["forecast_revision_id"]
        order = retrieved, first["object_id"]
        if key not in first_seen or order < first_seen[key][0]:
            first_seen[key] = order, rows

    latest = {}
    for (location, revision), (order, rows) in first_seen.items():
        rank = order[0], revision
        if location not in latest or rank > latest[location][0]:
            latest[location] = rank, rows
    return {
        location: {datetime.fromisoformat(row["valid_start"]): row for row in rows}
        for location, (_, rows) in latest.items()
    }


def aggregate_minute_forecasts(
    captures: list[list[dict]],
    points: list[MonitoringPoint],
    *,
    as_of: datetime,
    valid_start: datetime,
    valid_end: datetime,
    min_coverage: float,
    interval_minutes: int = 1,
) -> list[dict]:
    """Select one revision per location and evaluate each minute in an explicit UTC window."""
    if any(value.utcoffset() is None for value in (as_of, valid_start, valid_end)):
        raise ValueError("as-of and window timestamps must include a timezone")
    as_of, valid_start, valid_end = (
        value.astimezone(UTC) for value in (as_of, valid_start, valid_end)
    )
    if valid_end <= valid_start or any(
        value.minute % interval_minutes or value.second or value.microsecond for value in (valid_start, valid_end)
    ):
        raise ValueError("forecast window must be increasing and minute-aligned")
    horizon = timedelta(hours=1 if interval_minutes == 1 else 48)
    if valid_end - valid_start > horizon:
        raise ValueError(f"preview window cannot exceed {horizon}")
    interval = timedelta(minutes=interval_minutes)
    if not 0 < min_coverage <= 1:
        raise ValueError("minimum coverage must be greater than 0 and at most 1")

    groups = _group_points(points)
    forecasts = _select_revisions(captures, as_of)
    result = []
    for (basin_id, basin_version, sampling_version), weights in sorted(groups.items()):
        locations = {location: forecasts.get(location, {}) for location in sorted(weights)}
        components = [
            (location, weights[location], next(iter(minutes.values()))["forecast_revision_id"]
             if minutes else None)
            for location, minutes in locations.items()
        ]
        signature = json.dumps([basin_id, basin_version, sampling_version,
                                min_coverage, components], separators=(",", ":"))
        set_id = hashlib.sha256(signature.encode()).hexdigest()
        minute = valid_start
        while minute < valid_end:
            available = {
                location: minutes[minute] for location, minutes in locations.items()
                if minute in minutes
            }
            rain_points = {
                location: row for location, row in available.items()
                if row["rain_rate_mm_h"] is not None
            }
            covered_weight = math.fsum(weights[location] for location in rain_points)
            coverage = covered_weight / math.fsum(weights.values())
            rate = None
            status = "NO_DATA" if not rain_points else "PARTIAL"
            if coverage >= min_coverage:
                rate = math.fsum(
                    row["rain_rate_mm_h"] * (weights[location] / covered_weight)
                    for location, row in rain_points.items()
                )
                status = "PASS"
            result.append({
                "basin_id": basin_id,
                "basin_version": basin_version,
                "sampling_version": sampling_version,
                "forecast_set_id": set_id,
                "as_of_time": as_of.isoformat(),
                "valid_start": minute.isoformat(),
                "valid_end": (minute + interval).isoformat(),
                "rain_rate_mm_h": rate,
                "rainfall_mm": None if rate is None else rate * interval_minutes / 60,
                "point_coverage_fraction": coverage,
                "forecast_revision_refs": [
                    {field: row[field] for field in (
                        "location_id", "forecast_revision_id", "object_id", "retrieved_at"
                    )}
                    for row in available.values()
                ],
                "quality_status": status,
            })
            minute += interval
    return result
