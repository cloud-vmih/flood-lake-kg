"""Validate road status and apply availability and validity windows during replay."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

from shapely.geometry import LineString, Point, shape

from flashflood_data.pipelines.road_status_ingest.parser import SourceReport
from flashflood_data.pipelines.road_status_ingest.source import utc_time


@dataclass(frozen=True)
class StatusReport:
    evidence_id: str
    source: SourceReport
    status: str
    valid_from: datetime
    valid_to: datetime | None
    available_at: datetime
    road_ref: str | None
    road_edge_id: str | None
    road_version: str | None
    crossing_id: str | None
    direction: str | None
    vehicle_profile_id: str | None
    confidence: float | None
    geometry: Point | LineString | None


def _field(raw: SourceReport, name: str) -> str | None:
    value = raw.properties.get(name)
    return str(value).strip() if value is not None and str(value).strip() else None


def _time(text: str | None) -> datetime:
    if text is None:
        raise ValueError("valid_from is required")
    return utc_time(datetime.fromisoformat(text))


def _geometry(raw: SourceReport) -> Point | LineString | None:
    source_geometry = raw.geometry
    if source_geometry is None and _field(raw, "geometry_geojson"):
        source_geometry = json.loads(raw.properties["geometry_geojson"])
    if source_geometry is None:
        longitude, latitude = _field(raw, "longitude"), _field(raw, "latitude")
        if longitude is None and latitude is None:
            return None
        if longitude is None or latitude is None:
            raise ValueError("status geometry requires both longitude and latitude")
        geometry = Point(float(longitude), float(latitude))
    else:
        geometry = shape(source_geometry)
    if not isinstance(geometry, (Point, LineString)) or geometry.is_empty or not geometry.is_valid:
        raise ValueError("status geometry must be a valid WGS84 Point or LineString")
    left, bottom, right, top = geometry.bounds
    if not (-180 <= left <= right <= 180 and -90 <= bottom <= top <= 90):
        raise ValueError("status geometry must lie within WGS84 bounds")
    return geometry


def validate(raw: SourceReport, *, vehicle_profile_ids: set[str]) -> StatusReport:
    status = (_field(raw, "status") or "").upper()
    if status not in {"OPEN", "RESTRICTED", "CLOSED"}:
        raise ValueError("status must be OPEN, RESTRICTED or CLOSED")
    direction = (_field(raw, "direction") or "").lower() or None
    if direction not in {None, "both", "forward", "reverse"}:
        raise ValueError("direction must be both, forward or reverse")
    vehicle = _field(raw, "vehicle_profile_id")
    if vehicle is not None and vehicle not in vehicle_profile_ids:
        raise ValueError("vehicle_profile_id is unknown")
    valid_from = _time(_field(raw, "valid_from"))
    raw_valid_to = _field(raw, "valid_to")
    valid_to = _time(raw_valid_to) if raw_valid_to is not None else None
    if valid_to is not None and valid_to <= valid_from:
        raise ValueError("valid_to must be later than valid_from")
    road_ref = _field(raw, "road_ref")
    road_edge_id = _field(raw, "road_edge_id")
    road_version = _field(raw, "road_version")
    crossing_id = _field(raw, "crossing_id")
    geometry = _geometry(raw)
    if not any((road_ref, road_edge_id, crossing_id, geometry is not None)):
        raise ValueError("road ref, edge, crossing or geometry is required")
    confidence_value = _field(raw, "confidence")
    confidence = float(confidence_value) if confidence_value is not None else None
    if confidence is not None and (not math.isfinite(confidence) or not 0 <= confidence <= 1):
        raise ValueError("confidence must be a finite number in [0, 1]")
    locator = raw.record_id or f"{raw.object_id}:{raw.source_row_number}"
    evidence_id = sha256(f"{raw.source_id}\0{locator}\0{raw.payload_json}".encode()).hexdigest()
    return StatusReport(
        evidence_id, raw, status, valid_from, valid_to, raw.available_at, road_ref,
        road_edge_id, road_version, crossing_id, direction, vehicle, confidence, geometry,
    )


def is_effective(
    report: StatusReport, *, as_of_time: datetime, target_time: datetime,
    retrospective: bool = False,
) -> bool:
    as_of_time, target_time = utc_time(as_of_time), utc_time(target_time)
    return (
        (retrospective or report.available_at <= as_of_time)
        and report.valid_from <= target_time
        and (report.valid_to is None or target_time < report.valid_to)
    )


def latest_status(
    reports: list[StatusReport], *, as_of_time: datetime, target_time: datetime, direction: str,
    vehicle_profile_id: str, retrospective: bool = False,
) -> str | None:
    """Resolve already matched reports for one edge, direction and vehicle."""
    candidates = (
        report for report in reports
        if report.direction in {None, "both", direction}
        and report.vehicle_profile_id in {None, vehicle_profile_id}
        and is_effective(
            report, as_of_time=as_of_time, target_time=target_time, retrospective=retrospective,
        )
    )
    status_precedence = {"OPEN": 0, "RESTRICTED": 1, "CLOSED": 2}
    latest = max(
        candidates, default=None,
        key=lambda report: (report.valid_from, report.available_at, status_precedence[report.status]),
    )
    return latest.status if latest is not None else None
