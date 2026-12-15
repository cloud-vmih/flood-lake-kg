"""Track hourly SCS–CN event state after an observed dry gap."""

from __future__ import annotations

import json
from collections import deque
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from math import fsum, isfinite

from flashflood_data.pipelines.gold_basin_flood_assessment.config import DryGapPolicy

HOUR = timedelta(hours=1)


@dataclass(frozen=True)
class CurveNumberSelection:
    value: float | None
    arc_class: str | None
    sample: dict | None = None
    reference: dict | None = None
    fallback_reason: str | None = None


@dataclass(frozen=True)
class StormHour:
    excess_mm: float | None
    initialized: bool
    rain_event_id: str | None
    state_ref: str | None
    observation_cutoff: datetime | None
    evidence_since: datetime | None = None
    curve_number: CurveNumberSelection | None = None


def _digest(value) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(payload.encode()).hexdigest()


def _excess(rain_mm: float, retention_mm: float, abstraction_mm: float) -> float:
    net_rain_mm = rain_mm - abstraction_mm
    if net_rain_mm <= 0:
        return 0.0
    return net_rain_mm * (net_rain_mm / (net_rain_mm + retention_mm))


def trace_storm(
    hours: Iterable[datetime],
    rain_by_end: dict[datetime, dict],
    *,
    basin_id: str,
    basin_version: str,
    cn_evidence: dict,
    dry_gap_hours: int,
    initial_abstraction_ratio: float,
    dry_gap_policy: DryGapPolicy | None = None,
    select_event_cn: Callable[[datetime], CurveNumberSelection] | None = None,
) -> dict[datetime, StormHour]:
    """Trace consecutive hours. A missing rain observation clears the event state."""
    if isinstance(dry_gap_hours, bool) or not isinstance(dry_gap_hours, int) or dry_gap_hours < 1:
        raise ValueError("dry_gap_hours must be a positive integer")
    if not isfinite(initial_abstraction_ratio) or not 0 <= initial_abstraction_ratio <= 1:
        raise ValueError("initial_abstraction_ratio must be between zero and one")
    cn = cn_evidence["cn_ii"]
    if cn is not None and (not isfinite(cn) or not 0 < cn <= 100):
        raise ValueError("cn_ii must be between zero and 100, or null")
    default_cn = CurveNumberSelection(cn, "II" if cn is not None else None)
    selected_cn = default_cn
    scope = (basin_id, basin_version, dry_gap_hours)
    hourly_max_mm = total_max_mm = 0.0
    if dry_gap_policy is not None:
        scope = (*scope, dry_gap_policy.model_dump())
        hourly_max_mm = dry_gap_policy.hourly_max_mm
        total_max_mm = dry_gap_policy.total_max_mm
    policy = _digest((scope, cn_evidence, initial_abstraction_ratio))

    results = {}
    dry_refs = deque(maxlen=dry_gap_hours)
    event_id = state_ref = observation_cutoff = evidence_since = None
    accumulated_rain = 0.0
    for end in hours:
        row = rain_by_end.get(end)
        if row is None:
            dry_refs.clear()
            event_id = state_ref = evidence_since = None
            selected_cn = default_cn
            accumulated_rain = 0.0
            results[end] = StormHour(None, False, None, None, observation_cutoff)
            continue
        if row["source_id"] in ("gsmap", "pdir_now"):
            observation_cutoff = end

        rain = row["value"]
        delta = None
        if rain <= hourly_max_mm:
            dry_refs.append(row)
        else:
            dry_refs.clear()
        if len(dry_refs) == dry_gap_hours and fsum(ref["value"] for ref in dry_refs) <= total_max_mm:
            event_id = None
            selected_cn = default_cn
            accumulated_rain = 0.0
            state_ref = _digest((policy, "dry_gap", list(dry_refs)))
            evidence_since = end - (dry_gap_hours - 1) * HOUR
            delta = 0.0 if selected_cn.value is not None else None
        elif state_ref is not None:
            if rain > 0 and event_id is None:
                event_id = f"rain-event-{_digest((scope, (end - HOUR).isoformat()))}"
                if select_event_cn is not None:
                    selected_cn = select_event_cn(end - HOUR)
                    state_ref = _digest((state_ref, asdict(selected_cn)))
            state_ref = _digest((state_ref, row))
            previous_rain = accumulated_rain
            accumulated_rain += rain
            if selected_cn.value is not None:
                retention = 25400.0 / selected_cn.value - 254.0
                abstraction = initial_abstraction_ratio * retention
                previous = _excess(previous_rain, retention, abstraction)
                delta = max(0.0, _excess(accumulated_rain, retention, abstraction) - previous)

        results[end] = StormHour(
            delta,
            state_ref is not None,
            event_id,
            state_ref,
            observation_cutoff,
            evidence_since,
            selected_cn if event_id is not None else None,
        )
    return results
