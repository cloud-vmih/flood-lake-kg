"""Aggregate comparable rain, excess and runoff signals for a basin."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from datetime import datetime, timedelta
from math import fsum, isfinite

from flashflood_data.pipelines.gold_basin_flood_assessment.config import DryGapPolicy
from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import (
    index_gfs_cycles,
    is_gfs_runoff,
    select_gfs_window,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.storm import (
    HOUR,
    CurveNumberSelection,
    trace_storm,
)
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    RAIN_WINDOWS,
    VIETNAM,
    season_for_month,
)

WINDOW_HOURS = 3
RAIN = "precipitation"
RUNOFF = "surface_runoff"
SOIL_MOISTURE = "soil_moisture"
_REFERENCE_FIELDS = (
    "business_key_hash",
    "source_id",
    "source_product",
    "source_grid_version",
    "source_slice_id",
    "source_cycle_id",
    "model_run_time",
    "valid_time",
    "window_start",
    "window_end",
    "variable",
    "vertical_level",
    "value",
    "unit",
    "value_kind",
    "source_revision",
    "available_at",
    "valid_coverage_fraction",
    "quality_flags_json",
)


def _utc_hour(value: datetime) -> bool:
    return (
        isinstance(value, datetime)
        and value.utcoffset() == timedelta(0)
        and not (value.minute or value.second or value.microsecond)
    )


def _json_value(value):
    return value.isoformat() if isinstance(value, datetime) else value


def _moisture_sample(row: dict) -> bool:
    return (
        (row.get("source_id"), row.get("source_product"), row.get("vertical_level"))
        == ("era5_land", "reanalysis-era5-land", "layer_1")
        and (row.get("unit"), row.get("value_kind")) == ("m3/m3", "instantaneous")
        and _utc_hour(row.get("valid_time"))
        and isinstance(row.get("available_at"), datetime)
        and row["available_at"].utcoffset() is not None
        and isinstance(row.get("value"), (int, float))
        and 0 <= row["value"] <= 1
        and isinstance(row.get("valid_coverage_fraction"), (int, float))
        and 0 < row["valid_coverage_fraction"] <= 1
    )


def _weather_by_hour(rows: Iterable[dict]) -> tuple[dict[str, dict[datetime, dict]], list[dict]]:
    result: dict[str, dict[datetime, dict]] = {RAIN: {}, RUNOFF: {}}
    moisture = []
    for row in rows:
        variable = row["variable"]
        if variable == SOIL_MOISTURE:
            if _moisture_sample(row):
                moisture.append(row)
            continue
        start, end = row["window_start"], row["window_end"]
        if not _utc_hour(start) or not _utc_hour(end) or end - start != HOUR:
            raise ValueError("canonical weather must use aligned one-hour UTC intervals")
        if variable not in result:
            raise ValueError(f"unsupported assessment variable: {variable}")
        if end in result[variable]:
            raise ValueError(f"duplicate canonical {variable} hour: {end.isoformat()}")
        value = row["value"]
        coverage = row["valid_coverage_fraction"]
        if not isfinite(value) or value < 0 or not isfinite(coverage) or not 0 < coverage <= 1:
            raise ValueError("canonical weather requires nonnegative depth and positive coverage")
        result[variable][end] = {
            key: _json_value(row[key]) for key in _REFERENCE_FIELDS if key in row
        }
    return result, moisture


def _stamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162 - Spark 3.10 supports +00:00
    return value if isinstance(value, datetime) and value.utcoffset() is not None else None


def _reference_eligible(reference: dict, period_cutoff: datetime, publish_cutoff: datetime) -> bool:
    if not reference.get("reference_id") or reference.get("quality_status", "passed") != "passed":
        return False
    for key, cutoff in (
        ("reference_end", period_cutoff),
        ("reference_published_at", publish_cutoff),
    ):
        if reference.get(key) is not None:
            stamp = _stamp(reference[key])
            if stamp is None or stamp > cutoff:
                return False
    return True


def _reference_evidence(reference: dict, *fields: str) -> dict:
    names = ("reference_id", "reference_set_id", "reference_end", "reference_published_at", *fields)
    return {key: _json_value(reference[key]) for key in names if key in reference}


def _antecedent_curve_number(
    event_start: datetime,
    basin: dict,
    samples: list[dict],
    references: Mapping[str, dict],
    *,
    max_age: timedelta,
    as_of_time: datetime | None,
    run_mode: str,
) -> CurveNumberSelection:
    base = basin["cn_ii"]
    if base is None:
        return CurveNumberSelection(None, None)
    cutoff = as_of_time or event_start
    if run_mode == "operational":
        cutoff = min(cutoff, event_start)
    eligible = [
        sample
        for sample in samples
        if sample["valid_time"] < event_start and sample["available_at"] <= cutoff
    ]
    if not eligible:
        return CurveNumberSelection(base, "II", fallback_reason="SOIL_MOISTURE_UNAVAILABLE")
    latest = max((sample["valid_time"], sample["available_at"]) for sample in eligible)
    if event_start - latest[0] > max_age:
        return CurveNumberSelection(base, "II", fallback_reason="SOIL_MOISTURE_STALE")
    tied = [
        sample for sample in eligible if (sample["valid_time"], sample["available_at"]) == latest
    ]
    if len({(sample["value"], sample["valid_coverage_fraction"]) for sample in tied}) != 1:
        return CurveNumberSelection(base, "II", fallback_reason="SOIL_MOISTURE_AMBIGUOUS")
    chosen = min(
        tied, key=lambda row: (row.get("business_key_hash") or "", row.get("source_slice_id") or "")
    )
    sample = {key: _json_value(chosen[key]) for key in _REFERENCE_FIELDS if key in chosen}
    season = season_for_month(event_start.astimezone(VIETNAM).month)
    reference = references.get(season, {})
    q33, q67 = reference.get("q33_m3m3"), reference.get("q67_m3m3")
    if not (
        _reference_eligible(reference, event_start, cutoff)
        and isinstance(q33, (int, float))
        and isinstance(q67, (int, float))
        and 0 <= q33 <= q67 <= 1
    ):
        return CurveNumberSelection(
            base, "II", sample, fallback_reason="MOISTURE_REFERENCE_UNAVAILABLE"
        )
    evidence = _reference_evidence(reference, "season", "q33_m3m3", "q67_m3m3")
    if chosen["value"] < q33:
        cn, arc = basin.get("cn_i"), "I"
    elif chosen["value"] > q67:
        cn, arc = basin.get("cn_iii"), "III"
    else:
        cn, arc = base, "II"
    if not isinstance(cn, (int, float)) or not 0 < cn <= 100:
        return CurveNumberSelection(base, "II", sample, evidence, "ARC_CN_UNAVAILABLE")
    return CurveNumberSelection(cn, arc, sample, evidence)


def _summarize(
    values: list[float | None], evidence: list[dict | None]
) -> tuple[float | None, dict]:
    present = [value for value in values if value is not None]
    coverage = fsum(
        ref["valid_coverage_fraction"]
        for value, ref in zip(values, evidence, strict=True)
        if value is not None and ref is not None
    ) / len(values)
    return (fsum(present) if len(present) == len(values) else None), {
        "valid_hours": len(present),
        "expected_hours": len(values),
        "basin_area_time_fraction": coverage,
    }


def _score_window(
    basin: dict,
    rain_by_end: dict,
    runoff_by_end: dict,
    rain_hours: list[datetime],
    storm: dict,
    target: datetime,
    window: int,
    *,
    gfs_cycles: tuple,
    cn_evidence: dict,
    run_mode: str,
    rain_references: Mapping[int, dict] | None,
    as_of_time: datetime | None,
    moisture_enabled: bool,
    include_threshold_profile: bool,
) -> dict:
    cn = cn_evidence["cn_ii"]
    ends = [target - offset * HOUR for offset in range(window - 1, -1, -1)]
    rain_refs = [rain_by_end.get(end) for end in ends]
    forecast = select_gfs_window(gfs_cycles, target, window)
    runoff_refs = [
        {key: _json_value(row[key]) for key in _REFERENCE_FIELDS if key in row}
        for row in forecast
    ] if forecast else [runoff_by_end.get(end) for end in ends]
    states = [storm[end] for end in ends]
    rain, rain_coverage = _summarize(
        [row["value"] if row else None for row in rain_refs], rain_refs
    )
    runoff, runoff_coverage = _summarize(
        [row["value"] if row else None for row in runoff_refs], runoff_refs
    )
    excess, excess_coverage = _summarize([state.excess_mm for state in states], rain_refs)

    reasons = []
    if rain is None:
        reasons.append("RAINFALL_WINDOW_INCOMPLETE")
    if runoff is None:
        reasons.append("RUNOFF_WINDOW_INCOMPLETE")
    if excess is None:
        reasons.append("EXCESS_WINDOW_INCOMPLETE")
    if cn is None:
        reasons.append("CN_II_UNAVAILABLE")
    if cn_evidence["quality_status"] == "warning":
        reasons.append("CN_QUALITY_WARNING")
    if any(
        ref is not None and not state.initialized
        for ref, state in zip(rain_refs, states, strict=True)
    ):
        reasons.append("STORM_WARMUP_UNCONFIRMED")

    first_evidence = min(
        (state.evidence_since for state in states if state.evidence_since is not None),
        default=ends[0],
    )
    first_index = bisect_left(rain_hours, first_evidence)
    last_index = bisect_left(rain_hours, ends[0], lo=first_index)
    warmup = [rain_by_end[end] for end in rain_hours[first_index:last_index]]
    uses_pdir = any(ref and ref["source_id"] == "pdir_now" for ref in [*warmup, *rain_refs])
    if uses_pdir:
        reasons.append("PDIR_NOW_FALLBACK")
    if run_mode == "operational" and rain is None:
        reasons.append("SATELLITE_RAIN_UNAVAILABLE")

    events = {state.rain_event_id: state.curve_number for state in states if state.rain_event_id}
    event_ids = list(events)
    selected = (
        events[event_ids[-1]]
        if events
        else CurveNumberSelection(cn, "II" if cn is not None else None)
    )
    reasons.extend(
        dict.fromkeys(
            choice.fallback_reason for choice in events.values() if choice.fallback_reason
        )
    )
    rain_reference = (rain_references or {}).get(window, {})
    rain_p99 = rain_reference.get("p99_mm")
    if not (
        isinstance(rain_p99, (int, float))
        and isfinite(rain_p99)
        and rain_p99 > 0
        and _reference_eligible(rain_reference, target - window * HOUR, as_of_time or target)
    ):
        rain_p99 = None
        if rain_references is not None:
            reasons.append("RAINFALL_REFERENCE_UNAVAILABLE")
    complete_signals = sum(value is not None for value in (rain, excess, runoff))
    return {
        "basin_id": basin["basin_id"],
        "basin_version": basin["basin_version"],
        "target_time": target,
        "window_hours": window,
        "rainfall_mm": rain,
        "rain_reference_mm": rain_p99,
        "rain_reference_id": rain_reference["reference_id"] if rain_p99 is not None else None,
        "rain_ratio": rain / rain_p99 if rain is not None and rain_p99 is not None else None,
        "excess_rainfall_mm": excess,
        "runoff_mm": runoff,
        "rain_event_id": event_ids[-1] if event_ids else None,
        "storm_state_ref": states[-1].state_ref,
        "arc_class": selected.arc_class,
        "cn_base": cn,
        "cn_selected": selected.value,
        "soil_moisture_at_event_start": selected.sample["value"] if selected.sample else None,
        "moisture_reference_id": selected.reference["reference_id"] if selected.reference else None,
        "cn_fallback": selected.fallback_reason is not None,
        "observation_cutoff": states[-1].observation_cutoff,
        "source_refs": {
            "schema_version": f"gold-{run_mode}-sources-v1",
            "curve_number": cn_evidence,
            "rain_event_ids": event_ids,
            **(
                {"event_curve_numbers": {key: asdict(value) for key, value in events.items()}}
                if events and moisture_enabled
                else {}
            ),
            **(
                {"rain_reference": _reference_evidence(rain_reference, "p99_mm", "window_hours")}
                if rain_p99 is not None
                else {}
            ),
            **({"storm_warmup": warmup}
               if run_mode == "operational" or uses_pdir
               or (include_threshold_profile and window == WINDOW_HOURS) else {}),
            "hours": [
                {
                    "window_end": end.isoformat(),
                    "rainfall": rain_ref,
                    "runoff": runoff_ref,
                    "storm_state_ref": state.state_ref,
                }
                for end, rain_ref, runoff_ref, state in zip(
                    ends, rain_refs, runoff_refs, states, strict=True
                )
            ],
        },
        "coverage_by_signal": {
            "rainfall": rain_coverage,
            "excess_rainfall": excess_coverage,
            "runoff": runoff_coverage,
        },
        "data_status": "OK"
        if complete_signals == 3
        else "PARTIAL"
        if complete_signals
        else "NO_DATA",
        "quality_status": "warning" if reasons else "passed",
        "reason_codes": reasons,
    }


def score_basin(
    basin: dict,
    rows: Iterable[dict],
    targets: tuple[datetime, ...],
    *,
    dry_gap_hours: int,
    initial_abstraction_ratio: float,
    dry_gap_policy: DryGapPolicy | None = None,
    run_mode: str = "retrospective",
    window_hours: tuple[int, ...] = (WINDOW_HOURS,),
    rain_references: Mapping[int, dict] | None = None,
    moisture_references: Mapping[str, dict] | None = None,
    moisture_enabled: bool = False,
    moisture_max_age_hours: int = 6,
    as_of_time: datetime | None = None,
    include_threshold_profile: bool = False,
    minimum_weather_coverage: float = 0.8,
) -> list[dict]:
    """Produce one result per requested UTC hour and accumulation window."""
    if not targets or any(not _utc_hour(target) for target in targets):
        raise ValueError("assessment targets must be aligned UTC hours")
    if len(set(targets)) != len(targets):
        raise ValueError("assessment targets must be unique")
    if (
        not window_hours
        or len(set(window_hours)) != len(window_hours)
        or any(type(item) is not int or item not in RAIN_WINDOWS for item in window_hours)
    ):
        raise ValueError("assessment windows must be unique and selected from 1, 3 and 6 hours")
    if moisture_enabled and (type(moisture_max_age_hours) is not int or moisture_max_age_hours < 1):
        raise ValueError("maximum moisture age must be a positive number of hours")
    observations, forecasts = [], []
    for row in rows:
        if not is_gfs_runoff(row):
            observations.append(row)
        elif run_mode == "operational" and as_of_time is not None and row["available_at"] <= as_of_time:
            forecasts.append(row)
    gfs_cycles = index_gfs_cycles(forecasts, minimum_weather_coverage)
    weather, moisture = _weather_by_hour(observations)
    rain_by_end, runoff_by_end = weather[RAIN], weather[RUNOFF]
    cn_evidence = {
        "cn_ii": basin["cn_ii"],
        "cn_build_version": basin["cn_build_version"],
        "coverage_fraction": basin.get("cn_coverage_fraction", basin.get("coverage_fraction")),
        "quality_status": basin.get("cn_quality_status", basin.get("quality_status")),
    }
    first_window_hour = min(targets) - (max(window_hours) - 1) * HOUR
    start = min(min(rain_by_end, default=first_window_hour), first_window_hour)
    hours = int((max(targets) - start) // HOUR) + 1

    def select_event_cn(event_start):
        return _antecedent_curve_number(
            event_start,
            basin,
            moisture,
            moisture_references or {},
            max_age=moisture_max_age_hours * HOUR,
            as_of_time=as_of_time,
            run_mode=run_mode,
        )

    storm = trace_storm(
        (start + index * HOUR for index in range(hours)),
        rain_by_end,
        basin_id=basin["basin_id"],
        basin_version=basin["basin_version"],
        cn_evidence=cn_evidence,
        dry_gap_hours=dry_gap_hours,
        initial_abstraction_ratio=initial_abstraction_ratio,
        dry_gap_policy=dry_gap_policy if run_mode == "retrospective" else None,
        select_event_cn=select_event_cn if moisture_enabled else None,
    )
    rain_hours = sorted(rain_by_end)
    return [
        _score_window(
            basin,
            rain_by_end,
            runoff_by_end,
            rain_hours,
            storm,
            target,
            window,
            gfs_cycles=gfs_cycles,
            cn_evidence=cn_evidence,
            run_mode=run_mode,
            rain_references=rain_references,
            as_of_time=as_of_time,
            moisture_enabled=moisture_enabled,
            include_threshold_profile=include_threshold_profile,
        )
        for target in targets
        for window in window_hours
    ]
