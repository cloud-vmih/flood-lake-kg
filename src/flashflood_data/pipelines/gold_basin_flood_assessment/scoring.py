"""Aggregate comparable rain, excess and runoff signals for a retrospective basin."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from math import fsum, isfinite

from flashflood_data.pipelines.gold_basin_flood_assessment.storm import HOUR, trace_storm

WINDOW_HOURS = 3
RAIN = "precipitation"
RUNOFF = "surface_runoff"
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


def _weather_by_hour(rows: Iterable[dict]) -> dict[str, dict[datetime, dict]]:
    result: dict[str, dict[datetime, dict]] = {RAIN: {}, RUNOFF: {}}
    for row in rows:
        start, end = row["window_start"], row["window_end"]
        if not _utc_hour(start) or not _utc_hour(end) or end - start != HOUR:
            raise ValueError("canonical weather must use aligned one-hour UTC intervals")
        variable = row["variable"]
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
    return result


def _summarize(
    values: list[float | None], evidence: list[dict | None]
) -> tuple[float | None, dict]:
    present = [value for value in values if value is not None]
    coverage = (
        fsum(
            ref["valid_coverage_fraction"]
            for value, ref in zip(values, evidence, strict=True)
            if value is not None and ref is not None
        )
        / WINDOW_HOURS
    )
    return (fsum(present) if len(present) == WINDOW_HOURS else None), {
        "valid_hours": len(present),
        "expected_hours": WINDOW_HOURS,
        "basin_area_time_fraction": coverage,
    }


def score_basin(
    basin: dict,
    rows: Iterable[dict],
    targets: tuple[datetime, ...],
    *,
    dry_gap_hours: int,
    initial_abstraction_ratio: float,
) -> list[dict]:
    """Produce one result per requested UTC hour, retaining missing signals and evidence."""
    if not targets or any(not _utc_hour(target) for target in targets):
        raise ValueError("assessment targets must be aligned UTC hours")
    if len(set(targets)) != len(targets):
        raise ValueError("assessment targets must be unique")
    weather = _weather_by_hour(rows)
    rain_by_end, runoff_by_end = weather[RAIN], weather[RUNOFF]
    cn = basin["cn_ii"]
    cn_evidence = {
        "cn_ii": cn,
        "cn_build_version": basin["cn_build_version"],
        "coverage_fraction": basin.get("cn_coverage_fraction", basin.get("coverage_fraction")),
        "quality_status": basin.get("cn_quality_status", basin.get("quality_status")),
    }
    basin_id, basin_version = basin["basin_id"], basin["basin_version"]
    first_window_hour = min(targets) - (WINDOW_HOURS - 1) * HOUR
    start = min(min(rain_by_end, default=first_window_hour), first_window_hour)
    hours = int((max(targets) - start) // HOUR) + 1
    storm = trace_storm(
        (start + index * HOUR for index in range(hours)),
        rain_by_end,
        basin_id=basin_id,
        basin_version=basin_version,
        cn_evidence=cn_evidence,
        dry_gap_hours=dry_gap_hours,
        initial_abstraction_ratio=initial_abstraction_ratio,
    )

    results = []
    for target in targets:
        ends = [target - offset * HOUR for offset in range(WINDOW_HOURS - 1, -1, -1)]
        rain_refs = [rain_by_end.get(end) for end in ends]
        runoff_refs = [runoff_by_end.get(end) for end in ends]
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

        event_ids = list(
            dict.fromkeys(state.rain_event_id for state in states if state.rain_event_id)
        )
        complete_signals = sum(value is not None for value in (rain, excess, runoff))
        results.append(
            {
                "basin_id": basin_id,
                "basin_version": basin_version,
                "target_time": target,
                "rainfall_mm": rain,
                "excess_rainfall_mm": excess,
                "runoff_mm": runoff,
                "rain_event_id": event_ids[-1] if event_ids else None,
                "storm_state_ref": states[-1].state_ref,
                "arc_class": "II" if cn is not None else None,
                "cn_base": cn,
                "cn_selected": cn,
                "soil_moisture_at_event_start": None,
                "cn_fallback": False,
                "observation_cutoff": states[-1].observation_cutoff,
                "source_refs": {
                    "schema_version": "gold-retrospective-sources-v1",
                    "curve_number": cn_evidence,
                    "rain_event_ids": event_ids,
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
        )
    return results
