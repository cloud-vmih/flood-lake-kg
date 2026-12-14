"""Evaluate archived predictions against independent, spatially matched minute rainfall."""

from collections import defaultdict
from datetime import UTC, datetime, timedelta
from math import fsum, isfinite, sqrt

from flashflood_data.pipelines.silver_weather.openweather import aggregate_minute_forecasts

MINUTE = timedelta(minutes=1)


def _stamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("evaluation times must include a UTC offset")
    return stamp.astimezone(UTC)


def _unique_captures(captures):
    unique = {}
    for rows in captures:
        first = rows[0]
        key = first["location_id"], first["forecast_revision_id"]
        retrieved = _stamp(first["retrieved_at"])
        if key not in unique or retrieved < unique[key][0]:
            unique[key] = retrieved, rows
    return sorted(unique.values(), key=lambda capture: capture[0])


def evaluate(captures, observations, *, points=(), min_coverage=1):
    """Report coverage and error by spatial entity and forecast lead."""
    if not 0 < min_coverage <= 1:
        raise ValueError("minimum coverage must be greater than 0 and at most 1")
    mapping_versions = {}
    for point in points:
        key = point.basin_id, point.basin_version
        if mapping_versions.setdefault(key, point.sampling_version) != point.sampling_version:
            raise ValueError("evaluate each basin sampling version separately")
    observed = {}
    for row in observations:
        start, end = _stamp(row["valid_start"]), _stamp(row["valid_end"])
        if start.second or start.microsecond or end - start != MINUTE:
            raise ValueError("observations must describe aligned one-minute intervals")
        kind = row["entity_type"]
        if kind not in {"point", "basin"}:
            raise ValueError("entity_type must be point or basin")
        version = row["basin_version"].strip()
        entity = row["entity_id"].strip()
        key = kind, entity, version, start
        if not entity or (kind == "basin") != bool(version) or key in observed:
            raise ValueError("expected one observation per entity, version and minute")
        value = row["rainfall_mm"].strip()
        observed[key] = float(value) if value else None
        if value and (not isfinite(observed[key]) or observed[key] < 0):
            raise ValueError("observed rainfall must be non-negative and finite")
    captures = _unique_captures(captures)
    groups = defaultdict(list)

    def collect(kind, entity, version, row, cutoff):
        start = _stamp(row["valid_start"])
        lead = (start - cutoff).total_seconds() / 60
        if not 0 <= lead < 60:
            return
        floor = int(lead) // 15 * 15
        key = kind, entity, version, floor
        forecast = row["rainfall_mm"] if row["quality_status"] == "PASS" else None
        groups[key].append((forecast, observed.get((kind, entity, version, start))))

    for cutoff, rows in captures:
        for row in rows:
            collect("point", row["location_id"], "", row, cutoff)

    if points:
        for cutoff in sorted({stamp for stamp, _ in captures}):
            available = [rows for stamp, rows in captures if cutoff - timedelta(hours=1) <= stamp <= cutoff]
            start = cutoff.replace(second=0, microsecond=0)
            if start < cutoff:
                start += MINUTE
            rows = aggregate_minute_forecasts(
                available, points, as_of=cutoff, valid_start=start,
                valid_end=start + timedelta(hours=1), min_coverage=min_coverage,
            )
            for row in rows:
                collect("basin", row["basin_id"], row["basin_version"], row, cutoff)

    summaries = []
    for (kind, entity, version, lead), values in sorted(groups.items()):
        errors = [predicted - actual for predicted, actual in values
                  if predicted is not None and actual is not None]
        matched = len(errors)
        wet = sum(actual > 0 for predicted, actual in values
                  if predicted is not None and actual is not None)
        summaries.append({
            "entity_type": kind, "entity_id": entity, "basin_version": version or None,
            "sampling_version": mapping_versions.get((entity, version)) if kind == "basin" else None,
            "lead_from_minutes": lead, "lead_to_minutes_exclusive": lead + 15,
            "expected_intervals": len(values),
            "forecast_intervals": sum(predicted is not None for predicted, _ in values),
            "positive_forecast_intervals": sum(predicted is not None and predicted > 0
                                               for predicted, _ in values),
            "matched_intervals": matched, "wet_observed_intervals": wet,
            "status": "NO_MATCH" if not matched else "DRY_ONLY" if not wet else "WET_SAMPLES",
            "bias_mm": fsum(errors) / matched if matched else None,
            "mae_mm": fsum(abs(error) for error in errors) / matched if matched else None,
            "rmse_mm": sqrt(fsum(error * error for error in errors) / matched) if matched else None,
        })
    return {"forecast_revisions": len(captures), "observation_intervals": len(observed),
            "metrics": summaries}
