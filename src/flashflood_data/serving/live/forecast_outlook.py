"""Experimental rainfall screening. Forecasts never change the primary assessment."""

import logging
from datetime import datetime, timedelta
from functools import cache
from math import fsum, isfinite

from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.pipelines.gold_scs_cn_reference.models import VIETNAM

_LOG = logging.getLogger(__name__)
_MINUTE = timedelta(minutes=1)


@cache
def reference_data():
    try:
        return read_reference()
    except (OSError, ValueError, KeyError, TypeError):
        _LOG.warning("Forecast rainfall reference unavailable")
        return {}


def screening(reference, basin_version, start, end):
    if not reference:
        return "NO_REFERENCE"
    if basin_version != reference["basin_version"]:
        return "BASIN_VERSION_MISMATCH"
    # An interval ending exactly at midnight belongs to the day it accumulated over.
    months = {start.astimezone(VIETNAM).month, (end - _MINUTE).astimezone(VIETNAM).month}
    return "EXPERIMENTAL" if months.issubset(reference["months"]) else "OUT_OF_SEASON"


def comparison(reference, basin, hours, rainfall_mm, status):
    if rainfall_mm is None:
        return {"status": "NO_DATA", "threshold_mm": None, "exceeds": None}
    threshold = (reference["thresholds"].get(basin, {}).get(f"rain_{hours}h_mm")
                 if status == "EXPERIMENTAL" else None)
    if threshold is None and status == "EXPERIMENTAL":
        status = "NO_REFERENCE"
    return {"status": status, "threshold_mm": threshold,
            "exceeds": rainfall_mm >= threshold if threshold is not None else None}


def ifs_outlook(surface, reference, scope, hours, now):
    start = datetime.fromisoformat(surface["window_start"])
    end = datetime.fromisoformat(surface["window_end"])
    cycle = surface["model_run_time"]
    status = screening(reference, surface["basin_version"], start, end)
    if reference and scope != reference["scope_id"]:
        status = "NO_REFERENCE"
    if not cycle or not datetime.fromisoformat(cycle) <= min(start, now) or end <= now:
        status = "NO_FORECAST_CYCLE"
    minimum = reference.get("minimum_weather_coverage", 0)
    basins = {
        basin: comparison(reference, basin, hours, value, status)
        if coverage is not None and minimum <= coverage <= 1 and isfinite(value) and value >= 0
        else {"status": "INSUFFICIENT_COVERAGE", "threshold_mm": None, "exceeds": None}
        for basin, value in surface["values"].items()
        for coverage in (surface["coverage"].get(basin),)
    }
    return {
        "status": status,
        "reference_version": reference.get("version"),
        "reference_source": "pdir_now",
        "basins": basins,
    }


def point_outlook(snapshot, point, reference, now):
    start = datetime.fromisoformat(snapshot["window_start"])
    end = start + 60 * _MINUTE
    minutes = {}
    duplicates = set()
    for row in snapshot["forecast"]:
        at = datetime.fromisoformat(row["valid_start"])
        if (row["quality_status"] == "PASS" and row["rainfall_mm"] is not None
                and row["rainfall_mm"] >= 0 and isfinite(row["rainfall_mm"])
                and datetime.fromisoformat(row["valid_end"]) == at + _MINUTE):
            if at in minutes:
                duplicates.add(at)
            minutes[at] = row["rainfall_mm"]
    values = [minutes.get(at) for index in range(60)
              if (at := start + index * _MINUTE) not in duplicates]
    valid = sum(value is not None for value in values)
    total = fsum(values) if valid == 60 and end > now else None
    status = screening(reference, point.basin_version, start, end)
    return {
        **comparison(reference, point.basin_id, 1, total, status),
        "basin_id": point.basin_id,
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "valid_minutes": valid,
        "rainfall_mm": total,
        "reference_source": "pdir_now",
        "reference_version": reference.get("version"),
    }
