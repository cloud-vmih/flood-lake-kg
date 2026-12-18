"""Versioned rainfall and rainfall-excess policy for the Live trial."""

import json
from pathlib import Path

from flashflood_data.pipelines.gold_scs_cn_reference.models import RAIN_WINDOWS

REFERENCE_PATH = Path("config/pipelines/gold/live_pdir_gfs_trial.json")
PDIR_DECISION_POLICY = "pdir-rainfall-excess-trial-v1"
_LEVELS = ("NOT_FLAGGED", "MONITOR", "PRIORITY_REVIEW")


def read_reference(root: Path = Path(".")):
    return validate_reference(json.loads((root / REFERENCE_PATH).read_text(encoding="utf-8")))


def validate_reference(reference):
    if reference["status"] != "experimental":
        raise ValueError("Live trial requires an experimental reference")
    profiles = reference["profiles"]
    pdir = profiles["rain_1h_mm"]
    if (pdir[:2] != ["pdir_now", "pdir_now_hourly"]
            or any(profiles[signal] != pdir for signal in ("rain_3h_mm", "rain_6h_mm", "excess_3h_mm"))):
        raise ValueError("Live rainfall and excess references must use the same hourly PDIR grid")
    return reference


def decision(*exceedances: bool | None) -> dict:
    compared = [value for value in exceedances if value is not None]
    return {
        "priority_level": _LEVELS[sum(compared)] if compared else None,
        "policy_data_status": ("NO_DATA", "PARTIAL", "OK")[len(compared)],
    }


def rainfall_excess_decision(rainfall: dict[str, bool | None], excess: bool | None) -> dict:
    """Count all rainfall windows as one signal and preserve missing comparisons."""
    windows = tuple(rainfall[str(hours)] for hours in RAIN_WINDOWS)
    if any(value is True for value in windows):
        rain_exceeds = True
    elif all(value is False for value in windows):
        rain_exceeds = False
    else:
        rain_exceeds = None
    result = decision(rain_exceeds, excess)
    if result["policy_data_status"] == "PARTIAL" and result["priority_level"] == "NOT_FLAGGED":
        result["priority_level"] = None
    return result
