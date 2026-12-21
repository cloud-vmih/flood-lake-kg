"""Publish one complete CURRENT 3h set from an approved rapid Live revision."""

import json
from datetime import UTC, datetime
from hashlib import sha256
from math import isfinite

from flashflood_data.live.threshold_policy import PDIR_DECISION_POLICY, rainfall_excess_decision
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    OUTPUT,
    WEATHER,
    AssessmentRequest,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.pipelines.gold_scs_cn_reference.models import HOUR, RAIN_WINDOWS, VIETNAM
from flashflood_data.shared.metadata.registry import load_dataset_registry


def _checked_signal(value, threshold):
    if value is not None and (not isfinite(value) or value < 0):
        raise ValueError("invalid PDIR signal")
    return {"value_mm": value, "threshold_mm": threshold,
            "exceeds": value >= threshold if value is not None and threshold is not None else None}


def plan_current(document, reference, *, now=None):
    """Validate one immutable provisional revision and project the full basin set."""
    now = now or datetime.now(UTC)
    target = datetime.fromisoformat(document["target_time"])
    as_of = datetime.fromisoformat(document["as_of_time"])
    published = datetime.fromisoformat(document["published_at"])
    profile = [document["source"], document["source_product"], document["source_grid_version"]]
    if (document["status"] != "EXPERIMENTAL" or document["publication"] != "PROVISIONAL"
            or not document["graph_version"]
            or profile != reference["profiles"]["rain_1h_mm"]
            or document["scope_id"] != reference["scope_id"]
            or document["basin_version"] != reference["basin_version"]
            or document["threshold_version"] != reference["version"]
            or document.get("reference_set_id") != reference["reference_set_id"]
            or document.get("reference_snapshot_id") != str(reference["reference_snapshot_id"])
            or document["cn_snapshot_id"] != str(reference["cn_snapshot"])
            or set(document["basins"]) != reference["thresholds"].keys()
            or target.astimezone(VIETNAM).month not in reference["months"]
            or now.astimezone(VIETNAM).month not in reference["months"]
            or not (target <= as_of <= published <= now < target + 3 * HOUR)
            or datetime.fromisoformat(document["evidence_available_at"]) > as_of):
        raise ValueError("PDIR Live revision does not match the approved scope, reference or publication time")
    material = {key: value for key, value in document.items() if key not in {"revision", "as_of_time", "published_at"}}
    if sha256(json.dumps(material, sort_keys=True, allow_nan=False).encode()).hexdigest() != document["revision"]:
        raise ValueError("PDIR Live revision checksum differs from its content")
    pins = dict(reference["reference_pins"])
    if document["weather_snapshot_id"]:
        pins[WEATHER] = int(document["weather_snapshot_id"])
    config_hash = digest([PDIR_DECISION_POLICY, reference["artifact_sha256"]])
    metadata = {
        "revision": document["revision"], "policy_id": PDIR_DECISION_POLICY, "graph_version": document["graph_version"],
        "reference_snapshot_id": reference["reference_snapshot_id"], "reference_set_id": reference["reference_set_id"],
    }
    plan = {
        "request": AssessmentRequest(start=target, end=target + HOUR, as_of_time=as_of, run_mode="operational")
        .model_dump(mode="json"),
        "basin_ids": sorted(document["basins"]), "basin_version": reference["basin_version"],
        "cn_build_version": reference["cn_build_version"], "config_hash": config_hash,
        "configuration_id": "config-" + config_hash, "config": {"window_hours": [3], "algorithm_version": PDIR_DECISION_POLICY},
        "is_full_scope": True, "pins": pins, "reference_set_id": reference["reference_set_id"],
        "live_pdir": {**metadata, "stream_inputs": document["stream_inputs"], "silver_inputs": document["silver_inputs"]},
    }
    rows = []
    for basin, result in sorted(document["basins"].items()):
        limits = reference["thresholds"][basin]
        windows = {
            str(hours): _checked_signal(result["rainfall"][str(hours)]["value_mm"], limits[f"rain_{hours}h_mm"])
            for hours in RAIN_WINDOWS
        }
        excess = _checked_signal(result["excess"]["value_mm"], limits["excess_3h_mm"])
        policy = rainfall_excess_decision({key: row["exceeds"] for key, row in windows.items()}, excess["exceeds"])
        if windows != result["rainfall"] or excess != result["excess"] or policy != result["rainfall_excess_policy"]:
            raise ValueError("PDIR basin classification differs from its audited thresholds")
        data_status = policy["policy_data_status"]
        rain = windows["3"]
        ids = reference["reference_ids"][basin]
        rows.append({
            "basin_id": basin, "basin_version": reference["basin_version"], "target_time": target, "window_hours": 3,
            "observation_cutoff": target if rain["value_mm"] is not None else None,
            "rainfall_mm": rain["value_mm"], "excess_rainfall_mm": excess["value_mm"], "runoff_mm": None,
            "rain_reference_mm": rain["threshold_mm"], "rain_reference_id": ids["rain_3h_mm"],
            "excess_threshold_ref_id": ids["excess_3h_mm"],
            "rain_ratio": rain["value_mm"] / rain["threshold_mm"] if rain["exceeds"] is not None else None,
            "excess_ratio": excess["value_mm"] / excess["threshold_mm"] if excess["exceeds"] is not None else None,
            "priority_level": policy["priority_level"], "data_status": data_status,
            "threshold_version": reference["version"], "calibration_status": "experimental",
            "quality_status": "passed" if data_status == "OK" else "warning",
            "reason_codes": [] if data_status == "OK" else ["LIVE_PDIR_" + data_status],
            "coverage_by_signal": {},
            "source_refs": {
                "classification": {**metadata, "input_data_status": data_status, "rainfall": windows, "excess": excess,
                                   "reference_ids": ids},
                "weather_profile": profile, "upstream": result["upstream"],
            },
        })
    return plan, rows


def publish_current(runtime, document, reference, run_id):
    plan, rows = plan_current(document, reference)
    registry = [row for row in load_dataset_registry(
        runtime.root / "config/shared/metadata.yaml", catalog_name=runtime.catalog.name,
    ) if row["dataset_id"] == f"{runtime.catalog.name}.{OUTPUT}"]
    return AssessmentPublisher(runtime.catalog, runtime.policy).publish(
        plan, rows, orchestrator_run_id=run_id, registry_rows=registry,
    )
