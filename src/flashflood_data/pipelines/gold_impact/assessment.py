"""Project the wide Assessment table into the decision contract consumed by Impact."""

import json

ASSESSMENT = "gold.basin_flood_assessment"
DECISION_FIELDS = (
    "assessment_id", "basin_id", "basin_version", "target_time", "assessment_type", "window_hours",
    "priority_level", "data_status", "quality_status", "calibration_status", "threshold_version",
    "source_refs",
)
_LEVELS = {"NOT_FLAGGED", "MONITOR", "PRIORITY_REVIEW"}


def current_assessment(row, *, allow_experimental_routing=False):
    if row["assessment_type"] != "CURRENT" or row["window_hours"] != 3:
        raise ValueError("Impact requires a CURRENT 3h assessment")
    refs = json.loads(row["source_refs"]) if isinstance(row["source_refs"], str) else row["source_refs"]
    classification = (refs or {}).get("classification", {})
    validation = row["calibration_status"]
    calibration_allows_routing = validation == "validated" or (
        allow_experimental_routing and validation == "experimental"
    )
    priority = row["priority_level"]
    data_status = row["data_status"]
    available = (
        classification.get("policy_id") == "scs-cn-policy-a-v1"
        and row["threshold_version"] is not None
        and validation in {"validated", "experimental"}
        and row["quality_status"] in {"passed", "warning"}
        and priority in _LEVELS
        and (data_status == "OK" or (data_status == "PARTIAL" and priority != "PRIORITY_REVIEW"))
    )
    return {
        "assessment_id": row["assessment_id"],
        "basin_id": row["basin_id"],
        "basin_version": row["basin_version"],
        "target_time": row["target_time"],
        "priority_level": priority if available else None,
        "data_status": data_status,
        "validation_status": validation,
        "routing_ready": (
            available and calibration_allows_routing and data_status == "OK"
            and classification.get("input_data_status") == "OK"
        ),
    }
