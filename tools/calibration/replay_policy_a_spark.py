"""Verify a frozen experimental threshold set in Gold staging without publishing."""

import json
import sys
from collections import Counter
from hashlib import sha256
from pathlib import Path

from flashflood_data.pipelines.gold_basin_flood_assessment.config import DryGapPolicy
from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import (
    POLICY_ID,
    PolicyThresholdSet,
    apply_policy_a,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    STAGE_COMPUTE,
    STAGE_WEATHER,
    build_runtime,
)


def replay(envelope):
    raw_thresholds = envelope["threshold_payload"]
    artifact = PolicyThresholdSet.model_validate_json(raw_thresholds)
    checksum = sha256(raw_thresholds.encode()).hexdigest()
    if artifact.validation_status != "experimental" or checksum != envelope["artifact_sha256"]:
        raise ValueError("Replay requires the frozen experimental artifact")
    request = AssessmentRequest.model_validate(envelope["request"])
    if request.run_mode != "retrospective":
        raise ValueError("Experimental replay requires retrospective mode")

    runtime = build_runtime(Path("/opt/flashflood"))
    runtime.config = runtime.config.model_copy(update={
        "retrospective_dry_gap": DryGapPolicy.model_validate(envelope["dry_gap_policy"]),
        # This session loads the artifact from stdin. The configured name
        # carries the same profile-evidence switch as a DAG replay.
        "classification_thresholds_file": f"{artifact.version}.json",
    })
    runtime.thresholds = artifact
    runtime.threshold_ref = {"policy_id": POLICY_ID, "version": artifact.version, "sha256": checksum}
    plan = runtime.plan(request)
    if plan["pins"] != envelope["pins"] or plan["configuration_id"] != envelope["configuration_id"]:
        raise ValueError("Spark plan does not reproduce the threshold's snapshot and model context")

    weather = runtime.stage(plan, STAGE_WEATHER)
    computed = runtime.stage(plan, STAGE_COMPUTE, previous=weather)
    levels = Counter()
    data_status = Counter()
    focused = []
    for row in runtime._publish_candidates(plan, weather, computed):
        if row["window_hours"] != 3:
            continue
        classified = apply_policy_a(row, plan, request, artifact)
        level = classified["priority_level"]
        levels[level or "UNCLASSIFIED"] += 1
        data_status[classified["data_status"]] += 1
        if row["basin_id"] == envelope["verify_basin_id"]:
            evidence = classified["source_refs"]["classification"]["signals"]
            focused.append({
                "target": row["target_time"], "priority_level": level,
                "excess_mm": row["excess_rainfall_mm"], "runoff_mm": row["runoff_mm"],
                "excess_threshold_ref_id": classified["excess_threshold_ref_id"],
                "runoff_threshold_ref_id": classified["runoff_threshold_ref_id"],
                "excess_threshold_mm": (evidence["excess_rainfall_mm"]["threshold"] or {}).get("value_mm"),
                "runoff_threshold_mm": (evidence["runoff_mm"]["threshold"] or {}).get("value_mm"),
            })
    focused.sort(key=lambda row: row["target"])
    actual = [row["priority_level"] for row in focused]
    if actual != envelope["expected_levels"]:
        raise ValueError(f"Spark replay differs from frozen held-out results: {actual}")
    return {
        "classification_status": "experimental", "output_status": "staging_only",
        "artifact_sha256": checksum, "version": artifact.version, "configuration_id": plan["configuration_id"],
        "request": request.model_dump(mode="json"), "pins": plan["pins"],
        "build_signature": plan["build_signature"], "compute_checkpoint": computed["datasets"]["assessments"],
        "levels": dict(levels), "data_status": dict(data_status),
        "candidate_basin_id": envelope["verify_basin_id"], "candidate_basin": focused,
    }


if __name__ == "__main__":
    print("POLICY_A_SPARK_RECEIPT=" + json.dumps(replay(json.load(sys.stdin)), sort_keys=True))
