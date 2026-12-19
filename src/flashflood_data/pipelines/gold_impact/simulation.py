"""Bind both phases of a simulation release to the same immutable frame."""

import json
from datetime import datetime

from flashflood_data.live.simulation import TTL
from flashflood_data.pipelines.gold_basin_flood_assessment.models import canonical
from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import selected_frame
from flashflood_data.pipelines.gold_impact.models import OUTPUT_TABLES, SimulationImpactRequest


def verify_assessment(redis, request):
    frame = selected_frame(redis, request)
    receipt = json.loads(redis.get(request.receipt_key("assessment")) or "{}")
    if (receipt.get("assessment_set_id") != request.assessment_set_id
            or any(receipt.get(key) != frame[key] for key in ("graph_version", "target_time", "as_of_time"))
            or request.graph_version != frame["graph_version"]
            or request.target_time != datetime.fromisoformat(frame["target_time"])
            or request.as_of_time != datetime.fromisoformat(frame["as_of_time"])):
        raise ValueError("Simulation request does not match its audited assessment")


def record_release(redis, request: SimulationImpactRequest, release):
    if (release["status"] != "PUBLISHED" or release["run_mode"] != "simulation"
            or release["simulation_id"] != request.simulation_id
            or release["graph_version"] != request.graph_version
            or release["assessment_set_ids"] != [request.assessment_set_id]
            or [datetime.fromisoformat(t) for t in release["target_times"]] != [request.target_time]
            or datetime.fromisoformat(release["as_of_time"]) != request.as_of_time
            or {ref["table_name"] for ref in release["output_snapshot_refs"]
                if ref["iceberg_snapshot_id"]} != set(OUTPUT_TABLES)
            or not release["coverage_ref"] or not release["coverage_sha256"]):
        raise ValueError("Incomplete or mismatched simulation release")
    receipt = {"release_id": release["release_id"]}
    redis.set(request.receipt_key("release"), canonical(receipt), ex=TTL)
    return receipt
