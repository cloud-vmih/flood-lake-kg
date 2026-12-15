"""Run the operational Assessment planner and Spark stages for one target."""

import argparse
import json
from collections import Counter
from datetime import datetime, timedelta
from time import monotonic

from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    STAGE_COMPUTE,
    STAGE_WEATHER,
    build_runtime,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, type=datetime.fromisoformat)
    parser.add_argument("--as-of", required=True, type=datetime.fromisoformat)
    parser.add_argument("--weather-snapshot-id", required=True, type=int)
    args = parser.parse_args()

    total_started = monotonic()
    runtime = build_runtime()
    request = AssessmentRequest(
        start=args.target,
        end=args.target + timedelta(hours=1),
        as_of_time=args.as_of,
        run_mode="operational",
        weather_snapshot_id=args.weather_snapshot_id,
    )
    plan = runtime.plan(request)
    print(json.dumps({
        "phase": "plan",
        "request": plan["request"],
        "pins": plan["pins"],
        "scope_id": plan["scope_id"],
        "basin_version": plan["basin_version"],
        "cn_build_version": plan["cn_build_version"],
        "configuration_id": plan["configuration_id"],
        "build_signature": plan["build_signature"],
        "basin_count": len(plan["basin_ids"]),
        "threshold_ref": plan.get("classification_threshold_ref"),
        "duration_s": round(monotonic() - total_started, 2),
    }), flush=True)

    started = monotonic()
    weather = runtime.stage(plan, STAGE_WEATHER)
    print(json.dumps({
        "phase": STAGE_WEATHER,
        "datasets": {name: data["row_count"] for name, data in weather["datasets"].items()},
        "duration_s": round(monotonic() - started, 2),
    }), flush=True)
    started = monotonic()
    computed = runtime.stage(plan, STAGE_COMPUTE, previous=weather)
    rows = list(runtime._publish_candidates(plan, weather, computed))
    windows = {}
    for hours in plan["config"]["window_hours"]:
        selected = [row for row in rows if row["window_hours"] == hours]
        if len(selected) != len(plan["basin_ids"]):
            raise ValueError(f"Shadow output size differs from its pinned basin scope for window {hours}")
        windows[hours] = {
            "status": Counter(row["data_status"] for row in selected),
            "present": {
                signal: sum(row[signal] is not None for row in selected)
                for signal in ("rainfall_mm", "excess_rainfall_mm", "runoff_mm", "rain_reference_mm", "cn_base")
            },
            "rain_sources": Counter(
                hour["rainfall"]["source_id"] if hour["rainfall"] else "missing"
                for row in selected for hour in row["source_refs"]["hours"]
            ),
            "runoff_cycles": Counter(
                f"{ref['source_id']} {ref.get('model_run_time') or 'analysis'}" if ref else "missing"
                for row in selected for hour in row["source_refs"]["hours"]
                for ref in (hour["runoff"],)
            ),
            "reasons": Counter(reason for row in selected for reason in row["reason_codes"]),
        }
    print(json.dumps({
        "phase": STAGE_COMPUTE,
        "datasets": computed["datasets"],
        "windows": windows,
        "duration_s": round(monotonic() - started, 2),
        "total_duration_s": round(monotonic() - total_started, 2),
    }), flush=True)


if __name__ == "__main__":
    main()
