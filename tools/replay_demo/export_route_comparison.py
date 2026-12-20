"""Export the route comparison and strict result for a pinned Replay hour."""

import argparse
import json
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

from export_replay_evidence import write_csv

PATH_NAMES = ("baseline", "risk_aware", "alternative", "detour")
METRICS = ("length_m", "travel_time_s", "warning_distance_m", "priority_review_distance_m")


def export(base, request, output):
    rows, results = [], {}
    for policy in ("published", "strict"):
        payload = dict(request, policy_mode=policy)
        url = base.rstrip("/") + "/api/v1/routing/release-compare"
        http = Request(
            url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json"}
        )
        with urlopen(http, timeout=150) as response:
            result = json.load(response)
        if (
            result["release_id"] != request["release_id"]
            or result["policy_mode"] != policy
            or result["vehicle_profile_id"] != request["vehicle_profile_id"]
            or datetime.fromisoformat(result["target_time"]) != datetime.fromisoformat(request["target_time"])
        ):
            raise ValueError("Routing response disagrees with the requested context")
        results[policy] = result
        baseline = result.get("baseline") or {}
        for name in PATH_NAMES:
            route = result.get(name) or {}
            values = {field: route.get(field) for field in METRICS}
            rows.append(
                {
                    "policy_mode": policy,
                    "response_status": result["status"],
                    "route": name,
                    "available": bool(route),
                    **values,
                    **{
                        f"delta_{name}": value - baseline[name]
                        if value is not None and baseline.get(name) is not None
                        else None
                        for name, value in values.items()
                    },
                    "exposure_status": route.get("exposure_status"),
                    "exposure_reason": route.get("exposure_reason"),
                }
            )
    output.mkdir(parents=True, exist_ok=True)
    write_csv(output / "routes.csv", rows)
    (output / "route_context.json").write_text(
        json.dumps(
            {
                "request": request,
                "results": {
                    policy: {k: v for k, v in result.items() if k not in PATH_NAMES}
                    for policy, result in results.items()
                },
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8097")
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--target-time", required=True)
    parser.add_argument("--origin", required=True)
    parser.add_argument("--destination", required=True)
    parser.add_argument("--vehicle-profile-id", default="car")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    request = {
        key: getattr(args, key)
        for key in ("release_id", "target_time", "origin", "destination", "vehicle_profile_id")
    }
    export(args.api, request, args.out)
