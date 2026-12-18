"""Join reviewed flood observations to frozen hourly Live case results."""

import argparse
import csv
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

from flashflood_data.catalog import sha256_file
from flashflood_data.storage.atomic import atomic_target

HOUR = timedelta(hours=1)
FIELDS = (
    "target_local", "priority_level", "policy_data_status",
    "rain_3h_mm", "rain_3h_mm_threshold", "excess_3h_mm", "excess_3h_mm_threshold",
    "runoff_3h_mm", "runoff_3h_mm_threshold",
)


def _stamp(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("observation and score timestamps must have a timezone")
    return stamp.astimezone(UTC)


def observation_targets(observation):
    first = _stamp(observation["observed_from_local"])
    last = _stamp(observation["observed_to_local"])
    if last < first:
        raise ValueError("observation interval is reversed")
    before = first.replace(minute=0, second=0, microsecond=0)
    last_hour = last.replace(minute=0, second=0, microsecond=0)
    after = last_hour if last == last_hour else last_hour + HOUR
    if before == after:
        return [(before, "reported_hour")]
    return [
        (before, "window_ending_at_or_before_first_report"),
        (after, "window_ending_at_or_after_last_report"),
    ]


def score(labels, reviews):
    observations = labels["observations"]
    roles = {"water_arrival", "water_present", "water_over_road"}
    candidates = [
        item for item in observations
        if item["hazard"] == "flash_flood" and item["spatial_status"] == "candidate_basin"
        and item["evidence_role"] in roles
    ]
    if labels["unreported_windows"] != "unlabeled" or labels["evaluation_role"] != "development_case":
        raise ValueError("this label set must preserve unlabeled hours and its development role")
    if len({item["id"] for item in observations}) != len(observations):
        raise ValueError("duplicate flood evidence IDs")
    bindings = [
        (item, target, role) for item in candidates for target, role in observation_targets(item)
    ]
    keys = {(item["basin_id"], target) for item, target, _ in bindings}
    details = []
    summary = {}
    for review_path in reviews:
        metadata = json.loads(review_path.read_text())
        version = metadata["reference_version"]
        if metadata["basin_version"] != labels["basin_version"] or version in summary:
            raise ValueError("review versions or basin versions do not match the label study")
        path = review_path.with_suffix(".csv")
        rows = {}
        with path.open(newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                key = row["basin_id"], _stamp(row["target"])
                if key in keys:
                    if key in rows:
                        raise ValueError("duplicate candidate basin-hour in the case review")
                    rows[key] = row
        if keys != rows.keys():
            raise ValueError(f"case review is missing label checkpoints: {keys - rows.keys()}")
        summary[version] = {
            "case_csv_sha256": sha256_file(path),
            "distinct_candidate_basin_hours": len(rows),
            "policy_levels": dict(Counter(row["priority_level"] or "UNCLASSIFIED" for row in rows.values())),
            "data_statuses": dict(Counter(row["policy_data_status"] for row in rows.values())),
        }
        for observation, target, role in bindings:
            row = rows[observation["basin_id"], target]
            details.append({
                "version": version, "observation_id": observation["id"], "place": observation["place"],
                "basin_id": observation["basin_id"], "checkpoint_role": role,
                "observed_from_local": observation["observed_from_local"],
                "observed_to_local": observation["observed_to_local"],
                **{name: row[name] or None for name in FIELDS},
            })
    return {
        "episode_id": labels["episode_id"], "evaluation_role": labels["evaluation_role"],
        "evidence_records": len(observations), "candidate_basin_observations": len(candidates),
        "context_evidence_ids": [item["id"] for item in observations if item not in candidates],
        "unreported_windows": "unlabeled", "reference_results": summary, "checkpoints": details,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--labels", required=True, type=Path)
    parser.add_argument("--review", required=True, type=Path, action="append")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    report = score(json.loads(args.labels.read_text()), args.review)
    report["labels_sha256"] = sha256_file(args.labels)
    with atomic_target(args.output) as temporary:
        temporary.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report["reference_results"], ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
