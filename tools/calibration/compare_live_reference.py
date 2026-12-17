"""Compare two frozen Live threshold sets on identical holdout basin-hours."""

import argparse
import json
from pathlib import Path

import pandas as pd

from flashflood_data.catalog import sha256_file
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.fit_live_reference import KEYS
from tools.calibration.policy_a_signals import season_period
from tools.calibration.review_live_event import apply_reference, summarize


def paired_policy(baseline, candidate):
    keys_and_status = [*KEYS, "priority_level", "policy_data_status"]
    paired = baseline[keys_and_status].merge(
        candidate[keys_and_status], on=KEYS, validate="one_to_one", suffixes=("_old", "_new"),
    )
    if len(paired) != len(baseline) or len(paired) != len(candidate):
        raise ValueError("the two policy results do not have the same basin-hours")
    complete = paired["policy_data_status_old"].eq("OK") & paired["policy_data_status_new"].eq("OK")
    old_priority = paired["priority_level_old"].eq("PRIORITY_REVIEW")
    new_priority = paired["priority_level_new"].eq("PRIORITY_REVIEW")
    return {
        "both_complete": int(complete.sum()),
        "priority_in_both": int((complete & old_priority & new_priority).sum()),
        "priority_only_in_baseline": int((complete & old_priority & ~new_priority).sum()),
        "priority_only_in_candidate": int((complete & new_priority & ~old_priority).sum()),
        "candidate_priority_without_baseline_complete": int(
            (new_priority & ~paired["policy_data_status_old"].eq("OK")).sum()
        ),
    }


def load_signals(path, bounds, *, grid_name):
    start, end = bounds
    data = pd.read_parquet(path, filters=[("target", ">=", start), ("target", "<", end)])
    data["target"] = pd.to_datetime(data["target"], utc=True).astype("datetime64[ns, UTC]")
    return data.rename(columns={"source_grid_version": grid_name})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--gfs", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    baseline = json.loads(args.baseline.read_text())
    candidate = json.loads(args.candidate.read_text())
    gfs_digest = sha256_file(args.gfs)
    identity = ("fit_years", "holdout_year", "months", "basin_version", "cn_build_version",
                "cn_mode", "pdir_clock", "gfs_clock", "gfs_assumed_processing_minutes")
    if any(baseline[key] != candidate[key] for key in identity):
        raise ValueError("fit, holdout or source configurations differ")
    if {baseline["gfs_windows_sha256"], candidate["gfs_windows_sha256"]} != {gfs_digest}:
        raise ValueError("both references must have used the supplied GFS windows")
    pdir_identity = ("weather_snapshot", "basin_snapshot", "cn_snapshot", "cn_build_version",
                     "warmup_hours", "initial_abstraction_ratio", "minimum_weather_coverage",
                     "offline_weather_checksums")
    receipts = [
        json.loads(path.with_name("pdir-signals.json").read_text())
        for path in (args.baseline, args.candidate)
    ]
    if any(receipts[0][key] != receipts[1][key] for key in pdir_identity):
        raise ValueError("dry-gap comparison requires the same PDIR data and SCS–CN inputs")

    bounds = season_period(baseline["holdout_year"])
    runoff = load_signals(args.gfs, bounds, grid_name="gfs_grid").rename(columns={"value_mm": "runoff_3h_mm"})
    scores = {}
    summaries = {}
    for label, reference, path in (("baseline", baseline, args.baseline), ("candidate", candidate, args.candidate)):
        pdir_path = path.with_name("pdir-signals.parquet")
        if sha256_file(pdir_path) != reference["pdir_signals_sha256"]:
            raise ValueError(f"PDIR signals do not match the {label} reference")
        if sha256_file(pdir_path.with_suffix(".json")) != reference["pdir_receipt_sha256"]:
            raise ValueError(f"PDIR receipt does not match the {label} reference")
        rain = load_signals(pdir_path, bounds, grid_name="pdir_grid")
        windows = rain.merge(runoff, how="left", on=KEYS, validate="one_to_one")
        result = apply_reference(windows, reference)
        summaries[label] = {
            "version": reference["version"], "dry_gap_hours": reference["dry_gap_hours"],
            "eligible_candidates_by_signal": reference["eligible_candidates_by_signal"],
            **summarize(result),
        }
        scores[label] = result[[*KEYS, "priority_level", "policy_data_status"]]

    report = {
        "status": "experimental_holdout_comparison", "holdout_year": baseline["holdout_year"],
        "evidence": "coverage_and_workload_without_verified_flood_labels", **summaries,
        "common_policy_hours": paired_policy(scores["baseline"], scores["candidate"]),
    }
    with atomic_target(args.output) as target:
        target.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
