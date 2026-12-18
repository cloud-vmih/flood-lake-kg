"""Compare single-signal and combined Live screening on the frozen holdout."""

import argparse
import json
from pathlib import Path
from statistics import median

from flashflood_data.catalog import sha256_file
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.compare_live_reference import load_signals
from tools.calibration.fit_live_reference import KEYS
from tools.calibration.policy_a_signals import season_period
from tools.calibration.review_live_event import apply_reference


def signals(frame):
    rain = frame[[f"rain_{window}h_mm_exceeds" for window in (1, 3, 6)]]
    policy = frame["priority_level"]
    return {
        "p99_rain_any_1_3_6h": (rain.notna().any(axis=1), rain.fillna(False).any(axis=1)),
        "p95_excess_3h": (
            frame["excess_3h_mm_exceeds"].notna(), frame["excess_3h_mm_exceeds"].fillna(False),
        ),
        "policy_a_monitor_or_priority": (
            policy.notna(), policy.isin({"MONITOR", "PRIORITY_REVIEW"}),
        ),
        "policy_a_priority": (frame["policy_data_status"].eq("OK"), policy.eq("PRIORITY_REVIEW")),
    }


def compare(frame):
    metrics = {}
    for name, (available, flagged) in signals(frame).items():
        stamps = frame.loc[available & flagged, "target"]
        occupied = int(available.sum())
        metrics[name] = {
            "eligible_basin_hours": occupied, "flagged_basin_hours": len(stamps),
            "flagged_share_of_eligible": len(stamps) / occupied if occupied else None,
            "hours_with_flags": int(stamps.nunique()),
            "median_basins_per_flagged_hour": median(stamps.value_counts().to_list()) if len(stamps) else None,
        }
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--gfs", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    reference = json.loads(args.reference.read_text())
    pdir = args.reference.with_name("pdir-signals.parquet")
    if (sha256_file(pdir) != reference["pdir_signals_sha256"]
            or sha256_file(args.gfs) != reference["gfs_windows_sha256"]):
        raise ValueError("inputs differ from the frozen reference")
    season = season_period(reference["holdout_year"])
    rain = load_signals(pdir, season, grid_name="pdir_grid")
    gfs = load_signals(args.gfs, season, grid_name="gfs_grid").rename(columns={"value_mm": "runoff_3h_mm"})
    scores = apply_reference(rain.merge(gfs, how="left", on=KEYS, validate="one_to_one"), reference)
    measures = signals(scores)
    common = measures["p99_rain_any_1_3_6h"][0] & measures["policy_a_priority"][0]
    report = {
        "threshold_version": reference["version"], "dry_gap_hours": reference["dry_gap_hours"],
        "holdout_period": [item.isoformat() for item in season], "basin_hours": len(scores),
        "purpose": "screening_workload", "unreported_basin_hours": "unlabeled",
        "metrics": compare(scores), "common_basin_hours": int(common.sum()),
        "metrics_on_common_hours": compare(scores.loc[common]),
    }
    with atomic_target(args.output) as temporary:
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
