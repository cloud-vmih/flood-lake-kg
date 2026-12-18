"""Screen recent upstream rainfall using a pinned basin graph and frozen thresholds."""

import argparse
import json
from collections import defaultdict
from pathlib import Path

import pandas as pd

from flashflood_data.catalog import sha256_file
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.compare_live_reference import load_signals
from tools.calibration.policy_a_signals import season_period
from tools.calibration.review_live_event import apply_reference

RAIN_FLAGS = [f"rain_{hours}h_mm_exceeds" for hours in (1, 3, 6)]
LOOKBACK_HOURS = 3


def immediate_downstream(rows):
    nodes = {str(row["basin_id"]): str(row["next_down_id"]) for row in rows}
    return {basin: child for basin, child in nodes.items() if child in nodes and child != basin}


def upstream_flags(rain_hits, downstream, index, *, direct_only):
    """Propagate the presence of a past threshold crossing, without estimating flow."""
    offsets = tuple(pd.Timedelta(hours=i) for i in range(LOOKBACK_HOURS + 1))
    evidence = set()
    for basin, stamp in rain_hits[["basin_id", "target"]].itertuples(index=False, name=None):
        visited = {basin}
        child = downstream.get(basin)
        while child is not None and child not in visited:
            visited.add(child)
            evidence.update((child, stamp + offset) for offset in offsets)
            child = None if direct_only else downstream.get(child)
    return pd.Series(index.isin(evidence), index=index)


def compare(scores, downstream):
    frame = scores.copy()
    frame["basin_id"] = frame["basin_id"].astype(str)
    frame["target"] = pd.to_datetime(frame["target"], utc=True)
    frame = frame.set_index(["basin_id", "target"], drop=False, verify_integrity=True)
    rain = frame[RAIN_FLAGS].eq(True).any(axis=1)
    excess = frame["excess_3h_mm_exceeds"].eq(True)
    direct = upstream_flags(frame.loc[rain], downstream, frame.index, direct_only=True)
    all_upstream = upstream_flags(frame.loc[rain], downstream, frame.index, direct_only=False)
    return frame.assign(
        local_rain_p99=rain,
        upstream_direct_p99=direct,
        upstream_all_p99=all_upstream,
        local_priority=excess & rain,
        upstream_direct_priority=excess & (rain | direct),
        upstream_all_priority=excess & (rain | all_upstream),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--topology", required=True, type=Path)
    parser.add_argument("--event", required=True, type=Path)
    parser.add_argument("--focus-basin", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    reference = json.loads(args.reference.read_text())
    topology = json.loads(args.topology.read_text())
    pdir = args.reference.with_name("pdir-signals.parquet")
    receipt = json.loads(pdir.with_suffix(".json").read_text())
    if (
        sha256_file(pdir) != reference["pdir_signals_sha256"]
        or receipt["basin_snapshot"] != topology["snapshot_id"]
    ):
        raise ValueError("PDIR reference and topology must use the pinned input snapshot")
    event_receipt = json.loads(args.event.with_suffix(".json").read_text())
    if event_receipt["reference_sha256"] != sha256_file(args.reference):
        raise ValueError("event scores must use the same frozen reference as the holdout")
    downstream = immediate_downstream(topology["rows"])
    bounds = season_period(reference["holdout_year"])
    rain = load_signals(pdir, bounds, grid_name="pdir_grid")
    rain = rain.assign(gfs_grid=None, runoff_3h_mm=float("nan"))
    holdout = compare(apply_reference(rain, reference), downstream)
    event = pd.read_csv(args.event, dtype={"basin_id": str})
    if set(event["basin_id"]) != set(rain["basin_id"]):
        raise ValueError("event and holdout must cover the same basin set")
    episode = compare(event, downstream)
    parents = defaultdict(list)
    for basin, child in downstream.items():
        parents[child].append(basin)
    fields = [
        "local_rain_p99", "upstream_direct_p99", "upstream_all_p99",
        "local_priority", "upstream_direct_priority", "upstream_all_priority",
    ]
    report = {
        "reference_version": reference["version"],
        "basin_snapshot": topology["snapshot_id"],
        "topology_sha256": sha256_file(args.topology),
        "event_sha256": sha256_file(args.event),
        "lookback_hours": LOOKBACK_HOURS,
        "holdout_year": reference["holdout_year"],
        "holdout_basin_hours": len(holdout),
        "holdout_counts": {field: int(holdout[field].sum()) for field in fields},
        "focus_basin": args.focus_basin,
        "focus_immediate_upstream": sorted(parents[args.focus_basin]),
        "focus_event": episode.loc[episode["basin_id"].eq(args.focus_basin), [
            "target_local", *fields,
        ]].to_dict(orient="records"),
    }
    with atomic_target(args.output) as target:
        target.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "focus_event"}, indent=2))


if __name__ == "__main__":
    main()
