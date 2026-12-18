"""Apply frozen experimental Live thresholds to a later historical event."""

import argparse
import json
from pathlib import Path

import pandas as pd

from flashflood_data.catalog import sha256_file
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.fit_live_reference import KEYS, SIGNALS
from tools.calibration.policy_a_signals import SON_LA, season_period

POLICY_SIGNALS = ("excess_3h_mm", "runoff_3h_mm")
LEVELS = {0: "NOT_FLAGGED", 1: "MONITOR", 2: "PRIORITY_REVIEW"}


def apply_reference(windows, reference):
    scores = windows.copy()
    available = pd.Series(0, index=scores.index, dtype="int8")
    exceed = available.copy()
    for signal, (profile_column, _, _) in SIGNALS.items():
        lookup = {
            (row["basin_id"], row["source_grid_version"]): row["candidate_mm"]
            for row in reference["basin_results"] if row["signal"] == signal and row["candidate_mm"] is not None
        }
        threshold = pd.Series(
            [lookup.get(key) for key in zip(scores["basin_id"], scores[profile_column], strict=True)],
            index=scores.index, dtype="float64",
        )
        valid = scores[signal].notna() & threshold.notna()
        crosses = scores[signal].ge(threshold)
        scores[f"{signal}_threshold"] = threshold
        scores[f"{signal}_ratio"] = scores[signal].div(threshold).where(valid)
        scores[f"{signal}_exceeds"] = crosses.astype("boolean").where(valid)
        if signal in POLICY_SIGNALS:
            available += valid
            exceed += crosses
    scores["policy_data_status"] = available.map({0: "NO_DATA", 1: "PARTIAL", 2: "OK"})
    scores["priority_level"] = exceed.map(LEVELS).where(available.gt(0))
    return scores


def summarize(scores):
    return {
        "basin_hours": len(scores),
        "policy_data_status": scores["policy_data_status"].value_counts().to_dict(),
        "priority_levels": scores["priority_level"].fillna("UNCLASSIFIED").value_counts().to_dict(),
        "available_by_signal": {signal: int(scores[signal].notna().sum()) for signal in SIGNALS},
        "exceedances_by_signal": {signal: int(scores[f"{signal}_exceeds"].sum()) for signal in SIGNALS},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--pdir", type=Path, required=True)
    parser.add_argument("--gfs", type=Path, required=True)
    parser.add_argument("--gfs-report", type=Path, required=True)
    parser.add_argument("--focus-basin", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    reference = json.loads(args.reference.read_text())
    gfs_meta = json.loads(args.gfs_report.read_text())
    pdir_meta = json.loads(args.pdir.with_suffix(".json").read_text())
    identity = ("weather_snapshot", "basin_snapshot", "basin_version", "basin_count")
    if any(pdir_meta[key] != gfs_meta[key] for key in identity) or pdir_meta["periods"] != gfs_meta["fit_periods"]:
        raise ValueError("event weather inputs use different snapshots or periods")
    if len(pdir_meta["periods"]) != 1 or gfs_meta["holdout_periods"] or pdir_meta["years"]:
        raise ValueError("provide signals for a single event interval")
    if pdir_meta["signal_sha256"] != sha256_file(args.pdir):
        raise ValueError("event PDIR signal checksum does not match its receipt")
    if any(pdir_meta[field] != reference[field] for field in ("basin_version", "cn_build_version", "cn_mode")):
        raise ValueError("event basin/CN versions differ from the frozen threshold reference")
    if pdir_meta["dry_gap_hours"] != reference["dry_gap_hours"]:
        raise ValueError("event dry gap differs from the frozen threshold reference")
    if (gfs_meta["clock"] != reference["gfs_clock"]
            or gfs_meta["simulated_processing_minutes"] != reference["gfs_assumed_processing_minutes"]):
        raise ValueError("event GFS availability clock differs from the frozen threshold reference")

    start, end = map(pd.Timestamp, pdir_meta["periods"][0])
    local_year = start.tz_convert(SON_LA).year
    rainy_start, rainy_end = season_period(local_year)
    if local_year <= max(reference["fit_years"]) or not rainy_start <= start < end <= rainy_end:
        raise ValueError("event must occur in a later rainy season than the fit seasons")
    pdir = pd.read_parquet(args.pdir).rename(columns={"source_grid_version": "pdir_grid"})
    gfs = pd.read_parquet(args.gfs).rename(columns={"source_grid_version": "gfs_grid", "value_mm": "runoff_3h_mm"})
    for frame in (pdir, gfs):
        frame["target"] = pd.to_datetime(frame["target"], utc=True).astype("datetime64[ns, UTC]")
        if not frame["target"].between(start, end, inclusive="left").all():
            raise ValueError("event data extend outside the pinned target period")
    if len(pdir) != int((end - start).total_seconds() / 3600) * pdir_meta["basin_count"]:
        raise ValueError("PDIR event feature table is missing basin-hours")
    if len(gfs) != gfs_meta["sample_count"]:
        raise ValueError("GFS event window count differs from the selection report")

    windows = pdir.merge(gfs, how="left", on=KEYS, validate="one_to_one")
    if not set(args.focus_basin) <= set(windows["basin_id"]):
        raise ValueError("requested focus basin missing from the event data")
    scores = apply_reference(windows, reference).sort_values(KEYS)
    scores["target_local"] = scores["target"].dt.tz_convert(SON_LA).map(pd.Timestamp.isoformat)
    focus = scores.loc[scores["basin_id"].isin(args.focus_basin)]
    result = {
        "reference_version": reference["version"], "status": "experimental_event_review",
        "reference_sha256": sha256_file(args.reference), "gfs_windows_sha256": sha256_file(args.gfs),
        "pdir_signals_sha256": pdir_meta["signal_sha256"],
        "period_utc": pdir_meta["periods"][0], "basin_version": pdir_meta["basin_version"],
        "pdir_clock": pdir_meta["clock"], "gfs_clock": gfs_meta["clock"],
        "unreported_hours": "unlabeled", "all_basins": summarize(scores),
        "focus_basins": {basin: summarize(rows) for basin, rows in focus.groupby("basin_id")},
        "focus_hours": json.loads(focus.drop(columns="event_id").to_json(orient="records", date_format="iso")),
    }
    with atomic_target(args.output.with_suffix(".csv")) as target:
        scores.to_csv(target, index=False)
    with atomic_target(args.output) as target:
        target.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(json.dumps({key: result[key] for key in ("period_utc", "all_basins", "focus_basins")}, indent=2))


if __name__ == "__main__":
    main()
