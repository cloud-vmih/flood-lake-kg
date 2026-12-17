"""Fit experimental source-specific thresholds and screen a disjoint Live season."""

import argparse
import json
from pathlib import Path

import pandas as pd

from flashflood_data.catalog import sha256_file
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import PDIR_NOW
from flashflood_data.pipelines.gold_basin_flood_assessment.models import digest
from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import GFS_SURFACE
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.policy_a_signals import SON_LA, season_period
from tools.calibration.select_policy_a import MINIMUM_TAIL_STORMS, REFERENCE_GATE, compute_quantile

SIGNALS = {
    "rain_1h_mm": ("pdir_grid", 0.99, 1),
    "rain_3h_mm": ("pdir_grid", 0.99, 3),
    "rain_6h_mm": ("pdir_grid", 0.99, 6),
    "excess_3h_mm": ("pdir_grid", 0.95, 3),
    "runoff_3h_mm": ("gfs_grid", 0.95, 3),
}
KEYS = ["basin_id", "target"]


def scan_split(fit, holdout, expected, holdout_year, quantile):
    fit = fit.dropna(subset=["value"])
    checks = holdout.dropna(subset=["value"])
    annual = fit.groupby("year")["value"]
    counts = annual.size().to_dict()
    annual_coverage = {
        year: counts.get(year, 0) / hours for year, hours in expected.items() if year != holdout_year
    }
    holdout_coverage = len(checks) / expected[holdout_year]
    result = {
        "fit_coverage_by_year": annual_coverage, "held_out_count": len(checks),
        "held_out_coverage": holdout_coverage, "candidate_mm": None,
        "held_out_exceedances": None, "held_out_exceedance_fraction": None,
    }
    if fit.empty:
        return {**result, "fit_sample_count": 0}
    stats = compute_quantile(fit, expected=sum(expected[y] for y in annual_coverage),
                             quantile=quantile, gate=REFERENCE_GATE)
    per_year = annual.quantile(quantile).to_dict()
    stable = (
        set(per_year) == set(annual_coverage)
        and min(per_year.values()) > 0
        and max(per_year.values()) <= 2 * min(per_year.values())
    )
    every_year_covered = min(annual_coverage.values()) >= REFERENCE_GATE.minimum_coverage_fraction
    result.update({f"fit_{key}": value for key, value in stats.items()})
    result.update(fit_quantile_by_year_mm=per_year, stable_across_fit_seasons=stable)
    if stats["eligible"] and stable and every_year_covered:
        result["candidate_mm"] = stats["value_mm"]
        exceed = checks["value"].ge(stats["value_mm"])
        result.update(
            held_out_exceedances=int(exceed.sum()),
            held_out_exceedance_fraction=float(exceed.mean()) if len(checks) else None,
            held_out_exceeding_weather_episodes=int(checks.loc[exceed, "event_id"].nunique()),
        )
    return result


def fit_candidates(windows, expected, holdout_year):
    result = []
    for signal, (profile_column, quantile, width) in SIGNALS.items():
        fields = ["basin_id", profile_column, "year", signal, "event_id"]
        source, product = PDIR_NOW if profile_column == "pdir_grid" else GFS_SURFACE
        for (basin, profile), members in windows[fields].groupby(["basin_id", profile_column]):
            members = members.rename(columns={signal: "value"})
            # Events represent wet episodes from PDIR, not verified flood labels.
            members.loc[~members["value"].gt(0), "event_id"] = None
            held_out = members["year"].eq(holdout_year)
            result.append({
                "basin_id": basin, "source_grid_version": profile, "signal": signal,
                "source_id": source, "source_product": product,
                "window_hours": width, "quantile": quantile,
                **scan_split(members.loc[~held_out], members.loc[held_out], expected, holdout_year, quantile),
            })
    return result


def policy_workload(holdout, candidates):
    eligible_count = pd.Series(0, index=holdout.index, dtype="int8")
    exceed_count = eligible_count.copy()
    for signal in ("excess_3h_mm", "runoff_3h_mm"):
        profile_column = SIGNALS[signal][0]
        lookup = {
            (r["basin_id"], r["source_grid_version"]): r["candidate_mm"]
            for r in candidates if r["signal"] == signal and r["candidate_mm"] is not None
        }
        threshold = pd.Series(
            [lookup.get(key) for key in zip(holdout["basin_id"], holdout[profile_column], strict=True)],
            index=holdout.index, dtype="float64",
        )
        eligible_count += holdout[signal].notna() & threshold.notna()
        exceed_count += holdout[signal].ge(threshold)
    return {
        "basin_hours": len(holdout), "two_thresholds_available": int(eligible_count.eq(2).sum()),
        "one_threshold_available": int(eligible_count.eq(1).sum()),
        "no_threshold_or_signal": int(eligible_count.eq(0).sum()),
        "not_flagged": int((eligible_count.gt(0) & exceed_count.eq(0)).sum()),
        "monitor": int(exceed_count.eq(1).sum()), "priority_review": int(exceed_count.eq(2).sum()),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdir", required=True, type=Path)
    parser.add_argument("--gfs", required=True, type=Path)
    parser.add_argument("--gfs-report", required=True, type=Path)
    parser.add_argument("--fit-year", type=int, action="append", required=True)
    parser.add_argument("--holdout-year", type=int, required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    years = sorted(set(args.fit_year))
    if len(years) < 2 or args.holdout_year <= years[-1]:
        parser.error("provide at least two fit years followed by a later holdout year")

    pdir_meta = json.loads(args.pdir.with_suffix(".json").read_text())
    gfs_meta = json.loads(args.gfs_report.read_text())
    fields = ("weather_snapshot", "basin_snapshot", "basin_version", "basin_count")
    if any(pdir_meta[key] != gfs_meta[key] for key in fields):
        raise ValueError("PDIR and GFS do not use the same pinned campaign")
    if pdir_meta["signal_sha256"] != sha256_file(args.pdir):
        raise ValueError("PDIR signal checksum does not match its receipt")
    periods = {year: season_period(year) for year in [*years, args.holdout_year]}
    expected = {year: int((end - start).total_seconds() / 3600) for year, (start, end) in periods.items()}
    expected_gfs = (gfs_meta["fit"]["expected_hours_by_year"] | gfs_meta["held_out"]["expected_hours_by_year"])
    if pdir_meta["years"] != sorted(periods) or expected_gfs != {str(y): n for y, n in expected.items()}:
        raise ValueError("input periods do not match the requested fit and holdout seasons")

    pdir = pd.read_parquet(args.pdir).rename(columns={"source_grid_version": "pdir_grid"})
    gfs = pd.read_parquet(args.gfs).rename(columns={"source_grid_version": "gfs_grid", "value_mm": "runoff_3h_mm"})
    pdir["target"] = pd.to_datetime(pdir["target"], utc=True).astype("datetime64[ns, UTC]")
    gfs["target"] = pd.to_datetime(gfs["target"], utc=True).astype("datetime64[ns, UTC]")
    if len(pdir) != sum(expected.values()) * pdir_meta["basin_count"]:
        raise ValueError("PDIR input does not cover the expected basin-hour grain")
    expected_gfs_rows = gfs_meta["sample_count"] + sum(row["held_out_count"] for row in gfs_meta["basin_results"])
    if len(gfs) != expected_gfs_rows:
        raise ValueError("GFS window count does not match the pinned screening report")
    windows = pdir.merge(gfs, on=KEYS, how="left", validate="one_to_one")
    windows["year"] = windows["target"].dt.tz_convert(SON_LA).dt.year
    if set(windows["year"]) != set(periods):
        raise ValueError("unexpected season in the feature table")

    candidates = fit_candidates(windows, expected, args.holdout_year)
    scope = {
        "fit_years": years, "holdout_year": args.holdout_year, "months": [6, 7, 8, 9],
        "basin_version": pdir_meta["basin_version"], "cn_build_version": pdir_meta["cn_build_version"],
        "gfs_windows_sha256": sha256_file(args.gfs), "pdir_signals_sha256": pdir_meta["signal_sha256"],
        "pdir_receipt_sha256": sha256_file(args.pdir.with_suffix(".json")),
        "gfs_report_sha256": sha256_file(args.gfs_report),
    }
    eligible = {name: sum(r["signal"] == name and r["candidate_mm"] is not None for r in candidates)
                for name in SIGNALS}
    report = {
        "version": f"live-rainy-experimental-{digest([scope, eligible, candidates])[:16]}",
        "status": "experimental", "validation": "coverage_and_workload_only",
        "eligible_for_operational_publish": False, **scope,
        "cn_mode": pdir_meta["cn_mode"], "pdir_clock": pdir_meta["clock"], "gfs_clock": gfs_meta["clock"],
        "gfs_assumed_processing_minutes": gfs_meta["simulated_processing_minutes"],
        "weather_episode_rule": "pdir_per_basin_zero_rain_gap",
        "dry_gap_hours": pdir_meta["dry_gap_hours"],
        "fit_cohort": "all_valid_basin_hours", "unreported_hours": "unlabeled",
        "fit_quality_gate": {**REFERENCE_GATE.model_dump(), "minimum_tail_storms": MINIMUM_TAIL_STORMS},
        "maximum_fit_year_quantile_ratio": 2,
        "eligible_candidates_by_signal": eligible,
        "held_out_policy_workload": policy_workload(windows.loc[windows["year"].eq(args.holdout_year)], candidates),
        "basin_results": candidates,
    }
    with atomic_target(args.output) as temporary:
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n")
    print(json.dumps({k: report[k] for k in ("version", "status", "eligible_candidates_by_signal",
                                             "held_out_policy_workload")}, indent=2))


if __name__ == "__main__":
    main()
