"""Compare seasonal groupings for retrospective rainfall P99 and Policy A."""

import argparse
import json
from hashlib import file_digest
from pathlib import Path

import numpy as np
import pandas as pd

from flashflood_data.pipelines.gold_basin_flood_assessment.models import digest
from tools.calibration.policy_a_signals import HOUR, SON_LA, season_period, setup
from tools.calibration.select_policy_a import (
    MINIMUM_TAIL_STORMS,
    REFERENCE_GATE,
    _classify,
    _write_json,
    compute_quantile,
    workload,
)
from tools.calibration.study_dry_gap import BASIN_SNAPSHOT, CN_SNAPSHOT

GROUPS = {
    "pooled": ((6, 7, 8, 9),),
    "split_june": ((6,), (7, 8, 9)),
    "split_september": ((6, 7, 8), (9,)),
    "split_both": ((6,), (7, 8), (9,)),
}
REFERENCE_YEARS = (2022, 2023)
CALIBRATION_YEAR = 2024
HOLDOUT_YEAR = 2025
MONTHS = (6, 7, 8, 9)
COVERAGE_LOSS = 0.01
STABILITY_LOSS = 0.05
MIN_COMMON_SUPPORT = 0.75
MIN_IMPROVEMENT = {"rainfall": 0.001, "policy_a": 0.005}
SIGNALS = {"rainfall": {"rainfall": "rain_profile"}, "policy_a": {"excess": "excess_profile", "runoff": "runoff_profile"}}
PERCENTILES = {"rainfall": 0.99, "policy_a": 0.95}


def group_id(months):
    return f"{months[0]:02d}-{months[-1]:02d}" if len(months) > 1 else f"{months[0]:02d}"


def season_for_targets(targets, groups):
    labels = {month: group_id(group) for group in groups for month in group}
    return targets.dt.tz_convert(SON_LA).dt.month.map(labels)


def summarize_rain(frame, limits):
    eligible = frame["rainfall"].notna() & limits.notna()
    flagged = eligible & frame["rainfall"].ge(limits)
    events = frame.loc[flagged & frame["event_id"].notna(), ["basin_id", "event_id"]]
    return {
        "total_targets": len(frame), "eligible": int(eligible.sum()),
        "unclassified": int((~eligible).sum()), "flagged": int(flagged.sum()),
        "flagged_basin_events": len(events.drop_duplicates()),
        "flagged_fraction": float(flagged.sum() / eligible.sum()) if eligible.any() else None,
    }


def read_input(directory, year, window, replay, product):
    path = directory / f"season-{year}"
    receipt = path.with_suffix(".json")
    parquet = path.with_suffix(".parquet")
    meta = json.loads(receipt.read_text())
    for field in ("configuration_id", "weather_snapshot", "basin_version", "cn_build_version", "as_of_time"):
        if meta[field] != getattr(replay, field):
            raise ValueError(f"Input year {year} does not match the pinned replay context")
    if meta.get("cn_mode") != getattr(replay, "cn_mode", None):
        raise ValueError(f"Input year {year} does not match the pinned Curve Number mode")
    start, end = season_period(year)
    columns = ["basin_id", "target", "window_hours", "event_id", "rainfall"]
    columns.extend(
        ["rain_profile"] if product == "rainfall" else
        ["excess", "runoff", "excess_profile", "runoff_profile", "excess_start"]
    )
    table = pd.read_parquet(
        parquet, columns=columns, filters=[("window_hours", "=", window)],
    )
    for key in ("basin_id", *SIGNALS[product].values()):
        table[key] = table[key].astype("category")
    if (
        len(table) != 179 * ((end - start) // HOUR)
        or table.duplicated(["basin_id", "target"]).any()
        or not table["target"].between(start, end, inclusive="left").all()
    ):
        raise ValueError(f"Missing or duplicate basin-window rows in seasonal input {year} ({window}h)")
    table["month"] = table["target"].dt.tz_convert(SON_LA).dt.month.astype("int8")
    with receipt.open("rb") as stream:
        receipt_sha256 = file_digest(stream, "sha256").hexdigest()
    with parquet.open("rb") as stream:
        parquet_sha256 = file_digest(stream, "sha256").hexdigest()
    return table, {
        "year": year, "period": meta["period"], "warmup_start": meta["warmup_start"],
        "rows_per_window": len(table), "basin_query_id": meta["basin_query_id"],
        "weather_query_ids": [item["query_id"] for item in meta["weather_queries"]],
        "receipt_sha256": receipt_sha256, "parquet_sha256": parquet_sha256,
    }


def fit_groups(reference, product, window):
    """Fit each distinct group once and report which contexts passed the data gate."""
    stats = []
    groups = dict.fromkeys(group for scheme in GROUPS.values() for group in scheme)
    for months in groups:
        frame = reference.loc[reference["month"].isin(months)]
        expected = frame.groupby("basin_id", observed=True).size()
        for signal, profile in SIGNALS[product].items():
            rows = frame.loc[frame[signal].notna() & frame[profile].notna()]
            for (basin, source), values in rows.groupby(["basin_id", profile], sort=True, observed=True):
                row = compute_quantile(
                    values.rename(columns={signal: "value"}), expected=int(expected[basin]),
                    quantile=PERCENTILES[product], gate=REFERENCE_GATE,
                )
                annual = {
                    str(int(year)): float(np.quantile(group[signal], PERCENTILES[product], method="linear"))
                    for year, group in values.groupby(values["target"].dt.year)
                }
                stability = (
                    len(annual) == len(REFERENCE_YEARS) and min(annual.values()) > 0
                    and max(annual.values()) <= 2 * min(annual.values())
                )
                failures = [
                    code for code, failed in (
                        ("NONPOSITIVE_THRESHOLD", row["value_mm"] <= 0),
                        ("INSUFFICIENT_WINDOWS", row["sample_count"] < REFERENCE_GATE.minimum_samples),
                        ("INSUFFICIENT_STORMS", row["independent_storm_count"] < REFERENCE_GATE.minimum_independent_storms),
                        ("INSUFFICIENT_TAIL_WINDOWS", row["tail_sample_count"] < REFERENCE_GATE.minimum_tail_samples),
                        ("INSUFFICIENT_TAIL_STORMS", row["tail_storm_count"] < MINIMUM_TAIL_STORMS),
                        ("LOW_REFERENCE_COVERAGE", row["reference_coverage_fraction"] < REFERENCE_GATE.minimum_coverage_fraction),
                    ) if failed
                ]
                if row["eligible"] == bool(failures):
                    raise ValueError("Seasonal reference diagnostics disagree with the eligibility gate")
                stats.append({
                    "product": product, "window_hours": window, "season_group": group_id(months),
                    "basin_id": basin, "source_profile": source, "signal": signal,
                    "quantile": PERCENTILES[product], **row,
                    "reference_year_values_mm": annual, "stable_within_factor_two": stability,
                    "reference_failures": "|".join(failures),
                })
    return stats


def lookup(frame, product, groups, frozen):
    month_groups = season_for_targets(frame["target"], groups)
    rows = {
        (item["season_group"], item["basin_id"], item["source_profile"], item["signal"]): item["value_mm"]
        for item in frozen if item["eligible"]
    }
    columns = {}
    for signal, profile in SIGNALS[product].items():
        values = pd.Series(
            [rows.get((group, basin, source, signal), np.nan) for group, basin, source in
             zip(month_groups, frame["basin_id"], frame[profile], strict=True)],
            index=frame.index, dtype=float,
        )
        lookback = frame["excess_start"] if signal == "excess" else frame["target"] - (
            int(frame["window_hours"].iat[0]) * HOUR
        )
        columns[signal] = values.where(lookback.ge(season_period(REFERENCE_YEARS[-1])[1]))
    return columns


def compare_cell(frame, product, columns, baseline):
    if product == "rainfall":
        final = summarize_rain(frame, columns["rainfall"])
        full = frame["rainfall"].notna() & columns["rainfall"].notna()
        pooled = frame["rainfall"].notna() & baseline["rainfall"].notna()
        flags = frame["rainfall"].ge(columns["rainfall"])
        flags_pooled = frame["rainfall"].ge(baseline["rainfall"])
    else:
        final = workload(frame, columns)
        levels, signals = _classify(frame, columns)
        levels_pooled, signals_pooled = _classify(frame, baseline)
        full, pooled = signals.eq(2), signals_pooled.eq(2)
        flags, flags_pooled = levels.gt(0), levels_pooled.gt(0)
    common = full & pooled
    final.update(
        complete=int(full.sum()), pooled_complete=int(pooled.sum()),
        complete_fraction=float(full.mean()), pooled_complete_fraction=float(pooled.mean()),
        common_complete=int(common.sum()),
        common_flagged=float(flags.loc[common].mean()) if common.any() else None,
        common_pooled_flagged=float(flags_pooled.loc[common].mean()) if common.any() else None,
    )
    return final


def compare(frame, product, window, frozen, *, schemes=None):
    baselines = lookup(frame, product, GROUPS["pooled"], frozen)
    results = {}
    for name in schemes or GROUPS:
        groups = GROUPS[name]
        columns = baselines if name == "pooled" else lookup(frame, product, groups, frozen)
        ids = {group_id(group) for group in groups}
        eligible = [
            item for item in frozen if item["eligible"] and item["season_group"] in ids
        ]
        result = compare_cell(frame, product, columns, baselines)
        result["eligible_threshold_contexts"] = len(eligible)
        result["stable_fraction"] = (
            sum(item["stable_within_factor_two"] for item in eligible) / len(eligible) if eligible else 0.0
        )
        result["calendar_months"] = {}
        for month in MONTHS:
            chunk = frame.loc[frame["month"].eq(month)]
            result["calendar_months"][str(month)] = compare_cell(
                chunk, product,
                {s: v.loc[chunk.index] for s, v in columns.items()},
                {s: v.loc[chunk.index] for s, v in baselines.items()},
            )
        results[name] = result
    return results


def decide(product, results):
    """Recommend a technical trial grouping using calibration results only."""
    pooled = results["pooled"]
    table = {}
    for name, item in results.items():
        if name == "pooled":
            continue
        reasons = []
        monthly = list(item["calendar_months"].values())
        if any(m["complete_fraction"] < m["pooled_complete_fraction"] - COVERAGE_LOSS for m in monthly):
            reasons.append("MONTHLY_COVERAGE_LOSS")
        if any(m["common_complete"] < MIN_COMMON_SUPPORT * m["total_targets"] for m in monthly):
            reasons.append("INSUFFICIENT_COMMON_SUPPORT")
        if item["stable_fraction"] < pooled["stable_fraction"] - STABILITY_LOSS:
            reasons.append("LESS_STABLE_ACROSS_REFERENCE_YEARS")
        if any(m["common_flagged"] is None for m in monthly):
            benefit = None
        elif product == "rainfall":
            benefit = sum(abs(m["common_pooled_flagged"] - 0.01) - abs(m["common_flagged"] - 0.01)
                          for m in monthly) / len(monthly)
        else:
            benefit = item["common_pooled_flagged"] - item["common_flagged"]
        if benefit is None or benefit < MIN_IMPROVEMENT[product]:
            reasons.append("NO_MEASURABLE_BENEFIT")
        table[name] = {"benefit": benefit, "passes": not reasons, "reasons": reasons}
    approved = [name for name, item in table.items() if item["passes"]]
    selected = max(approved, key=lambda name: (table[name]["benefit"], -len(GROUPS[name]))) if approved else "pooled"
    return {"recommended_scheme": selected, "technical_trial": True, "candidates": table}


def _variants():
    return (("rainfall", 1), ("rainfall", 3), ("rainfall", 6), ("policy_a", 3))


def _key(product, window):
    return f"{product}_{window}h"


def _threshold_csv(path, statistics):
    table = pd.DataFrame(statistics)
    table["reference_year_values_mm"] = table["reference_year_values_mm"].map(json.dumps)
    table.to_csv(path, index=False)


def _metrics_csv(path, stage, report):
    results = []
    for variant, item in report.items():
        for scheme, score in item.items():
            summary = {k: v for k, v in score.items() if k != "calendar_months"}
            results.append({"split": stage, "variant": variant, "scheme": scheme, "month": "ALL", **summary})
            results.extend(
                {"split": stage, "variant": variant, "scheme": scheme, "month": month, **counts}
                for month, counts in score["calendar_months"].items()
            )
    pd.DataFrame(results).to_csv(path, index=False)


def fit_and_choose(data, output, *, weather_snapshot=None):
    _, replay = setup(weather_snapshot=weather_snapshot)
    all_stats, choices, metrics, provenance = [], {}, {}, {}
    frozen_thresholds = {}
    for product, window in _variants():
        key = _key(product, window)
        loaded = [read_input(data, year, window, replay, product) for year in (*REFERENCE_YEARS, CALIBRATION_YEAR)]
        reference = pd.concat([item[0] for item in loaded[:-1]], ignore_index=True)
        frame = loaded[-1][0]
        frozen = fit_groups(reference, product, window)
        all_stats.extend(frozen)
        metrics[key] = compare(frame, product, window, frozen)
        choices[key] = decide(product, metrics[key])
        groups = GROUPS[choices[key]["recommended_scheme"]]
        retained = {group_id(months) for months in (*GROUPS["pooled"], *groups)}
        frozen_thresholds[key] = [
            {field: item[field] for field in (
                "season_group", "basin_id", "source_profile", "signal",
                "value_mm", "eligible", "stable_within_factor_two",
            )}
            for item in frozen if item["eligible"] and item["season_group"] in retained
        ]
        provenance[key] = [item[1] for item in loaded]
        print(f"{key}: {choices[key]['recommended_scheme']}", flush=True)
    _threshold_csv(output / "season-thresholds-by-basin.csv", all_stats)
    _metrics_csv(output / "season-calibration-comparison.csv", "calibration_2024", metrics)
    _write_json(output / "season-frozen-thresholds.json", frozen_thresholds)
    content = {
        "status": "experimental", "timezone": str(SON_LA), "groups": GROUPS,
        "reference_years": REFERENCE_YEARS, "calibration_year": CALIBRATION_YEAR,
        "holdout_year": HOLDOUT_YEAR, "context": {
            **replay.__dict__, "basin_snapshot": BASIN_SNAPSHOT, "cn_snapshot": CN_SNAPSHOT,
        }, "inputs": provenance,
        "selection_gates": {
            "maximum_monthly_complete_coverage_loss": COVERAGE_LOSS,
            "maximum_stability_loss": STABILITY_LOSS, "minimum_monthly_common_support": MIN_COMMON_SUPPORT,
            "minimum_benefit": MIN_IMPROVEMENT, "threshold_quality": REFERENCE_GATE.model_dump(),
            "minimum_independent_tail_storms": MINIMUM_TAIL_STORMS,
            "annual_stability": "ratio at most 2 across both reference-year quantiles",
            "benefit": {"rainfall": "monthly mean reduction in absolute deviation from 1% exceedance",
                        "policy_a": "reduction in flagged hours among common complete cases"},
        },
        "choices": choices, "calibration_metrics": metrics,
        "threshold_statistics_digest": digest(all_stats),
        "frozen_thresholds_digest": digest(frozen_thresholds),
    }
    _write_json(output / "season-selection.json", {**content, "selection_digest": digest(content)})


def held_out(data, output, *, weather_snapshot=None):
    _, replay = setup(weather_snapshot=weather_snapshot)
    selection = json.loads((output / "season-selection.json").read_text())
    frozen_thresholds = json.loads((output / "season-frozen-thresholds.json").read_text())
    recorded_digest = selection.pop("selection_digest")
    if digest(selection) != recorded_digest:
        raise ValueError("Seasonal study selection was modified after freezing")
    if digest(frozen_thresholds) != selection["frozen_thresholds_digest"]:
        raise ValueError("Seasonal thresholds were modified after freezing")
    if any(selection["context"].get(key) != value for key, value in replay.__dict__.items()):
        raise ValueError("Frozen seasonal thresholds no longer match the replay context")
    metrics, provenance = {}, {}
    for product, window in _variants():
        key = _key(product, window)
        frame, provenance[key] = read_input(data, HOLDOUT_YEAR, window, replay, product)
        chosen = selection["choices"][key]["recommended_scheme"]
        metrics[key] = compare(
            frame, product, window, frozen_thresholds[key], schemes=tuple(dict.fromkeys(("pooled", chosen))),
        )
    _metrics_csv(output / "season-held-out-comparison.csv", "held_out_2025", metrics)
    _write_json(output / "season-held-out.json", {
        "selection_digest": recorded_digest, "status": "experimental", "inputs": provenance,
        "metrics": metrics, "event_recall": None, "reason": "no verified basin-time flood event labels",
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("choose", "held-out"))
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--weather-snapshot", type=int, help="Require inputs from the pinned fixed-CN-II replay")
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    action = fit_and_choose if args.phase == "choose" else held_out
    action(args.data_dir, args.output_dir, weather_snapshot=args.weather_snapshot)


if __name__ == "__main__":
    main()
