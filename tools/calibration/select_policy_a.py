"""Fit and freeze an experimental Policy A artifact, then evaluate a later split."""

import argparse
import json
from datetime import UTC, datetime
from itertools import pairwise, product
from pathlib import Path

import numpy as np
import pandas as pd

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    AssessmentRequest,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import (
    PolicyThresholdSet,
    SignalThreshold,
    ThresholdQualityGate,
    apply_policy_a,
    load_threshold_set,
)
from tools.calibration.policy_a_signals import HOUR, setup

QUANTILES = (0.90, 0.95, 0.975, 0.99)
SIGNALS = {"excess": "excess_rainfall_mm", "runoff": "runoff_mm"}
LEVELS = ("NOT_FLAGGED", "MONITOR", "PRIORITY_REVIEW")
REFERENCE_GATE = ThresholdQualityGate(
    minimum_samples=240, minimum_independent_storms=10, minimum_tail_samples=10,
    minimum_coverage_fraction=0.75,
)
MINIMUM_TAIL_STORMS = 3


def compute_quantile(frame, *, expected, quantile, gate):
    values = frame["value"].to_numpy()
    threshold = float(np.quantile(values, quantile, method="linear"))
    tail = values >= threshold
    sample_count = len(values)
    storms = int(frame["event_id"].nunique())
    tail_count = int(tail.sum())
    tail_storms = int(frame.loc[tail, "event_id"].nunique())
    coverage = sample_count / expected
    eligible = (
        threshold > 0 and sample_count >= gate.minimum_samples
        and storms >= gate.minimum_independent_storms
        and tail_count >= gate.minimum_tail_samples and tail_storms >= MINIMUM_TAIL_STORMS
        and coverage >= gate.minimum_coverage_fraction
    )
    return {
        "value_mm": threshold, "sample_count": sample_count, "independent_storm_count": storms,
        "tail_sample_count": tail_count, "tail_storm_count": tail_storms,
        "tied_threshold_samples": int((values == threshold).sum()),
        "reference_coverage_fraction": coverage, "eligible": eligible,
    }


def check_periods(reference_periods, calibration, holdout):
    splits = (*reference_periods, calibration, holdout)
    if any(start >= end for start, end in splits) or any(
        left[1] > right[0] for left, right in pairwise(splits)
    ):
        raise ValueError("Policy A requires chronological and disjoint reference, calibration and holdout periods")


def period(year):
    return datetime(year, 7, 1, tzinfo=UTC), datetime(year, 9, 1, tzinfo=UTC)


def _read_year(directory, year, replay):
    meta = json.loads((directory / f"{year}.json").read_text())
    fields = ("configuration_id", "basin_version", "cn_build_version", "weather_snapshot", "as_of_time")
    if any(meta[key] != getattr(replay, key) for key in fields):
        raise ValueError(f"Replay {year} does not match the frozen assessment configuration or pins")
    df = pd.read_parquet(directory / f"{year}.parquet")
    start, end = period(year)
    if (
        len(df) != ((end - start) // HOUR) * 179
        or df.duplicated(["basin_id", "target"]).any()
        or not df["target"].between(start, end, inclusive="left").all()
    ):
        raise ValueError(f"Replay {year} does not contain the expected basin-hour grain")
    return df, {
        "period": meta["period"], "rows": len(df),
        "basin_query_id": meta["basin_query_id"],
        "weather_query_ids": [row["query_id"] for row in meta["weather_queries"]],
    }


def fit(frame, cohort):
    if cohort == "wet_event":
        frame = frame.loc[frame["event_id"].notna() & frame["rainfall"].gt(0)]
    counts = frame.groupby("basin_id").size()
    stats = {}
    candidates = {}
    for signal in SIGNALS:
        pairs = frame.loc[frame[signal].notna()].rename(columns={signal: "value"})
        profile_field = f"{signal}_profile"
        for (basin, profile), rows in pairs.groupby(["basin_id", profile_field], sort=True):
            for q in QUANTILES:
                item = compute_quantile(rows, expected=int(counts[basin]), quantile=q, gate=REFERENCE_GATE)
                annual = [
                    float(np.quantile(group["value"], q, method="linear"))
                    for _, group in rows.groupby(rows["target"].dt.year)
                ]
                item["annual_quantiles_mm"] = annual
                item["stable_between_reference_years"] = (
                    len(annual) == 2 and min(annual) > 0 and max(annual) <= 2 * min(annual)
                )
                key = (signal, q)
                stats.setdefault(key, []).append(item)
                if item["eligible"]:
                    candidates.setdefault(key, {})[(basin, profile)] = item
    return candidates, stats


def _threshold_series(frame, signal, rules, earliest):
    keys = zip(frame["basin_id"], frame[f"{signal}_profile"], strict=True)
    values = pd.Series([rules.get(key, {}).get("value_mm", np.nan) for key in keys], index=frame.index)
    lookback = frame["excess_start"] if signal == "excess" else frame["target"] - 3 * HOUR
    return values.where(lookback.ge(earliest))


def _classify(frame, thresholds):
    applicable = {signal: frame[signal].notna() & thresholds[signal].notna() for signal in SIGNALS}
    levels = sum((applicable[s] & frame[s].ge(thresholds[s])).astype("int8") for s in SIGNALS)
    signals = sum(values.astype("int8") for values in applicable.values())
    return levels, signals


def workload(frame, thresholds):
    levels, signals = _classify(frame, thresholds)
    occupied = signals.gt(0)
    flagged = occupied & levels.gt(0)
    complete = signals.eq(2)
    previous_level = levels.where(occupied).groupby(frame["basin_id"], observed=True).shift()
    events = frame.loc[flagged & frame["event_id"].notna(), ["basin_id", "event_id"]]
    return {
        "total_targets": len(frame), "eligible": int(occupied.sum()), "both_signals": int(complete.sum()),
        "partial": int(signals.eq(1).sum()), "unclassified": int(signals.eq(0).sum()),
        "not_flagged": int((occupied & levels.eq(0)).sum()), "monitor": int(levels.eq(1).sum()),
        "priority_review": int(levels.eq(2).sum()), "flagged_basin_events": len(events.drop_duplicates()),
        "level_changes_between_classified_hours": int((previous_level.notna() & occupied & levels.ne(previous_level)).sum()),
        "flagged_fraction_of_classified": float(flagged.sum() / occupied.sum()) if occupied.any() else None,
    }


def _write_json(path, document):
    temporary = path.with_suffix(".part")
    temporary.write_text(json.dumps(document, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def trade_off_frontier(matrix):
    complete = [item for item in matrix if item["both_signals"]]
    points = [
        (item["both_signals"], item["reference_annual_stability_fraction"],
         -item["flagged_fraction_of_classified"])
        for item in complete
    ]
    return [
        item for item, point in zip(complete, points, strict=True)
        if not any(
            other != point and all(left >= right for left, right in zip(other, point, strict=True))
            for other in points
        )
    ]


def choose(data, output):
    _, replay = setup()
    ref_years, calibration_year, holdout_year = (2022, 2023), 2024, 2025
    check_periods(tuple(period(year) for year in ref_years), period(calibration_year), period(holdout_year))
    loaded = [_read_year(data, year, replay) for year in (*ref_years, calibration_year)]
    refs = pd.concat([item[0] for item in loaded[:-1]], ignore_index=True)
    cal = loaded[-1][0]
    ref_start, reference_end = period(ref_years[0])[0], period(ref_years[-1])[1]
    # Reference rows may use the pre-specified 7-day warm-up. The recorded
    # reference start includes that input range.
    ref_start -= 7 * 24 * HOUR
    matrix = []
    results = {}
    for cohort in ("all_valid", "wet_event"):
        candidates, stats = fit(refs, cohort)
        results[cohort] = candidates
        columns = {
            key: _threshold_series(cal, key[0], candidates.get(key, {}), reference_end)
            for key in product(SIGNALS, QUANTILES)
        }
        for e_q, r_q in product(QUANTILES, repeat=2):
            keys = (("excess", e_q), ("runoff", r_q))
            chosen_rows = [row for key in keys for row in candidates.get(key, {}).values()]
            examined = [row for key in keys for row in stats.get(key, [])]
            counts = workload(cal, {"excess": columns[keys[0]], "runoff": columns[keys[1]]})
            matrix.append({
                "cohort": cohort, "excess_quantile": e_q, "runoff_quantile": r_q, **counts,
                "reference_contexts_examined": len(examined),
                "reference_contexts_eligible": len(chosen_rows),
                "nonpositive_thresholds": sum(row["value_mm"] <= 0 for row in examined),
                "reference_contexts_without_enough_tail_storms": sum(
                    row["tail_storm_count"] < MINIMUM_TAIL_STORMS for row in examined
                ),
                "reference_annual_stability_fraction": (
                    sum(row["stable_between_reference_years"] for row in chosen_rows) / len(chosen_rows)
                    if chosen_rows else 0.0
                ),
            })
    best_coverage = max(item["both_signals"] for item in matrix)
    report = {
        "policy": "scs-cn-policy-a-v1", "context": replay.__dict__,
        "reference_years": list(ref_years), "calibration_year": calibration_year, "held_out_year": holdout_year,
        "inputs": [item[1] for item in loaded],
        "method": "exact numpy linear quantile",
        "quality_gate": REFERENCE_GATE.model_dump(), "minimum_tail_storms": MINIMUM_TAIL_STORMS,
        "matrix": matrix, "coverage_stability_workload_frontier": trade_off_frontier(matrix),
    }
    if not best_coverage:
        _write_json(output / "son-la-policy-a-selection.json", report)
        raise ValueError("No candidate could classify both signals on calibration. See calibration report.")
    # Coverage and stability choose a research candidate in the absence of
    # vetted flood labels. Alert workload is reported and is not a false positive rate.
    well_covered = [item for item in matrix if item["both_signals"] >= .99 * best_coverage]
    best_stability = max(item["reference_annual_stability_fraction"] for item in well_covered)
    stable = [item for item in well_covered if item["reference_annual_stability_fraction"] >= best_stability - .05]
    selected = min(stable, key=lambda item: (
        abs(item["excess_quantile"] - .95) + abs(item["runoff_quantile"] - .95),
        -item["reference_annual_stability_fraction"], -item["both_signals"], item["cohort"],
        item["excess_quantile"], item["runoff_quantile"],
    ))
    cohort = selected["cohort"]
    thresholds = []
    for signal, field in SIGNALS.items():
        quantile = selected[f"{signal}_quantile"]
        for (basin, profile), row in results[cohort].get((signal, quantile), {}).items():
            thresholds.append(SignalThreshold(
                basin_id=basin, basin_version=replay.basin_version, configuration_id=replay.configuration_id,
                run_mode="retrospective", signal=field,
                cn_build_version=replay.cn_build_version if signal == "excess" else None,
                source_profile=json.loads(profile), quantile=quantile,
                **{k: row[k] for k in (
                    "value_mm", "sample_count", "independent_storm_count", "tail_sample_count",
                    "reference_coverage_fraction",
                )},
            ))
    run_id = "son-la-policy-a-" + digest([
        replay.__dict__, selected, report["quality_gate"], MINIMUM_TAIL_STORMS,
    ])[:16]
    body = [row.model_dump(mode="json") for row in thresholds]
    version = f"{run_id}-" + digest(body)[:12]
    path = output / f"{version}.json"
    publication = datetime.now(UTC)
    if path.exists():
        previous, _ = load_threshold_set(path)
        publication = previous.published_at
    artifact = PolicyThresholdSet(
        version=version, calibration_run_id=run_id, validation_status="experimental", cohort_id=cohort,
        reference_start=ref_start, reference_end=reference_end, published_at=publication,
        unit="mm", quality_gate=REFERENCE_GATE, thresholds=tuple(thresholds),
    )
    _write_json(path, artifact.model_dump(mode="json"))
    _, sha = load_threshold_set(path)
    report.update(
        selection_rule="within 1% of maximum complete coverage and 5 percentage points of best annual stability; prefer closest to P95/P95",
        labelled_detection_metrics_available=False, selected=selected, threshold_artifact=path.name,
        artifact_sha256=sha, threshold_rows=len(thresholds),
    )
    _write_json(output / "son-la-policy-a-selection.json", report)
    return path


def _event_diagnostic(frame, thresholds):
    focus = frame.loc[
        frame["basin_id"].eq("4121027490") & frame["target"].between(
            pd.Timestamp("2025-07-26T13:00:00Z"), pd.Timestamp("2025-07-27T00:00:00Z"), inclusive="left",
        )
    ].sort_values("target")
    levels, signals = _classify(focus, {signal: column.loc[focus.index] for signal, column in thresholds.items()})
    return [
        {
            "target": row["target"].isoformat(), "signals": int(signals[index]),
            "priority_level": LEVELS[levels[index]] if signals[index] else None,
        }
        for index, row in focus.iterrows()
    ]


def verify_runtime(frame, columns, artifact, replay):
    levels, signals = _classify(frame, columns)
    checked = []
    for size in (0, 1, 2):
        for level in range(size + 1):
            matching = frame.loc[signals.eq(size) & levels.eq(level)]
            if matching.empty:
                continue
            row = matching.iloc[0]
            target = row["target"]
            start = target - 3 * HOUR
            request = AssessmentRequest(
                start=target, end=target + HOUR, as_of_time=artifact.published_at, run_mode="retrospective",
            )
            evidence = {}
            for short in SIGNALS:
                profile = json.loads(row[f"{short}_profile"] or "[]")
                evidence[short] = [
                    {
                        "source_id": s, "source_product": p, "source_grid_version": g,
                        "window_start": (row["excess_start"] if short == "excess" else start).isoformat(),
                    }
                    for s, p, g in profile
                ]
            refs = {
                "storm_warmup": evidence["excess"],
                "hours": [{"runoff": item} for item in evidence["runoff"]],
            }
            classified = apply_policy_a(
                {
                    "basin_id": row["basin_id"], "basin_version": replay.basin_version,
                    "target_time": target.isoformat(), "source_refs": refs,
                    "data_status": "OK", "quality_status": "passed", "reason_codes": [],
                    **{full: float(row[short]) if pd.notna(row[short]) else None for short, full in SIGNALS.items()},
                },
                {"configuration_id": replay.configuration_id, "cn_build_version": replay.cn_build_version},
                request, artifact,
            )
            if classified["priority_level"] != (LEVELS[level] if size else None) or (
                classified["data_status"] != ("NO_DATA", "PARTIAL", "OK")[size]
            ):
                raise ValueError("Offline held-out classification differs from the production classifier")
            checked.append({"signal_count": size, "priority_level": classified["priority_level"]})
    return checked


def held_out(data, output):
    _, replay = setup()
    selection = json.loads((output / "son-la-policy-a-selection.json").read_text())
    artifact, sha = load_threshold_set(output / selection["threshold_artifact"])
    if sha != selection["artifact_sha256"] or artifact.validation_status != "experimental":
        raise ValueError("Held-out step needs the frozen, experimental calibration artifact")
    if artifact.eligible(artifact.published_at, artifact.reference_end, "operational"):
        raise ValueError("An experimental artifact cannot be available to live assessment")
    frame, receipt = _read_year(data, selection["held_out_year"], replay)
    if artifact.reference_end > frame["target"].min() - 3 * HOUR:
        raise ValueError("Frozen reference overlaps held-out data")
    thresholds = {signal: {} for signal in SIGNALS}
    for row in artifact.thresholds:
        if row.configuration_id != replay.configuration_id or row.basin_version != replay.basin_version:
            raise ValueError("Frozen thresholds do not match the held-out replay context")
        signal = next(short for short, long in SIGNALS.items() if long == row.signal)
        key = row.basin_id, json.dumps(tuple(sorted(row.source_profile)))
        thresholds[signal][key] = row.model_dump()
    columns = {
        signal: _threshold_series(frame, signal, rules, artifact.reference_end)
        for signal, rules in thresholds.items()
    }
    report = {
        "artifact": selection["threshold_artifact"], "sha256": sha,
        "input": receipt, "assessment": workload(frame, columns),
        "matched_runtime_cases": verify_runtime(frame, columns, artifact, replay),
        "basin_4121027490_diagnostic": _event_diagnostic(frame, columns),
        "event_recall": None, "operational_lead_time": None,
        "event_labels": "no verified temporal-spatial flood labels in this held-out assessment",
    }
    _write_json(output / "son-la-policy-a-held-out.json", report)


def spark_envelope(output):
    found = json.loads((output / "son-la-policy-a-selection.json").read_text())
    held = json.loads((output / "son-la-policy-a-held-out.json").read_text())
    stage = json.loads((output / "son-la-dry-gap-spark-receipt.json").read_text())
    payload = (output / found["threshold_artifact"]).read_text()
    if held["sha256"] != found["artifact_sha256"]:
        raise ValueError("Held-out evidence must use the same frozen artifact")
    return {
        "threshold_payload": payload, "artifact_sha256": found["artifact_sha256"],
        "configuration_id": stage["configuration_id"], "pins": stage["pins"],
        "dry_gap_policy": stage["dry_gap_policy"], "verify_basin_id": "4121027490",
        "request": {**stage["request"], "as_of_time": json.loads(payload)["published_at"]},
        "expected_levels": [row["priority_level"] for row in held["basin_4121027490_diagnostic"]],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("choose", "held-out", "spark-envelope"))
    parser.add_argument("--data-dir", type=Path)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    if args.phase == "spark-envelope":
        print(json.dumps(spark_envelope(args.output_dir), ensure_ascii=False))
        return
    if args.data_dir is None:
        parser.error("--data-dir is required for calibration and held-out evaluation")
    if args.phase == "choose":
        print(choose(args.data_dir, args.output_dir))
    else:
        held_out(args.data_dir, args.output_dir)


if __name__ == "__main__":
    main()
