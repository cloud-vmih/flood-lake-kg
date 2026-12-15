"""Compare historical dry-gap rules on pinned data using the production Gold scorer."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from math import fsum
from pathlib import Path
from statistics import median

from flashflood_data.pipelines.gold_basin_flood_assessment.config import (
    CONFIG_PATH,
    DryGapPolicy,
    load_config,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import (
    ERA5_LAND,
    PDIR_NOW,
    STANDARD,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin
from tools.smoke.flood_events_trino_review import literal, query

AUDIT_CONF = Path("docs/calibration/son-la-assessment-2025-07-26-conf.json")
BASIN_SNAPSHOT = 8428447966213941176
CN_SNAPSHOT = 6953583125825904357
CANDIDATE_BASIN = "4121027490"
DEVELOPMENT = {
    "2020-08-06": ("2020-08-06T06:00:00+00:00", "2020-08-06T17:00:00+00:00"),
    "2021-08-24": ("2021-08-24T19:00:00+00:00", "2021-08-25T06:00:00+00:00"),
    "2022-06-24": ("2022-06-24T00:00:00+00:00", "2022-06-24T06:00:00+00:00"),
}
# Nested pilot rules. Limits are research candidates, in mm per hour and mm per gap.
RULES = ((0.01, 0.04), (0.025, 0.10), (0.05, 0.20), (0.10, 0.40), (0.20, 0.80))


def basin_sql(request, config):
    return f"""
    SELECT b.basin_id, b.basin_version, cn.cn_build_version, cn.coverage_fraction AS cn_coverage_fraction,
        cn.quality_status AS cn_quality_status,
        CASE WHEN cn.coverage_fraction BETWEEN {config.minimum_cn_coverage} AND 1
              AND cn.quality_status IN ('passed', 'warning')
              AND cn.cn_ii > 0 AND cn.cn_ii <= 100 THEN cn.cn_ii END AS cn_ii
    FROM lakehouse.silver.dim_basin FOR VERSION AS OF {BASIN_SNAPSHOT} b
    LEFT JOIN lakehouse.silver.basin_curve_number FOR VERSION AS OF {CN_SNAPSHOT} cn
        ON b.basin_id = cn.basin_id AND b.basin_version = cn.basin_version
        AND cn.cn_build_version = {literal(request.cn_build_version)}
    WHERE b.basin_version = {literal(request.basin_version)} AND b.hydrobasins_level = 12
    """


def weather_sql(request, config, *, interval_end=None):
    standard = f"(source_id, source_product) = ROW({literal(STANDARD[0])}, {literal(STANDARD[1])})"
    era5 = f"(source_id, source_product) = ROW({literal(ERA5_LAND[0])}, {literal(ERA5_LAND[1])})"
    pdir = f"(source_id, source_product) = ROW({literal(PDIR_NOW[0])}, {literal(PDIR_NOW[1])})"
    rain_sources = [standard]
    if config.allow_pdir_now_fallback:
        rain_sources.append(f"({pdir} AND model_run_time IS NULL)")
    if config.allow_era5_precipitation_fallback:
        rain_sources.append(era5)
    rain_predicate = " OR ".join(rain_sources)
    return f"""
    WITH ranked AS (
      SELECT basin_id, variable, window_start, window_end, source_id, source_product,
        source_grid_version, business_key_hash, source_slice_id, quality_flags_json,
        value, valid_coverage_fraction,
        dense_rank() OVER (
          PARTITION BY basin_id, variable, window_start
          ORDER BY CASE WHEN {standard} THEN 0 WHEN {pdir} THEN 1 ELSE 2 END, available_at DESC
        ) AS authority
      FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {request.weather_snapshot_id}
      WHERE basin_version = {literal(request.basin_version)}
        AND ((variable = 'precipitation' AND ({rain_predicate}))
          OR (variable = 'surface_runoff' AND {era5}))
        AND vertical_level = 'surface' AND unit = 'mm' AND value_kind = 'interval_sum'
        AND window_start >= from_iso8601_timestamp({literal(request.warmup_start.isoformat())})
        AND window_end < from_iso8601_timestamp({literal((interval_end or request.end).isoformat())})
        AND window_end = valid_time AND window_end = date_add('hour', 1, window_start)
        AND window_start = date_trunc('hour', window_start)
        AND available_at <= from_iso8601_timestamp({literal(request.as_of_time.isoformat())})
        AND source_revision >= 0 AND valid_coverage_fraction BETWEEN {config.minimum_weather_coverage} AND 1
        AND is_finite(value) AND value >= 0
    )
    SELECT basin_id, variable, to_iso8601(at_timezone(window_start, 'UTC')) AS window_start,
      to_iso8601(at_timezone(window_end, 'UTC')) AS window_end,
      min(source_id) AS source_id, min(value) AS value,
      min(source_product) AS source_product,
      min_by(source_grid_version, ROW(business_key_hash, source_slice_id, quality_flags_json))
        AS source_grid_version,
      min(valid_coverage_fraction) AS valid_coverage_fraction,
      min(value) = max(value) AND min(valid_coverage_fraction) = max(valid_coverage_fraction) AS consistent
    FROM ranked WHERE authority = 1
    GROUP BY basin_id, variable, window_start, window_end
    """


def read_weather(trino, request, config, *, interval_end=None):
    sql = weather_sql(request, config, interval_end=interval_end)
    result = query(trino, sql)
    weather = defaultdict(list)
    for row in result["rows"]:
        if not row.pop("consistent"):
            raise ValueError("Conflicting top-ranked Silver weather rows")
        for field in ("window_start", "window_end"):
            row[field] = datetime.fromisoformat(row[field])
        weather[row.pop("basin_id")].append(row)
    return weather, result["query_id"], sql


def describe_warmup(basins, weather, request, gap_hours):
    sources = Counter()
    minimums = []
    complete_windows = 0
    candidate_gaps = None
    for basin in basins:
        depths = {
            row["window_end"]: row["value"]
            for row in weather[basin["basin_id"]]
            if row["variable"] == "precipitation" and row["window_end"] < request.start
        }
        sources.update(
            row["source_id"] for row in weather[basin["basin_id"]]
            if row["variable"] == "precipitation" and row["window_end"] < request.start
        )
        summaries = []
        for end in sorted(depths):
            hours = (end - timedelta(hours=i) for i in range(gap_hours))
            values = [depths[hour] for hour in hours if hour in depths]
            if len(values) == gap_hours:
                summaries.append((fsum(values), max(values), end.isoformat()))
        complete_windows += len(summaries)
        if summaries:
            minimums.append(min(summaries)[0])
            if basin["basin_id"] == CANDIDATE_BASIN:
                total, maximum, end_utc = min(summaries)
                candidate_gaps = {"min_total_gap_mm": total, "hourly_max_in_gap_mm": maximum, "end_utc": end_utc}
    return {
        "source_basin_hours": dict(sources), "complete_warmup_windows": complete_windows,
        "basins_with_complete_warmup_windows": len(minimums),
        "low_dry_gap_total_mm": min(minimums, default=None),
        "median_of_basin_minimum_gap_total_mm": median(minimums) if minimums else None,
        "high_dry_gap_total_mm": max(minimums, default=None),
        "candidate_basin_lowest_total_gap": candidate_gaps,
    }


def evaluate(basins, weather, request, config, rule, *, report_candidate=False):
    scoring = {
        "dry_gap_hours": config.dry_gap_hours, "dry_gap_policy": rule, "window_hours": config.window_hours,
        "initial_abstraction_ratio": config.initial_abstraction_ratio, "run_mode": request.run_mode,
        "moisture_enabled": config.moisture_enabled, "as_of_time": request.as_of_time,
    }
    summary = {window: Counter() for window in config.window_hours}
    candidate = []
    split_basins = 0
    for basin in basins:
        rows = score_basin(basin, weather[basin["basin_id"]], request.targets, **scoring)
        split_basins += len({row["rain_event_id"] for row in rows if row["rain_event_id"]}) > 1
        for row in rows:
            metrics = summary[row["window_hours"]]
            rain, excess, runoff = (row[field] for field in ("rainfall_mm", "excess_rainfall_mm", "runoff_mm"))
            metrics["rows"] += 1
            metrics["rain"] += rain is not None
            metrics["runoff"] += runoff is not None
            metrics["excess"] += excess is not None
            metrics["excess_and_runoff"] += excess is not None and runoff is not None
            metrics["positive_excess"] += excess is not None and excess > 0
            if report_candidate and basin["basin_id"] == CANDIDATE_BASIN:
                candidate.append({
                    "window_hours": row["window_hours"], "target_utc": row["target_time"].isoformat(),
                    "rainfall_mm": rain, "excess_mm": excess, "runoff_mm": runoff,
                    "rain_event_id": row["rain_event_id"], "reason_codes": row["reason_codes"],
                })
    return {
        "policy": rule.model_dump() if rule else None, "by_window": {k: dict(v) for k, v in summary.items()},
        "basins_with_multiple_events_in_targets": split_basins, "candidate_basin_rows": candidate,
    }


def study(trino):
    config = load_config(CONFIG_PATH)
    raw = json.loads(AUDIT_CONF.read_text())
    holdout = AssessmentRequest.model_validate(raw)
    sql = basin_sql(holdout, config)
    basin_result = query(trino, sql)
    basins = basin_result["rows"]
    if not basins or len({row["basin_id"] for row in basins}) != len(basins):
        raise ValueError("Pinned topography and Curve Number returned inconsistent basin rows")
    rules = [None, *(DryGapPolicy(hourly_max_mm=h, total_max_mm=t) for h, t in RULES)]
    trials = {}
    for name, (start, end) in DEVELOPMENT.items():
        fields = {**raw, "start": start, "end": end, "warmup_start": None}
        request = AssessmentRequest.model_validate(fields)
        weather, query_id, weather_query = read_weather(trino, request, config)
        trials[name] = {
            "request": request.model_dump(mode="json"), "query_id": query_id, "query": weather_query,
            "warmup": describe_warmup(basins, weather, request, config.dry_gap_hours),
            "trials": [evaluate(basins, weather, request, config, rule) for rule in rules],
        }

    # Select the smallest rule attaining at least 95% of the possible improvement
    # over exact zero on each development case. This stage never reads holdout weather.
    gains = []
    for result in trials.values():
        counts = [c["by_window"][3]["excess_and_runoff"] for c in result["trials"]]
        gains.append([count - counts[0] for count in counts])
    if not any(max(case) > 0 for case in gains):
        raise ValueError("No trial dry-gap rule improved coverage in development cases")
    chosen = next(i for i in range(1, len(rules)) if all(100 * case[i] >= 95 * max(case) for case in gains))
    weather, query_id, weather_query = read_weather(trino, holdout, config)
    extended = AssessmentRequest.model_validate({
        **raw, "warmup_start": holdout.start - timedelta(days=7),
    })
    more_weather, extended_query_id, extended_query = read_weather(trino, extended, config)
    return {
        "curve_number_snapshot": CN_SNAPSHOT, "basin_snapshot": BASIN_SNAPSHOT,
        "weather_snapshot": holdout.weather_snapshot_id, "cn_build_version": holdout.cn_build_version,
        "basin_query": sql, "basin_query_id": basin_result["query_id"], "basins": len(basins),
        "dry_gap_hours": config.dry_gap_hours, "initial_abstraction_ratio": config.initial_abstraction_ratio,
        "policy_selection": "smallest rule reaching 95% of the largest gain in complete CURRENT 3h rows per development interval",
        "selected_pilot_policy": rules[chosen].model_dump(), "development": trials,
        "holdout": {
            "request": holdout.model_dump(mode="json"), "query_id": query_id, "query": weather_query,
            "warmup": describe_warmup(basins, weather, holdout, config.dry_gap_hours),
            "candidate_basin_id": CANDIDATE_BASIN,
            "trials": [
                evaluate(basins, weather, holdout, config, rules[index], report_candidate=True)
                for index in (0, chosen)
            ],
        },
        "extended_warmup_diagnostic": {
            "request": extended.model_dump(mode="json"), "query_id": extended_query_id, "query": extended_query,
            "warmup": describe_warmup(basins, more_weather, extended, config.dry_gap_hours),
            "trial": evaluate(basins, more_weather, extended, config, rules[chosen], report_candidate=True),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = study(args.trino_url)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
