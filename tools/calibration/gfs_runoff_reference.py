"""Measure a pinned GFS SSRUN cohort and evaluate seasonal P95 candidates offline."""

import argparse
import csv
import json
from collections import defaultdict
from contextlib import ExitStack
from datetime import UTC, date, datetime, timedelta
from email.utils import parsedate_to_datetime
from hashlib import sha256
from itertools import pairwise
from math import fsum
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from flashflood_data.pipelines.gold_basin_flood_assessment.config import CONFIG_PATH, load_config
from flashflood_data.pipelines.gold_basin_flood_assessment.models import LIVE_DEADLINE
from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import (
    GFS_SURFACE,
    HOUR,
    index_gfs_cycles,
    select_gfs_window,
)
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.offline_weather_read import OfflineWeather
from tools.calibration.policy_a_signals import SON_LA, season_period
from tools.calibration.select_policy_a import REFERENCE_GATE, compute_quantile
from tools.smoke.flood_events_trino_review import literal, query

WINDOW = 3
WEEK = timedelta(days=7)
WINDOW_SCHEMA = pa.schema([
    ("basin_id", pa.string()), ("source_grid_version", pa.string()),
    ("target", pa.timestamp("us", tz="UTC")), ("value_mm", pa.float64()),
])


def iso_sql(stamp):
    return f"from_iso8601_timestamp({literal(stamp.isoformat())})"


def stamp(value):
    result = datetime.fromisoformat(value)
    if result.utcoffset() is None:
        raise ValueError("calibration timestamps must include a timezone")
    return result.astimezone(UTC)


def revision_key(row):
    return row["model_run_time"], row["source_revision"], row["source_grid_version"]


def archive_ready(rows, *, lead_count, delay):
    """The production ingest needs all leads and stages the cycle after its scheduled poll."""
    ready = {}
    expected = {str(lead) for lead in range(1, lead_count + 1)}
    for row in rows:
        selection = json.loads(row["selection_json"])
        if selection["options"]["forecast_hours"] != lead_count:
            continue
        indexes = json.loads(row["provider_metadata_json"]).get("archive_index_last_modified_by_lead", {})
        if set(indexes) != expected or not all(indexes.values()):
            continue
        cycle = stamp(row["model_run_time"])
        # The pinned archive supplies provider evidence. This projected time is never written to Silver.
        index_time = max(parsedate_to_datetime(value) for value in indexes.values())
        released = max(cycle + delay, index_time)
        key = cycle, selection["source_revision"], selection["source_grid_version"]
        ready[key] = max(released, ready.get(key, released))
    return ready


def read_weather(server, snapshot, basin_version, start, end):
    return query(server, f"""
        SELECT basin_id, source_cycle_id, source_revision, source_grid_version, business_key_hash,
               to_iso8601(at_timezone(model_run_time, 'UTC')) AS model_run_time,
               to_iso8601(at_timezone(window_end, 'UTC')) AS window_end,
               to_iso8601(at_timezone(available_at, 'UTC')) AS available_at,
               value, valid_coverage_fraction
        FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {snapshot}
        WHERE (source_id, source_product) = ROW({literal(GFS_SURFACE[0])}, {literal(GFS_SURFACE[1])})
          AND basin_version = {literal(basin_version)} AND variable = 'surface_runoff'
          AND unit = 'mm' AND vertical_level = 'surface' AND value_kind = 'interval_sum'
          AND model_run_time <= window_start AND source_revision >= 0
          AND window_end = valid_time AND window_start = date_trunc('hour', window_start)
          AND date_add('hour', 1, window_start) = window_end
          AND window_end >= {iso_sql(start - (WINDOW - 1) * HOUR)} AND window_end < {iso_sql(end)}
    """)


def read_storms(path):
    if path is None:
        return ()
    with path.open(encoding="utf-8", newline="") as handle:
        storms = [(stamp(row["start"]), stamp(row["end"]), row["event_id"].strip())
                  for row in csv.DictReader(handle)]
    storms.sort()
    if (any(start >= end or not name for start, end, name in storms)
            or any(left[1] > right[0] for left, right in pairwise(storms))):
        raise ValueError("storm evidence must contain named non-overlapping time intervals")
    return storms


def collect(server, args, basin_ids, periods, minimum, storms, projected=None, *,
            offline=None, delay=None, window_writer=None):
    samples = defaultdict(list)
    run = {"query_ids": [], "read_rows": 0, "cycles": set(), "expected_hours_per_basin": 0}
    season_hours = defaultdict(int)
    basin_ids = set(basin_ids)
    for start, end in periods:
        while start < end:
            stop = min(start + WEEK, end)
            selected_windows = []
            if offline:
                rows = offline.read(start - (WINDOW - 1) * HOUR, stop)
            else:
                batch = read_weather(server, args.weather_snapshot, args.basin_version, start, stop)
                run["query_ids"].append(batch["query_id"])
                rows = batch["rows"]
            run["read_rows"] += len(rows)
            by_hour = defaultdict(list)
            for row in rows:
                if row["basin_id"] not in basin_ids:
                    continue
                if not offline:
                    for field in ("model_run_time", "window_end", "available_at"):
                        row[field] = stamp(row[field])
                run["cycles"].add(row["model_run_time"].isoformat())
                if projected is not None:
                    ready = projected.get(revision_key(row))
                    archive_index = row.get("archive_index_latest_at")
                    if archive_index is not None:
                        ready = max(row["model_run_time"] + delay, archive_index) + timedelta(
                            minutes=args.processing_minutes
                        )
                    if ready is None:
                        continue
                    row["available_at"] = ready
                by_hour[row["window_end"]].append(row)
            hours = (stop - start) // HOUR
            run["expected_hours_per_basin"] += hours
            for index in range(hours):
                target = start + index * HOUR
                season_year = target.astimezone(SON_LA).year
                season_hours[season_year] += 1
                candidates = defaultdict(list)
                for offset in range(WINDOW):
                    for row in by_hour[target - offset * HOUR]:
                        if row["available_at"] <= target + LIVE_DEADLINE:
                            candidates[row["basin_id"]].append(row)
                event = next((name for begin, end_at, name in storms if begin <= target < end_at), None)
                for basin_id, rows in candidates.items():
                    chosen = select_gfs_window(index_gfs_cycles(rows, minimum), target, WINDOW)
                    if chosen:
                        value = fsum(row["value"] for row in chosen)
                        grid = chosen[0]["source_grid_version"]
                        samples[basin_id, grid].append((value, event if value > 0 else None, season_year))
                        if window_writer is not None:
                            selected_windows.append({
                                "basin_id": basin_id, "source_grid_version": grid,
                                "target": target, "value_mm": value,
                            })
            if selected_windows:
                window_writer.write_table(pa.Table.from_pylist(selected_windows, schema=WINDOW_SCHEMA))
            start = stop
    return samples, {**run, "cycles": sorted(run["cycles"]), "expected_hours_by_year": dict(season_hours)}


def compare(samples, fit_run, held_out, held_out_run):
    output = []
    for (basin, grid), values in sorted(samples.items()):
        data = pd.DataFrame(values, columns=["value", "event_id", "year"])
        result = compute_quantile(data, expected=fit_run["expected_hours_per_basin"], quantile=0.95, gate=REFERENCE_GATE)
        per_year = data.groupby("year")["value"]
        seasonal_values = per_year.quantile(0.95)
        seasonal_counts = per_year.size().to_dict()
        annual_coverage = {
            year: seasonal_counts.get(year, 0) / expected
            for year, expected in fit_run["expected_hours_by_year"].items()
        }
        stable = (
            len(seasonal_values) >= 2 and 0 < seasonal_values.min()
            and seasonal_values.max() <= 2 * seasonal_values.min()
            and min(annual_coverage.values()) >= REFERENCE_GATE.minimum_coverage_fraction
        )
        candidate = result.pop("eligible") and stable and held_out_run is not None
        checks = held_out.get((basin, grid), ())
        count = len(checks)
        expected = held_out_run["expected_hours_per_basin"] if held_out_run else 0
        coverage = count / expected if expected else None
        episodes = {event for _, event, _ in checks if event is not None}
        comparable = candidate and coverage >= REFERENCE_GATE.minimum_coverage_fraction and bool(episodes)
        exceed = [event for value, event, _ in checks if value >= result["value_mm"]] if comparable else []
        output.append({
            "basin_id": basin, "source_grid_version": grid, **result,
            "annual_p95_mm": seasonal_values.to_dict(), "stable_across_fit_seasons": bool(stable),
            "annual_coverage": annual_coverage,
            "p95_candidate_mm": result["value_mm"] if comparable else None,
            "held_out_count": count, "held_out_coverage": coverage,
            "held_out_positive_storms": len(episodes),
            "held_out_exceedances": len(exceed) if comparable else None,
            "held_out_flagged_storms": len({event for event in exceed if event is not None}) if comparable else None,
        })
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino", default="http://127.0.0.1:8083")
    parser.add_argument("--weather-snapshot", required=True, type=int)
    parser.add_argument("--offline-weather", type=Path, help="Read verified local GFS Parquet pinned to this snapshot")
    parser.add_argument("--basin-snapshot", required=True, type=int)
    parser.add_argument("--basin-version", required=True)
    spans = parser.add_mutually_exclusive_group(required=True)
    spans.add_argument("--inspect-utc-day", type=date.fromisoformat)
    spans.add_argument("--fit-year", type=int, action="append")
    spans.add_argument("--event-start", type=datetime.fromisoformat)
    parser.add_argument("--event-end", type=datetime.fromisoformat)
    parser.add_argument("--holdout-year", type=int)
    parser.add_argument("--storms", type=Path)
    parser.add_argument("--coverage-only", action="store_true",
                        help="Measure as-of coverage without qualifying thresholds from storm evidence")
    parser.add_argument("--window-output", type=Path, help="Also persist the exact selected three-hour windows")
    parser.add_argument("--source-objects-snapshot", type=int, help="Enable simulated archive readiness")
    parser.add_argument("--processing-minutes", type=int, default=0)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.processing_minutes < 0 or args.processing_minutes and not (args.source_objects_snapshot or args.offline_weather):
        parser.error("a simulated processing delay requires archive evidence and a nonnegative delay")
    if args.coverage_only and args.storms:
        parser.error("coverage-only screening does not take storm evidence")
    if args.event_end is not None and args.event_start is None:
        parser.error("--event-end requires --event-start")
    if args.fit_year:
        years = sorted(set(args.fit_year))
        if (len(years) < 2 or not args.holdout_year or args.holdout_year <= years[-1]
                or (not args.storms and not args.coverage_only)):
            parser.error("seasonal comparison requires at least two fit seasons, a later holdout year "
                         "and either independent storm evidence or --coverage-only")
        periods = [season_period(year) for year in years]
        holdout = [season_period(args.holdout_year)]
    elif args.event_start is not None:
        bounds = (args.event_start, args.event_end)
        if any(value is None or value.utcoffset() is None or value.minute or value.second or value.microsecond
               for value in bounds) or args.event_start >= args.event_end:
            parser.error("provide increasing timezone-aware hour-aligned event bounds")
        periods, holdout = [tuple(value.astimezone(UTC) for value in bounds)], []
    else:
        start = datetime.combine(args.inspect_utc_day, datetime.min.time(), tzinfo=UTC)
        periods, holdout = [(start, start + timedelta(days=1))], []

    basins = query(args.trino, f"""
        SELECT DISTINCT basin_id FROM lakehouse.silver.dim_basin FOR VERSION AS OF {args.basin_snapshot}
        WHERE basin_version = {literal(args.basin_version)} AND hydrobasins_level = 12
    """)
    basin_ids = [row["basin_id"] for row in basins["rows"]]
    if not basin_ids:
        raise ValueError("the pinned basin version has no level-12 study basins")
    source_query_id = projected = delay = None
    offline = OfflineWeather(
        args.offline_weather, GFS_SURFACE[0], args.basin_version, args.weather_snapshot,
    ) if args.offline_weather else None
    if args.source_objects_snapshot or offline:
        stream, = load_weather_config(Path("config/pipelines/weather/gfs_surface.yaml")).streams
        delay = timedelta(minutes=stream.availability_lag_minutes + 20)
        projected = {}
    if args.source_objects_snapshot:
        archive = query(args.trino, f"""
            SELECT model_run_time, selection_json, provider_metadata_json
            FROM lakehouse.meta.source_objects FOR VERSION AS OF {args.source_objects_snapshot}
            WHERE source_id = {literal(GFS_SURFACE[0])} AND product = {literal(GFS_SURFACE[1])}
        """)
        projected = archive_ready(archive["rows"], lead_count=stream.options["forecast_hours"],
                                  delay=delay)
        projected = {key: ready + timedelta(minutes=args.processing_minutes) for key, ready in projected.items()}
        source_query_id = archive["query_id"]

    storms = read_storms(args.storms)
    minimum = load_config(CONFIG_PATH).minimum_weather_coverage
    with ExitStack() as stack:
        writer = None
        if args.window_output:
            path = stack.enter_context(atomic_target(args.window_output))
            writer = stack.enter_context(pq.ParquetWriter(path, WINDOW_SCHEMA))
        samples, evidence = collect(args.trino, args, basin_ids, periods, minimum, storms, projected,
                                    offline=offline, delay=delay, window_writer=writer)
        test, test_evidence = collect(
            args.trino, args, basin_ids, holdout, minimum, storms, projected,
            offline=offline, delay=delay, window_writer=writer,
        ) if holdout else ({}, None)
    comparisons = compare(samples, evidence, test, test_evidence)
    report = {
        "source": GFS_SURFACE, "window_hours": WINDOW, "quantile": 0.95,
        "purpose": "coverage_screening" if args.coverage_only else "threshold_screening",
        "fit_periods": [[start.isoformat(), end.isoformat()] for start, end in periods],
        "holdout_periods": [[start.isoformat(), end.isoformat()] for start, end in holdout],
        "cutoff_minutes": LIVE_DEADLINE // timedelta(minutes=1),
        "simulated_processing_minutes": args.processing_minutes if projected is not None else None,
        "clock": "simulated_archive_index" if projected is not None else "recorded_raw_receipt",
        "weather_snapshot": args.weather_snapshot, "basin_snapshot": args.basin_snapshot,
        "source_objects_snapshot": args.source_objects_snapshot, "basin_version": args.basin_version,
        "offline_weather_checksums": offline.checksums if offline else None,
        "basin_query_id": basins["query_id"], "source_objects_query_id": source_query_id,
        "storm_evidence_sha256": sha256(args.storms.read_bytes()).hexdigest() if args.storms else None,
        "minimum_basin_coverage": minimum, "basin_count": len(basin_ids),
        "fit": evidence, "held_out": test_evidence,
        "sample_count": sum(item["sample_count"] for item in comparisons),
        "candidate_count": sum(item["p95_candidate_mm"] is not None for item in comparisons),
        "basin_results": comparisons,
    }
    with atomic_target(args.output) as temporary:
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
