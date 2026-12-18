"""Materialize fixed CN-II and rainfall signals for an offline Live reference study."""

import argparse
import json
from datetime import UTC, datetime, timedelta
from math import fsum
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from flashflood_data.catalog import sha256_file
from flashflood_data.pipelines.gold_basin_flood_assessment.config import CONFIG_PATH, load_config
from flashflood_data.pipelines.gold_basin_flood_assessment.models import WARMUP_HOURS
from flashflood_data.pipelines.gold_basin_flood_assessment.storm import trace_storm
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.offline_weather_read import OfflineWeather
from tools.calibration.pdir_rain_coverage import COLUMNS, HOUR, WINDOWS, valid_rain_records
from tools.calibration.policy_a_signals import season_period
from tools.calibration.study_dry_gap import BASIN_SNAPSHOT, CN_SNAPSHOT, basin_sql
from tools.smoke.flood_events_trino_review import query

POLICY_WINDOW = 3
WARMUP = timedelta(hours=WARMUP_HOURS)
SCHEMA = pa.schema([
    ("basin_id", pa.string()), ("source_grid_version", pa.string()),
    ("target", pa.timestamp("us", tz="UTC")), ("event_id", pa.string()),
    ("rain_1h_mm", pa.float64()), ("rain_3h_mm", pa.float64()), ("rain_6h_mm", pa.float64()),
    ("excess_3h_mm", pa.float64()),
])


def basin_signals(basin, grid, rain, hours, season_hours, config):
    trace_hours = hours.to_pydatetime()
    trace = trace_storm(
        trace_hours, rain, basin_id=basin["basin_id"], basin_version=basin["basin_version"],
        cn_evidence={
            "cn_ii": basin["cn_ii"], "cn_build_version": basin["cn_build_version"],
            "coverage_fraction": basin["cn_coverage_fraction"], "quality_status": basin["cn_quality_status"],
        },
        dry_gap_hours=config.dry_gap_hours, initial_abstraction_ratio=config.initial_abstraction_ratio,
    )
    amount = pd.Series({t: row["value"] for t, row in rain.items()}, dtype="float64").reindex(hours)
    rainfall = {f"rain_{width}h_mm": amount.rolling(width).sum().loc[season_hours] for width in WINDOWS}
    event_ids = []
    excess_values = []
    ordered = list(trace.values())
    for index in hours.get_indexer(season_hours):
        states = ordered[index + 1 - POLICY_WINDOW:index + 1]
        # Gold starts its scan at this window_start. An hourly window ending
        # on that boundary is outside the scan, including evidence of dryness.
        earliest_end = trace_hours[index] - WARMUP
        has_history = all(
            state.evidence_since is not None and state.evidence_since > earliest_end for state in states
        )
        excess = [state.excess_mm for state in states]
        event_ids.append(next((state.rain_event_id for state in reversed(states) if state.rain_event_id), None))
        excess_values.append(fsum(excess) if has_history and None not in excess else None)
    return pd.DataFrame({
        "basin_id": basin["basin_id"], "source_grid_version": grid, "target": season_hours,
        "event_id": event_ids, **{key: series.to_numpy() for key, series in rainfall.items()},
        "excess_3h_mm": excess_values,
    }, columns=SCHEMA.names)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino", default="http://127.0.0.1:8083")
    parser.add_argument("--offline-weather", required=True, type=Path)
    parser.add_argument("--basin-version", required=True)
    parser.add_argument("--cn-build-version", required=True)
    periods_cli = parser.add_mutually_exclusive_group(required=True)
    periods_cli.add_argument("--year", type=int, action="append")
    periods_cli.add_argument("--event-start", type=datetime.fromisoformat)
    parser.add_argument("--event-end", type=datetime.fromisoformat)
    parser.add_argument("--dry-gap-hours", type=int, help="Override the Gold dry gap for an offline experiment")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if args.year:
        if args.event_end is not None:
            parser.error("--event-end requires --event-start")
        periods = {str(year): season_period(year) for year in sorted(set(args.year))}
    else:
        bounds = (args.event_start, args.event_end)
        if any(value is None or value.utcoffset() is None or value.minute or value.second or value.microsecond
               for value in bounds) or args.event_start >= args.event_end:
            parser.error("provide increasing timezone-aware hour-aligned event bounds")
        periods = {"event": tuple(value.astimezone(UTC) for value in bounds)}
    config = load_config(CONFIG_PATH)
    if args.dry_gap_hours is not None:
        config = type(config).model_validate({**config.model_dump(), "dry_gap_hours": args.dry_gap_hours})
    pins = SimpleNamespace(basin_version=args.basin_version, cn_build_version=args.cn_build_version)
    weather_snapshot = json.loads((args.offline_weather / "campaign.json").read_text())["silver_snapshot"]
    offline = OfflineWeather(args.offline_weather, "pdir_now", pins.basin_version, weather_snapshot)
    result = query(args.trino, basin_sql(pins, config))
    basins = {row["basin_id"]: row for row in result["rows"]}
    if not basins or len(basins) != len(result["rows"]):
        raise ValueError("pinned Curve Number query returned empty or duplicate basins")

    with atomic_target(args.output) as temporary, pq.ParquetWriter(temporary, SCHEMA) as writer:
        for period, (start, end) in periods.items():
            hours = pd.date_range(start - WARMUP_HOURS * HOUR, end, freq="h", inclusive="left")
            frame = offline.read_table(hours[0], end, columns=list(COLUMNS)).to_pandas()
            valid = valid_rain_records(frame, hours, basins, config.minimum_weather_coverage)
            grids = valid["source_grid_version"].unique()
            if len(grids) != 1:
                raise ValueError(f"PDIR period {period} must contain one stable grid profile")
            season_hours = hours[hours >= start]
            groups = dict(iter(valid.groupby("basin_id")))
            for basin_id, basin in sorted(basins.items()):
                rain = {
                    row.window_end: {
                        "source_id": "pdir_now", "value": row.value, "window_end": row.window_end.isoformat(),
                    }
                    for row in groups.get(basin_id, valid.iloc[:0]).itertuples(index=False)
                }
                output = basin_signals(basin, grids[0], rain, hours, season_hours, config)
                writer.write_table(pa.Table.from_pandas(output, schema=SCHEMA, preserve_index=False))
            print(f"PDIR {period}: {len(season_hours)} target hours × {len(basins)} basins", flush=True)

    receipt = {
        "clock": "archive_valid_time_only", "operational_algorithm": config.operational_algorithm_version,
        "basin_version": pins.basin_version, "basin_snapshot": BASIN_SNAPSHOT, "cn_snapshot": CN_SNAPSHOT,
        "cn_build_version": pins.cn_build_version, "cn_mode": "fixed_cn_ii",
        "basin_query_id": result["query_id"], "basin_count": len(basins),
        "basins_with_cn": sum(row["cn_ii"] is not None for row in basins.values()),
        "weather_snapshot": weather_snapshot, "warmup_hours": WARMUP_HOURS, "dry_gap_hours": config.dry_gap_hours,
        "initial_abstraction_ratio": config.initial_abstraction_ratio,
        "minimum_weather_coverage": config.minimum_weather_coverage,
        "minimum_cn_coverage": config.minimum_cn_coverage, "years": sorted(set(args.year or [])),
        "periods": [[bound.isoformat() for bound in period] for period in periods.values()],
        "offline_weather_checksums": offline.checksums, "signal_sha256": sha256_file(args.output),
    }
    with atomic_target(args.output.with_suffix(".json")) as temporary:
        temporary.write_text(json.dumps(receipt, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
