"""Measure PDIR-Now window coverage and exploratory P99 by valid time."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from flashflood_data.pipelines.gold_basin_flood_assessment.config import CONFIG_PATH, load_config
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.offline_weather_read import OfflineWeather
from tools.calibration.policy_a_signals import season_period
from tools.smoke.flood_events_trino_review import literal, query

HOUR = pd.Timedelta(hours=1)
WINDOWS = (1, 3, 6)
COLUMNS = (
    "basin_id", "source_grid_version", "window_start", "window_end", "value",
    "valid_coverage_fraction", "source_id", "source_product", "variable", "vertical_level",
    "unit", "value_kind",
)


def valid_rain_records(frame, read_hours, basins, minimum):
    rain = frame.loc[
        frame["source_id"].eq("pdir_now")
        & frame["source_product"].eq("pdir_now_hourly")
        & frame["variable"].eq("precipitation")
        & frame["vertical_level"].eq("surface")
        & frame["unit"].eq("mm")
        & frame["value_kind"].eq("interval_sum")
        & frame["basin_id"].isin(basins)
        & frame["window_end"].isin(read_hours)
        & (frame["window_end"] - frame["window_start"]).eq(HOUR)
        & frame["source_grid_version"].notna()
    ]
    if rain.duplicated(["basin_id", "window_end"]).any():
        raise ValueError("Offline PDIR contains multiple records for a basin and hour")
    return rain.loc[
        np.isfinite(rain["value"])
        & rain["value"].ge(0)
        & rain["valid_coverage_fraction"].between(minimum, 1)
    ]


def scan_season(frame, start, end, basins, minimum):
    hours = pd.date_range(start, end, inclusive="left", freq="h")
    read_hours = pd.date_range(start - (max(WINDOWS) - 1) * HOUR, end, inclusive="left", freq="h")
    rain = valid_rain_records(frame, read_hours, basins, minimum)
    result = []
    for grid, records in rain.groupby("source_grid_version", sort=True):
        hourly = records.pivot(index="window_end", columns="basin_id", values="value")
        hourly = hourly.reindex(index=read_hours, columns=basins)
        for width in WINDOWS:
            amounts = hourly.rolling(width, min_periods=width).sum().loc[hours]
            counts = amounts.count()
            quantiles = amounts.quantile(0.99)
            result.extend(
                {
                    "basin_id": basin,
                    "source_grid_version": grid,
                    "window_hours": width,
                    "valid_windows": int(counts[basin]),
                    "coverage": int(counts[basin]) / len(hours),
                    "exploratory_p99_mm": float(quantiles[basin]) if counts[basin] else None,
                }
                for basin in basins
            )
    return {"expected_hours_per_basin": len(hours), "basin_results": result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino", default="http://127.0.0.1:8083")
    parser.add_argument("--offline-weather", required=True, type=Path)
    parser.add_argument("--weather-snapshot", required=True, type=int)
    parser.add_argument("--basin-snapshot", required=True, type=int)
    parser.add_argument("--basin-version", required=True)
    parser.add_argument("--fit-year", required=True, type=int, action="append")
    parser.add_argument("--holdout-year", required=True, type=int)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    years = sorted(set(args.fit_year))
    if len(years) < 2 or args.holdout_year <= years[-1]:
        parser.error("provide at least two fit years followed by a later holdout year")

    basins = query(args.trino, f"""
        SELECT DISTINCT basin_id FROM lakehouse.silver.dim_basin FOR VERSION AS OF {args.basin_snapshot}
        WHERE basin_version = {literal(args.basin_version)} AND hydrobasins_level = 12
        ORDER BY basin_id
    """)
    basin_ids = [row["basin_id"] for row in basins["rows"]]
    if not basin_ids:
        raise ValueError("the pinned basin version has no level-12 study basins")
    offline = OfflineWeather(args.offline_weather, "pdir_now", args.basin_version, args.weather_snapshot)
    minimum = load_config(CONFIG_PATH).minimum_weather_coverage
    seasons = {}
    for year in [*years, args.holdout_year]:
        start, end = season_period(year)
        frame = offline.read_table(start - (max(WINDOWS) - 1) * HOUR, end, columns=list(COLUMNS)).to_pandas()
        seasons[year] = {
            "role": "holdout" if year == args.holdout_year else "fit",
            "start": start.isoformat(),
            "end": end.isoformat(),
            **scan_season(frame, start, end, basin_ids, minimum),
        }
    report = {
        "source": "pdir_now",
        "purpose": "coverage_screening",
        "clock": "archive_valid_time_only",
        "weather_snapshot": args.weather_snapshot,
        "basin_snapshot": args.basin_snapshot,
        "basin_version": args.basin_version,
        "basin_query_id": basins["query_id"],
        "basin_count": len(basin_ids),
        "minimum_basin_coverage": minimum,
        "offline_weather_checksums": offline.checksums,
        "seasons": seasons,
    }
    with atomic_target(args.output) as temporary:
        temporary.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
