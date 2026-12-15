"""Materialize retrospective calibration windows from pinned Silver Weather."""

import argparse
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from flashflood_data.pipelines.gold_basin_flood_assessment.config import (
    CONFIG_PATH,
    QUALITY_PATH,
    DryGapPolicy,
    load_config,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest, digest
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import _profile
from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin
from flashflood_data.shared.quality import load_quality_policy
from tools.calibration.study_dry_gap import AUDIT_CONF, basin_sql, read_weather
from tools.smoke.flood_events_trino_review import query

HOUR = timedelta(hours=1)
YEARS = (2022, 2023, 2024, 2025)
DRY_GAP = DryGapPolicy(hourly_max_mm=0.20, total_max_mm=0.80)
SON_LA = ZoneInfo("Asia/Ho_Chi_Minh")
CN_MODE = "cn_ii"
SCHEMA = pa.schema([
    ("basin_id", pa.string()), ("target", pa.timestamp("us", tz="UTC")),
    ("excess_start", pa.timestamp("us", tz="UTC")),
    ("event_id", pa.string()), ("rainfall", pa.float64()),
    ("excess", pa.float64()), ("runoff", pa.float64()),
    ("excess_profile", pa.string()), ("runoff_profile", pa.string()),
])
SEASON_SCHEMA = SCHEMA.append(pa.field("window_hours", pa.int8())).append(pa.field("rain_profile", pa.string()))


@dataclass(frozen=True)
class ReplaySettings:
    config: dict
    configuration_id: str
    basin_version: str
    cn_build_version: str
    weather_snapshot: int
    as_of_time: str


@dataclass(frozen=True)
class PinnedReplaySettings(ReplaySettings):
    cn_mode: str


def setup(*, weather_snapshot=None):
    conf = json.loads(AUDIT_CONF.read_text())
    overrides = {
        "retrospective_dry_gap": DRY_GAP, "classification_thresholds_file": None,
    }
    # A pinned replay has no soil-moisture input, so use fixed CN-II directly.
    if weather_snapshot is not None:
        overrides["moisture_enabled"] = False
    config = load_config(CONFIG_PATH).model_copy(update=overrides)
    effective = config.for_assessment("retrospective")
    policy = load_quality_policy(QUALITY_PATH)
    settings = (
        effective, f"{config.algorithm_version}-{digest([effective, policy.policy_id])[:16]}",
        conf["basin_version"], conf["cn_build_version"],
        conf["weather_snapshot_id"] if weather_snapshot is None else weather_snapshot,
        conf["as_of_time"],
    )
    replay = ReplaySettings(*settings) if weather_snapshot is None else PinnedReplaySettings(*settings, CN_MODE)
    return config, replay


def _era5_profile(profile):
    return bool(profile) and all(
        source == "era5_land" and product == "reanalysis-era5-land" for source, product, _ in profile
    )


def _score_targets(basin, weather, targets, config, *, season_study=False):
    windows = (1, 3, 6) if season_study else (3,)
    for row in score_basin(
        basin, weather, targets, dry_gap_hours=config.dry_gap_hours,
        initial_abstraction_ratio=config.initial_abstraction_ratio, dry_gap_policy=DRY_GAP,
        window_hours=windows, moisture_enabled=config.moisture_enabled, include_threshold_profile=True,
    ):
        refs = row["source_refs"]
        rain_inputs = [item["rainfall"] for item in refs["hours"]]
        rain_profile = _profile(rain_inputs) if season_study else ()
        policy_window = row["window_hours"] == 3
        warm = refs.get("storm_warmup", [])
        excess_inputs = [*warm, *rain_inputs] if policy_window else ()
        excess = _profile(excess_inputs) if policy_window else ()
        runoff = _profile(item["runoff"] for item in refs["hours"]) if policy_window else ()
        eligible_excess_starts = [
            datetime.fromisoformat(item["window_start"]) for item in excess_inputs if item is not None
        ]
        output = {
            "basin_id": basin["basin_id"], "target": row["target_time"],
            "excess_start": min(eligible_excess_starts, default=None),
            "event_id": row["rain_event_id"], "rainfall": row["rainfall_mm"],
            "excess": row["excess_rainfall_mm"] if _era5_profile(excess) else None,
            "runoff": row["runoff_mm"] if _era5_profile(runoff) else None,
            "excess_profile": json.dumps(excess) if _era5_profile(excess) else None,
            "runoff_profile": json.dumps(runoff) if _era5_profile(runoff) else None,
        }
        if season_study:
            output.update(
                window_hours=row["window_hours"],
                rain_profile=json.dumps(rain_profile) if _era5_profile(rain_profile) else None,
            )
        yield output


def season_period(year):
    return tuple(datetime(year, month, 1, tzinfo=SON_LA).astimezone(UTC) for month in (6, 10))


def replay_year(trino, output, year, *, season_study=False, weather_snapshot=None):
    config, replay = setup(weather_snapshot=weather_snapshot)
    start, end = (
        season_period(year) if season_study
        else (datetime(year, 7, 1, tzinfo=UTC), datetime(year, 9, 1, tzinfo=UTC))
    )
    warmup = start - 7 * timedelta(days=1)
    stem = f"season-{year}" if season_study else str(year)
    parquet = output / f"{stem}.parquet"
    receipt = output / f"{stem}.json"
    if parquet.exists() and receipt.exists():
        previous = json.loads(receipt.read_text())
        if all(previous.get(key) == value for key, value in replay.__dict__.items() if key != "config"):
            return

    # Bounded AssessmentRequest for query slices. Scoring below carries state
    # through all target hours in both months, without a boundary at July/August.
    def request(first, scan_start):
        return AssessmentRequest(
            start=first, end=first + HOUR, warmup_start=scan_start, as_of_time=replay.as_of_time,
            basin_version=replay.basin_version, cn_build_version=replay.cn_build_version,
            weather_snapshot_id=replay.weather_snapshot,
        )

    snapshot_query = basin_sql(request(start, warmup), config)
    result = query(trino, snapshot_query)
    basins = sorted(result["rows"], key=lambda row: row["basin_id"])
    if len(basins) != 179 or len({row["basin_id"] for row in basins}) != len(basins):
        raise ValueError("Pinned scope must contain 179 unique basin IDs")
    batches = []
    weather = {}
    first = warmup + 3 * HOUR
    while first < end:
        last = min(first + timedelta(days=14), end)
        # The SQL selector uses an exclusive window end. Use an overlapping
        # read of the previous 3 hours and deduplicate by basin, variable, end.
        batch, query_id, sql = read_weather(
            trino, request(first, first - 3 * HOUR), config, interval_end=last,
        )
        batches.append({"query_id": query_id, "query": sql})
        for basin_id, records in batch.items():
            by_hour = weather.setdefault(basin_id, {})
            for row in records:
                key = (row["variable"], row["window_end"])
                if key in by_hour and by_hour[key] != row:
                    raise ValueError(f"Conflicting Silver values in overlapping replay batch: {basin_id} {key}")
                by_hour[key] = row
        first = last

    targets = tuple(start + i * HOUR for i in range((end - start) // HOUR))
    tmp = parquet.with_suffix(".part")
    schema = SEASON_SCHEMA if season_study else SCHEMA
    with pq.ParquetWriter(tmp, schema) as writer:
        for basin in basins:
            rows = _score_targets(
                basin, weather.get(basin["basin_id"], {}).values(), targets, config, season_study=season_study,
            )
            writer.write_table(pa.Table.from_pylist(list(rows), schema=schema))
    tmp.replace(parquet)
    row_count = len(basins) * len(targets) * (3 if season_study else 1)
    receipt.write_text(json.dumps({
        **replay.__dict__, "year": year, "period": [start.isoformat(), end.isoformat()],
        "warmup_start": warmup.isoformat(), "rows": row_count,
        "basin_query_id": result["query_id"], "basin_query": snapshot_query, "weather_queries": batches,
    }, indent=2) + "\n", encoding="utf-8")
    print(f"{stem}: {row_count} CURRENT rows, {len(batches)} reads", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--season-study", action="store_true")
    parser.add_argument("--weather-snapshot", type=int, help="Replay a pinned Weather snapshot with fixed CN-II")
    parser.add_argument("years", type=int, choices=YEARS, nargs="+")
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for year in args.years:
        replay_year(
            args.trino_url, args.output_dir, year, season_study=args.season_study,
            weather_snapshot=args.weather_snapshot,
        )


if __name__ == "__main__":
    main()
