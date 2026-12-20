"""Export the pinned dashboard results for a Historical Replay."""

import argparse
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

LOCAL = timezone(timedelta(hours=7))
GROUPS = ("PRIORITY_REVIEW", "MONITOR", "NOT_FLAGGED", "UNKNOWN")


def read(base, path, **params):
    query = "?" + urlencode(params) if params else ""
    with urlopen(f"{base.rstrip('/')}/api/v1/{path}{query}", timeout=75) as response:
        return json.load(response)


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def export(base, replay_id, basin, output):
    timeline = read(base, f"replays/{replay_id}/slots")
    trend = read(base, f"replays/{replay_id}/priority-trend")
    timeline_slots = timeline["slots"]
    if len(timeline_slots) != len(trend["slots"]) or trend["replay_run_id"] != replay_id:
        raise ValueError("Trend does not match the selected Replay")
    slots, signals = [], []
    for slot, aggregate in zip(timeline_slots, trend["slots"], strict=True):
        if (
            slot["slot_index"] != aggregate["slot_index"]
            or slot["slot_time"] != aggregate["slot_time"]
        ):
            raise ValueError("Trend returned a different slot")
        target = datetime.fromisoformat(slot["slot_time"])
        release_id = aggregate["release_id"]
        moment = {
            "utc": target.isoformat(),
            "local": target.astimezone(LOCAL).isoformat(),
            "data_status": slot["data_status"],
            "reason_codes": ",".join(slot["reason_codes"]),
            "release_id": release_id,
        }
        counts = aggregate["counts"] or {}
        slots.append(
            {
                **moment,
                "total_basins": sum(counts.values()) if counts else None,
                **{key.lower(): counts.get(key) for key in GROUPS},
                "complete_signal_count": aggregate["complete_signal_count"],
            }
        )
        weather = {}
        if release_id:
            detail = read(
                base,
                f"impact/basins/{basin}",
                release_id=release_id,
                target_time=target.isoformat(),
            )
            if (
                detail["release_id"] != release_id
                or datetime.fromisoformat(detail["target_time"]) != target
            ):
                raise ValueError("Basin detail returned a different release or target")
            weather = next((row for row in detail["assessments"] if row["window_hours"] == 3), {})
        sources = weather.get("weather_sources") or {}
        thresholds = weather.get("thresholds_mm") or {}
        signals.append(
            {
                **moment,
                "basin_id": basin,
                "window_hours": 3,
                "rainfall_mm": weather.get("rainfall_mm"),
                "excess_rainfall_mm": weather.get("excess_rainfall_mm"),
                "runoff_mm": weather.get("runoff_mm"),
                "rainfall_sources": json.dumps(sources.get("rainfall", [])),
                "runoff_sources": json.dumps(sources.get("runoff", [])),
                "excess_threshold_mm": thresholds.get("excess_rainfall_mm"),
                "runoff_threshold_mm": thresholds.get("runoff_mm"),
                "threshold_version": weather.get("threshold_version"),
                "assessment_status": weather.get("data_status"),
            }
        )
    output.mkdir(parents=True, exist_ok=True)
    write_csv(output / "slots.csv", slots)
    write_csv(output / "basin_signals.csv", signals)
    (output / "context.json").write_text(
        json.dumps({"api": base, "basin_id": basin, **timeline["run"]}, indent=2) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--api", default="http://127.0.0.1:8097")
    parser.add_argument("--replay-id", required=True)
    parser.add_argument("--basin-id", default="4121025390")
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    export(args.api, args.replay_id, args.basin_id, args.out)
