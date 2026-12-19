"""Replay frozen calculations, check release keys and summarize observed timings."""

import argparse
import json
import sys
from datetime import datetime
from math import ceil
from pathlib import Path
from statistics import median

from pyiceberg.expressions import In

from flashflood_data.live.simulation import (
    digest,
    get_frame,
    gold_frame,
    recompute_gold_frame,
    sim_key,
)
from flashflood_data.shared.gold_impact_tables import GOLD_IMPACT_KEYS, IMPACT_TABLES

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.calibration.cleanup_live_simulation import inventory, rows, validate_id


def verify(db, catalog, sid):
    report = inventory(catalog, sid)
    state = json.loads(db.get(sim_key(sid, "state")) or "{}")
    timings = []
    elapsed = []
    for seq in range(1, state.get("sequence", 0) + 1):
        result = get_frame(db, sid, seq)
        frozen = gold_frame(db, sid, seq, result["revision"])
        if result["basins"] != frozen["basins"] or result["basins"] != recompute_gold_frame(frozen):
            raise ValueError(f"frame {seq} differs from frozen evidence")
        timing = {k: frozen.get(k) for k in ("sequence", "revision", "target_time", "emitted_at",
                                             "received_at", "published_at", "graph_version")}
        timing["redis_committed_at"] = db.hget(sim_key(sid, "committed"), result["revision"])
        if timing["emitted_at"] and timing["redis_committed_at"]:
            duration = datetime.fromisoformat(timing["redis_committed_at"]) - datetime.fromisoformat(timing["emitted_at"])
            elapsed.append(duration.total_seconds())
        timings.append(timing)
    if report["assessment_rows"] and report["assessment_rows"] != 179 * len(report["assessment_sets"]):
        raise ValueError("partial or duplicate simulation assessment")
    report.update(frame_count=len(timings), frames=timings, kafka_to_redis_seconds={
        "samples": len(elapsed), "median": median(elapsed) if elapsed else None,
        "p95": sorted(elapsed)[ceil(0.95 * len(elapsed)) - 1] if elapsed else None,
    })
    if report["published"]:
        for table in IMPACT_TABLES:
            fields = GOLD_IMPACT_KEYS[table]
            records = rows(catalog, table, fields, In("release_id", list(report["published"])))
            keys = sorted(tuple(str(r[k]) for k in fields) for r in records)
            if len(keys) != len(set(keys)):
                raise ValueError(f"duplicate key in {table}")
            report[".".join(table)] = {"rows": len(keys), "key_sha256": digest(keys)}
    return report


def main():
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import simulation_redis

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("simulation_id", type=validate_id)
    args = parser.parse_args()
    with simulation_redis() as db:
        print(json.dumps(verify(db, build_runtime().catalog, args.simulation_id), indent=2, default=str))


if __name__ == "__main__":
    main()
