"""Replay archived basin rainfall through the Live worker in isolated Redis keys."""

import argparse
import json
import os
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from statistics import median, quantiles
from time import perf_counter, time
from uuid import uuid4

import httpx
import pyarrow.parquet as pq
from neo4j import GraphDatabase
from redis import Redis

from flashflood_data.catalog import sha256_file
from flashflood_data.live.gold_reference import load_gold_reference
from flashflood_data.live.grid_cache import trial_key
from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.live.threshold_worker import TrialWorker
from flashflood_data.pipelines.gold_basin_flood_assessment.live_pdir import plan_current
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
from flashflood_data.pipelines.gold_scs_cn_reference.models import HOUR, VIETNAM
from flashflood_data.serving.trino import TrinoReader
from flashflood_data.storage.atomic import atomic_target

START = datetime(2025, 7, 26, tzinfo=VIETNAM).astimezone(UTC)
END = START + 72 * HOUR
LATE_TARGET = START + 20 * HOUR


class ReplayCache:
    def __init__(self, redis):
        self.redis = redis
        self.prefix = f"pdir-demo:{uuid4().hex}:"
        self.clock = START

    def mget(self, keys):
        return self.redis.mget([self.prefix + key for key in keys])

    def eval(self, script, count, *args):
        keys, (expires, *payload) = args[:count], args[count:]
        expires = int(time() * 1000) + int(expires) - int(self.clock.timestamp() * 1000)
        return self.redis.eval(script, count, *(self.prefix + key for key in keys), str(expires), *payload)

    def clear(self):
        keys = list(self.redis.scan_iter(match=self.prefix + "*"))
        if keys:
            self.redis.delete(*keys)


def receipts(path, reference):
    metadata = json.loads(path.with_suffix(".json").read_text())
    if metadata["sha256"] != sha256_file(path):
        raise ValueError("Archived PDIR Parquet differs from its receipt")
    grouped = defaultdict(dict)
    source, product, grid = reference["profiles"]["rain_1h_mm"]
    for row in pq.read_table(path).to_pylist():
        end = row["window_end"]
        if ([row[key] for key in ("source_id", "source_product", "source_grid_version")] != [source, product, grid]
                or row["window_start"] != end - HOUR or row["basin_version"] != reference["basin_version"]
                or row["basin_id"] not in reference["thresholds"] or row["basin_id"] in grouped[end]):
            raise ValueError("Archived PDIR case differs from its pinned source profile")
        grouped[end][row["basin_id"]] = {"value_mm": row["value"], "coverage": row["valid_coverage_fraction"]}
    for end, basins in sorted(grouped.items()):
        if set(basins) != reference["thresholds"].keys():
            raise ValueError("Archived PDIR hour missing basin rows")
        clock = end + timedelta(minutes=5)
        yield end, {
            "source": source, "product": product, "source_grid_version": grid,
            "scope_id": reference["scope_id"], "basin_version": reference["basin_version"],
            "event_id": f"demo-{end:%Y%m%dT%H%M%SZ}", "object_id": metadata["sha256"],
            "available_at": clock.isoformat(), "detected_at": clock.isoformat(), "weight_snapshot_id": None,
            "windows": [{"variable": "precipitation", "window_end": end.isoformat(),
                         "window_start": (end - HOUR).isoformat(), "basins": basins}],
        }


def write_json(path, document):
    with atomic_target(path) as temporary:
        temporary.write_text(json.dumps(document, ensure_ascii=False, separators=(",", ":")) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-set-id", required=True)
    parser.add_argument("--parquet", type=Path, required=True)
    parser.add_argument("--labels", type=argparse.FileType("r", encoding="utf-8"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    runtime = build_runtime()
    ref = load_gold_reference(runtime, read_reference(runtime.root), args.reference_set_id)
    labels = json.load(args.labels)
    checkpoints = defaultdict(list)
    for row in labels["observations"]:
        if row["spatial_status"] == "candidate_basin" and row["evidence_role"] in {
            "water_arrival", "water_present", "water_over_road",
        }:
            for field in ("observed_from_local", "observed_to_local"):
                hour = datetime.fromisoformat(row[field]).astimezone(UTC).replace(minute=0, second=0)
                pair = row["basin_id"], row["id"]
                if pair not in checkpoints[hour]:
                    checkpoints[hour].append(pair)
    args.output.mkdir(parents=True, exist_ok=True)
    with httpx.Client(base_url="http://trino:8080", headers={"X-Trino-User": "floodlakekg"}) as client, \
            GraphDatabase.driver(os.environ["NEO4J_URI"], auth=("neo4j", os.environ["NEO4J_PASSWORD"])) as graph, \
            Redis(host="redis", db=15, decode_responses=True) as redis:
        worker = TrialWorker(ref, TrinoReader(client, query_timeout=12), graph)
        # All replay weather must come from the verified archive.
        worker._silver_rain = lambda *_: (None, [])
        cache = ReplayCache(redis)
        durations, results, labeled = [], Counter(), []
        gold_basin_count = 0
        late_seconds = None
        late = None
        try:
            for target, document in receipts(args.parquet, ref):
                if not START - 47 * HOUR <= target < END:
                    continue
                if target == LATE_TARGET - HOUR:
                    late = {**document, "event_id": document["event_id"] + "-late"}
                cache.clock = datetime.fromisoformat(document["available_at"])
                t0 = perf_counter()
                assert worker.process(cache, document, now=cache.clock) == "PUBLISHED"
                durations.append(perf_counter() - t0)
                current = json.loads(cache.mget([trial_key(ref["scope_id"])])[0])
                if target == LATE_TARGET:
                    assert late is not None
                    assert worker.process(cache, document, now=cache.clock) == "REPLAY"
                    cache.clock += timedelta(minutes=1)
                    late.update(available_at=cache.clock.isoformat(), detected_at=cache.clock.isoformat())
                    t0 = perf_counter()
                    assert worker.process(cache, late, now=cache.clock) == "PUBLISHED"
                    late_seconds = round(perf_counter() - t0, 3)
                    revised = json.loads(cache.mget([trial_key(ref["scope_id"])])[0])
                    assert current["target_time"] == revised["target_time"] and current["revision"] != revised["revision"]
                    # The same whole basin set can be accepted by the actual Gold publisher.
                    dry = {**revised, "published_at": revised["as_of_time"]}
                    plan, rows = plan_current(dry, ref, now=cache.clock)
                    (batch,) = AssessmentPublisher(runtime.catalog, runtime.policy).prepare(plan, rows)
                    gold_basin_count = len(batch.rows)
                    current = revised
                if target < START:
                    continue
                for row in current["basins"].values():
                    policy = row["rainfall_excess_policy"]
                    results[policy["priority_level"] or policy["policy_data_status"]] += 1
                for basin, observation in checkpoints[target]:
                    labeled.append({"basin": basin, "observation": observation,
                                    "local_time": target.astimezone(VIETNAM).isoformat(),
                                    **current["basins"][basin]["rainfall_excess_policy"]})
                write_json(args.output / f"{target:%Y%m%dT%H%M%SZ}.json", {
                    **current, "publication": "DEMO", "clock": "simulated_five_minutes_after_valid_time",
                })
            assert sum(results.values()) == 72 * len(ref["thresholds"])
            assert gold_basin_count == len(ref["thresholds"]) and worker.links
        finally:
            cache.clear()
    report = {
        "hour_count": 72, "basin_count": len(ref["thresholds"]), "counts": results, "labeled_checkpoints": labeled,
        "gold_plan_basin_count": gold_basin_count, "graph_version": worker.graph_version,
        "direct_edges": sum(map(len, worker.links.values())), "reference_set_id": ref["reference_set_id"],
        "worker_seconds_p50": round(median(durations), 3), "worker_seconds_p95": round(quantiles(durations, n=100)[94], 3),
        "late_recompute_seconds": late_seconds,
        "provider_latency": "unknown", "duplicate_and_late_hour_tests": "passed",
    }
    write_json(args.output / "report.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
