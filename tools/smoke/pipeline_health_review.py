"""Emit a read-only operations report for Weather ingest, Silver and Gold."""

import argparse
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import httpx
from pyarrow import fs

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.live.grid_cache import SOURCES, latest_key
from flashflood_data.live.grid_receipts import TOPIC
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.serving.trino import TrinoReader
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def timestamp(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("The observation cutoff requires a timezone")
    return parsed.astimezone(UTC)


def source_status(windows, attempts, now):
    """Return findings that the available measurements are sufficient to establish."""
    findings = []
    for window in windows:
        if window["bronze_window_end"] is not None and window["silver_window_end"] is None:
            findings.append({"severity": "P1", "code": "bronze_without_silver_in_period",
                             "source_id": window["source_id"], "product": window["product"]})
        if window["silver_rows"] and not window["silver_valid_rows"]:
            findings.append({"severity": "P1", "code": "silver_contains_no_valid_values",
                             "source_id": window["source_id"], "product": window["product"],
                             "variable": window["variable"]})
    for row in attempts:
        failed, succeeded = row["latest_error"], row["latest_success"]
        if failed is not None and (succeeded is None or failed > succeeded):
            findings.append({"severity": "P1", "code": "source_error_after_last_success",
                             "source_id": row["source_id"], "latest_error_epoch": failed,
                             "age_seconds": round(now.timestamp()-failed)})
    return findings


def inspect(reader, now):
    start = f"from_unixtime({int((now - timedelta(days=2)).timestamp())})"
    end = f"from_unixtime({int(now.timestamp())})"
    windows = reader.query(f"""
      WITH b AS (
        SELECT source_id, source_product, variable, vertical_level, spatial_scope_id,
               max(window_end) bronze_window_end, max(model_run_time) bronze_cycle, count(*) bronze_slices
        FROM lakehouse.bronze.weather_raster_slice
        WHERE valid_time >= {start} AND valid_time < {end}
        GROUP BY 1,2,3,4,5
      ), bs AS (
        SELECT source_id, source_product, variable, vertical_level,
               array_agg(spatial_scope_id ORDER BY spatial_scope_id) bronze_scopes,
               max(bronze_window_end) bronze_window_end, max(bronze_cycle) bronze_cycle,
               sum(bronze_slices) bronze_slices
        FROM b GROUP BY 1,2,3,4
      ), s AS (
        SELECT source_id, source_product, variable, vertical_level,
               max(window_end) silver_window_end, max(model_run_time) silver_cycle,
               max(window_end) FILTER (WHERE value IS NOT NULL AND is_finite(value)) silver_valid_window_end,
               count(*) silver_rows,
               count_if(value IS NOT NULL AND is_finite(value)) silver_valid_rows,
               avg(valid_coverage_fraction) silver_mean_coverage
        FROM lakehouse.silver.basin_weather_value
        WHERE valid_time >= {start} AND valid_time < {end}
        GROUP BY 1,2,3,4
      )
      SELECT coalesce(bs.source_id,s.source_id) source_id,
             coalesce(bs.source_product,s.source_product) product,
             coalesce(bs.variable,s.variable) variable,
             coalesce(bs.vertical_level,s.vertical_level) vertical_level,
             bronze_scopes, bronze_window_end, bronze_cycle, bronze_slices,
             silver_window_end, silver_valid_window_end, silver_cycle,
             coalesce(silver_rows,0) silver_rows, coalesce(silver_valid_rows,0) silver_valid_rows,
             silver_mean_coverage
      FROM bs FULL OUTER JOIN s ON (bs.source_id,bs.source_product,bs.variable,bs.vertical_level)
          = (s.source_id,s.source_product,s.variable,s.vertical_level)
      ORDER BY 1,2,3,4
    """, max_rows=700)
    attempts = reader.query(f"""
      SELECT source_id, count(*) attempts, count_if(attempt_no > 1) retries,
             count_if(status='failed') failed, count_if(http_status IN (401,403,429)) provider_denied,
             count_if(strpos(lower(coalesce(error_code,'')), 'timeout') > 0) timeouts,
             to_unixtime(max(coalesce(ended_at,started_at)) FILTER (WHERE status='failed')) latest_error,
             to_unixtime(max(coalesce(ended_at,started_at)) FILTER (WHERE status='succeeded')) latest_success
      FROM lakehouse.meta.ingest_attempts WHERE started_at >= {start} AND started_at < {end}
      GROUP BY 1 ORDER BY 1
    """, max_rows=200)
    watermarks = reader.query("""SELECT source_id,product,stream_id,spatial_scope_id,cursor_time,
      last_safe_end,last_run_id,status,updated_at FROM lakehouse.meta.ingest_watermarks ORDER BY 1,2,3,4
    """, max_rows=500)
    rejection = reader.query(f"""
      SELECT layer, target_dataset_id, scope, count(*) rejected FROM (
        SELECT layer,target_dataset_id,'object' AS scope FROM lakehouse.quarantine.rejected_objects
        WHERE rejected_at >= {start} AND rejected_at < {end}
        UNION ALL
        SELECT layer,target_dataset_id,'row' AS scope FROM lakehouse.quarantine.rejected_rows
        WHERE rejected_at >= {start} AND rejected_at < {end}
      ) GROUP BY 1,2,3 ORDER BY 1,2,3
    """, max_rows=500)
    releases = reader.query("""
      SELECT release_id, scope_id, run_mode, product_view, graph_version, published_at, freshness_deadline,
             array_max(target_times) latest_target
      FROM (SELECT *, row_number() OVER(PARTITION BY scope_id,run_mode,product_view
                  ORDER BY array_max(target_times) DESC, generation DESC, published_at DESC) rank
            FROM lakehouse.meta.risk_release_manifest WHERE status='PUBLISHED' AND simulation_id IS NULL)
      WHERE rank = 1 ORDER BY 1
    """, max_rows=500)
    running = reader.query("""SELECT pipeline_run_id,orchestrator_run_id,job_name,started_at
      FROM lakehouse.meta.pipeline_runs WHERE status='running' ORDER BY started_at
    """, max_rows=500)
    return {"cutoff_utc": now.isoformat(), "lookback_hours": 48, "windows": windows, "attempts": attempts,
            "watermarks": watermarks, "quarantine": rejection, "releases": releases, "open_audits": running,
            "findings": source_status(windows, attempts, now)}


def inspect_pending(store, now):
    queue_root = "staging/weather/bronze-changes/v1"
    paths = [f"{queue_root}/pending", f"{queue_root}/direct-backfill/pending"]
    result = []
    for path in paths:
        try:
            listing = store.filesystem.get_file_info(fs.FileSelector(path, allow_not_found=True))
        except OSError:
            result.append({"path": path, "status": "unavailable", "pointers": None})
            continue
        pointers = [item for item in listing if item.type == fs.FileType.File and item.path.endswith(".json")]
        oldest = min((item.mtime for item in pointers if item.mtime is not None), default=None)
        age = max(0, round((now - oldest).total_seconds())) if oldest else None
        sample = sorted(pointers, key=lambda item: (item.mtime or now, item.path))[:100]
        by_source = Counter()
        stale_receipts = []
        invalid = []
        for item in sample:
            change_id = Path(item.path).stem
            try:
                if store.exists(f"{queue_root}/receipts/{change_id}.json"):
                    stale_receipts.append(change_id)
                    continue
                pointer = json.loads(store.read(item.path))
                key = pointer["manifest_key"]
                if not key.startswith(f"{queue_root}/") or Path(key).name != f"{change_id}.json":
                    raise ValueError("unexpected manifest key")
                payload = store.read(key)
                manifest = json.loads(payload)
                if sha256(payload).hexdigest() != pointer["checksum"] or manifest["change_id"] != change_id:
                    raise ValueError("manifest identity or checksum mismatch")
                by_source[manifest["source_id"]] += 1
            except (OSError, TypeError, ValueError, KeyError):
                invalid.append(change_id)
        result.append({"path": path, "status": "measured", "pointers": len(pointers), "checked_pointers": len(sample),
                       "pending_by_source": dict(by_source), "pointers_already_acknowledged": stale_receipts,
                       "unverified_pointers": invalid, "oldest_pointer_age_seconds": age,
                       "past_two_silver_poll_intervals": age >= 1800 if age is not None else None})
    return result


def kafka_partition_status(beginning, end, committed):
    if committed is None:
        return {"status": "uncommitted", "lag": None, "retained_messages": end - beginning}
    if committed < beginning or committed > end:
        return {"status": "offset_out_of_range", "lag": None, "retained_messages": end - beginning}
    return {"status": "measured", "lag": end - committed, "retained_messages": end - beginning}


def inspect_kafka(bootstrap, topic, groups):
    from kafka import KafkaConsumer, TopicPartition

    rows = []
    for group in groups:
        with KafkaConsumer(
            bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False,
            allow_auto_create_topics=False, request_timeout_ms=12000, session_timeout_ms=6000,
        ) as consumer:
            partitions = [TopicPartition(topic, index) for index in sorted(consumer.partitions_for_topic(topic) or ())]
            if not partitions:
                rows.append({"topic": topic, "group": group, "status": "topic_unavailable"})
                continue
            beginning, end = consumer.beginning_offsets(partitions), consumer.end_offsets(partitions)
            for partition in partitions:
                committed = consumer.committed(partition)
                rows.append({
                    "topic": topic, "group": group, "partition": partition.partition,
                    "beginning_offset": beginning[partition], "end_offset": end[partition], "committed_offset": committed,
                    **kafka_partition_status(beginning[partition], end[partition], committed),
                })
    return rows


def inspect_grid_cache(cache, scope_id, now):
    rows = []
    for source in SOURCES:
        key = latest_key(scope_id, source)
        with cache.pipeline() as read:
            payload, ttl_ms = read.get(key).pttl(key).execute()
        row = {"source": source, "ttl_ms": ttl_ms, "status": "absent" if payload is None else "present"}
        if payload is not None:
            try:
                document = json.loads(payload)
                generated = timestamp(document["generated_at"])
                row.update(event_id=document["event_id"], generated_at=generated.isoformat(),
                           age_seconds=round((now - generated).total_seconds(), 3),
                           expires_at=timestamp(document["expires_at"]).isoformat())
                if ttl_ms == -1:
                    row["status"] = "missing_expiry"
            except (KeyError, TypeError, ValueError):
                row["status"] = "invalid_payload"
        rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--at", type=timestamp, default=None)
    parser.add_argument("--pending", action="store_true", help="List pending MinIO pointers without consuming them")
    parser.add_argument("--kafka-bootstrap", help="Read committed and retained offsets without joining consumer groups")
    parser.add_argument("--kafka-topic", default=TOPIC)
    parser.add_argument("--kafka-group", action="append", help="Repeat to inspect several consumer groups")
    parser.add_argument("--redis-url", help="Read grid cache age and TTL without refreshing it")
    parser.add_argument("--scope-id", help="Dashboard basin scope for the Redis measurement")
    args = parser.parse_args()
    if args.redis_url and not args.scope_id:
        parser.error("--scope-id is required with --redis-url")
    now = args.at or datetime.now(UTC)
    with httpx.Client(base_url=args.trino_url, headers={"X-Trino-User": "pipeline-health-review"}) as client:
        report = inspect(TrinoReader(client, query_timeout=55), now)
    profiles = []
    for path in sorted((Path.cwd() / "config/pipelines/weather").glob("*.yaml")):
        conf = load_weather_config(path)
        profiles.append({"source_id": conf.source_id, "dataset": path.stem,
                         "streams": [{"product": stream.product, "delay_minutes": stream.availability_lag_minutes,
                                      "step_minutes": stream.step_minutes} for stream in conf.streams]})
    report["planning_profiles"] = profiles
    if args.pending:
        report["pending"] = inspect_pending(PyArrowS3ObjectStore.from_settings(LakehouseSettings()), now)
        report["findings"].extend(
            {"severity": "P1", "code": "silver_pending_over_two_poll_intervals", "queue": row["path"],
             "age_seconds": row["oldest_pointer_age_seconds"]}
            for row in report["pending"] if row.get("past_two_silver_poll_intervals")
        )
    if args.kafka_bootstrap:
        report["kafka"] = inspect_kafka(
            args.kafka_bootstrap, args.kafka_topic,
            args.kafka_group or ("live-grid-basin-v1", "live-grid-archive-v1"),
        )
        report["findings"].extend(
            {"severity": "P0", "code": "kafka_committed_offset_out_of_range",
             "group": row["group"], "partition": row["partition"]}
            for row in report["kafka"] if row["status"] == "offset_out_of_range"
        )
    if args.redis_url:
        from redis import Redis

        with Redis.from_url(args.redis_url, socket_timeout=5, socket_connect_timeout=5) as cache:
            report["grid_cache"] = inspect_grid_cache(cache, args.scope_id, now)
        report["findings"].extend(
            {"severity": "P1", "code": f"grid_cache_{row['status']}", "source_id": row["source"]}
            for row in report["grid_cache"] if row["status"] in ("missing_expiry", "invalid_payload")
        )
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
