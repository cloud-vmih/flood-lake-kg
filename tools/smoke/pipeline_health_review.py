"""Emit a read-only operations report for Weather ingest, Silver and Gold."""

import argparse
import json
import subprocess
from collections import Counter
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from pyarrow import fs

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.live.grid_cache import SOURCES, latest_key
from flashflood_data.live.grid_receipts import SOURCES as GRID_PRODUCTS
from flashflood_data.live.grid_receipts import TOPIC
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.serving.trino import TrinoReader, TrinoTableMissing, sql_text
from flashflood_data.storage.object_store import PyArrowS3ObjectStore
from tools.smoke.stack_operations import (
    airflow_import_status,
    component,
    compose_report,
    graph_readiness,
    record_history,
    write_conflict_status,
)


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


def _probe(function, failure_code):
    try:
        return function()
    except TrinoTableMissing:
        return component("NO_DATA", "table_not_published")
    except (OSError, ValueError, RuntimeError, httpx.HTTPError, subprocess.SubprocessError):
        return component("UNKNOWN", failure_code)


def _progress(reader, sources, now):
    products = [GRID_PRODUCTS[source] for source in sources if source in GRID_PRODUCTS]
    if not products:
        return component("DISABLED", "grid_sources_disabled")
    requested = ", ".join(
        "(" + sql_text(source) + ", " + sql_text(product) + ")" for source, product in products
    )
    cutoff = int((now - timedelta(hours=48)).timestamp())
    target = int(now.timestamp())
    rows = reader.query(f"""
        SELECT source_id, source_product,
               max(to_unixtime(window_end)) latest_valid_time_epoch,
               max(to_unixtime(available_at)) latest_available_at_epoch
        FROM lakehouse.silver.basin_weather_value
        WHERE (source_id, source_product) IN ({requested})
          AND valid_time >= from_unixtime({cutoff}) AND available_at <= from_unixtime({target})
          AND value IS NOT NULL AND is_finite(value)
        GROUP BY 1, 2
    """, max_rows=len(products))
    latest = {(row["source_id"], row["source_product"]): row for row in rows}
    statuses = []
    for source, product in products:
        row = latest.get((source, product))
        statuses.append({
            "source_id": source, "product": product,
            **(component("NO_DATA", "valid_silver_values_missing") if row is None else component(
                "OK", "silver_values_present",
                latest_valid_time_epoch=row["latest_valid_time_epoch"],
                data_availability_age_seconds=round(target - row["latest_available_at_epoch"]),
            )),
        })
    missing = len(products) - len(latest)
    status = "NO_DATA" if not latest else "DEGRADED" if missing else "OK"
    return component(status, "source_progress_measured", sources=statuses)


def _latest_successes(reader):
    rows = reader.query("""
        SELECT job_name, max(to_unixtime(finished_at)) AS latest_success_epoch
        FROM lakehouse.meta.pipeline_runs
        WHERE status IN ('succeeded', 'succeeded_with_warning')
          AND finished_at >= current_timestamp - INTERVAL '7' DAY
        GROUP BY 1 ORDER BY 1 LIMIT 256
    """, max_rows=256)
    return component("OK", "runs_measured", jobs=rows)


def _operational_gold(reader, enabled, now):
    if not enabled:
        return component("DISABLED", "live_gold_disabled")
    reference = json.loads(
        Path("config/pipelines/gold/live_pdir_gfs_trial.json").read_text(encoding="utf-8")
    )
    if now.astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).month not in reference["months"]:
        return component("OUT_OF_SEASON", "no_threshold_for_month")
    rows = reader.query("""
        SELECT to_unixtime(max(freshness_deadline)) AS fresh_until_epoch
        FROM lakehouse.meta.risk_release_manifest
        WHERE status='PUBLISHED' AND run_mode='operational' AND product_view='CURRENT'
          AND simulation_id IS NULL
    """, max_rows=1)
    expiry = rows[0]["fresh_until_epoch"] if rows else None
    if expiry is None:
        return component("NO_DATA", "operational_release_missing")
    return component(
        "OK" if expiry > now.timestamp() else "DEGRADED",
        "operational_release_current" if expiry > now.timestamp() else "operational_release_stale",
        fresh_until_epoch=expiry,
    )


def operations_report(args, now):
    try:
        states, sources, live_gold = compose_report()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        states = {"docker_compose": component("UNKNOWN", "compose_unavailable")}
        sources, live_gold = (), None
    report = {"checked_at": now.isoformat(), "components": states}

    def running(service):
        info = states.get(service, {})
        return info.get("reason_code") in {"container_running", "container_unhealthy", "container_starting"}

    if running("airflow-dag-processor"):
        states["dag_imports"] = _probe(airflow_import_status, "import_status_unavailable")
    if running("neo4j") and running("dashboard-api"):
        states["knowledge_graph"] = _probe(graph_readiness, "graph_check_unavailable")
    writers = [name for name in ("airflow-scheduler", "grid-weather-archive", "gold-impact-worker") if running(name)]
    states["iceberg_writes"] = _probe(lambda: write_conflict_status(writers), "write_logs_unavailable")
    with httpx.Client(base_url=args.trino_url, headers={"X-Trino-User": "pipeline-health-review"}) as client:
        reader = TrinoReader(client, query_timeout=8)
        if running("trino"):
            states["weather_silver"] = _probe(lambda: _progress(reader, sources, now), "silver_read_unavailable")
            states["meta_pipeline_runs"] = _probe(lambda: _latest_successes(reader), "meta_read_unavailable")
        states["gold_operational"] = (
            _probe(lambda: _operational_gold(reader, live_gold, now), "gold_read_unavailable")
            if running("trino") or live_gold is False else component("UNKNOWN", "trino_unavailable")
        )
    if args.kafka_bootstrap and running("kafka") and sources:
        from kafka.errors import KafkaError

        try:
            report["kafka"] = inspect_kafka(
                args.kafka_bootstrap, args.kafka_topic,
                args.kafka_group or ("live-grid-basin-v1", "live-grid-archive-v1"),
            )
        except (KafkaError, OSError, ValueError):
            states["kafka_lag"] = component("UNKNOWN", "consumer_offsets_unavailable")
        else:
            bad = any(row["status"] != "measured" for row in report["kafka"])
            states["kafka_lag"] = component(
                "DEGRADED" if bad else "OK", "offsets_incomplete" if bad else "offsets_measured",
            )
    if args.history is not None:
        report["alerts"] = record_history(report, args.history)
    return report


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
    parser.add_argument("--operations", action="store_true", help="Read current Compose, Airflow and lakehouse status")
    parser.add_argument("--history", type=Path, help="Keep the latest 20 operations reports and flag sustained faults")
    args = parser.parse_args()
    if args.redis_url and not args.scope_id:
        parser.error("--scope-id is required with --redis-url")
    now = args.at or datetime.now(UTC)
    if args.operations:
        print(json.dumps(operations_report(args, now), indent=2, sort_keys=True))
        return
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
