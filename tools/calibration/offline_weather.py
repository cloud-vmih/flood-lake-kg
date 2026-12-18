"""Prepare pinned, hourly basin weather for offline calibration as local Parquet."""

import argparse
import fcntl
import json
import logging
import shutil
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from hashlib import sha256
from pathlib import Path
from time import perf_counter

import httpx
import pyarrow as pa
import pyarrow.parquet as pq

from flashflood_data.catalog import sha256_file
from flashflood_data.live.grid_values import basin_values, hourly_cells
from flashflood_data.live.grid_worker import GridWorker
from flashflood_data.pipelines.weather_ingest.landing import weather_object_selection
from flashflood_data.pipelines.weather_ingest.parsers import parse_weather_object
from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects
from flashflood_data.pipelines.weather_ingest.providers.gfs_surface import GfsSurfaceProvider
from flashflood_data.pipelines.weather_ingest.providers.pdir_now import PdirNowProvider
from flashflood_data.pipelines.weather_ingest.quality import evaluate_weather_slices
from flashflood_data.pipelines.weather_ingest.runtime import _aoi_bounds, build_weather_runtime
from flashflood_data.pipelines.weather_ingest.subset import validate_scoped_payload
from flashflood_data.shared.contracts import SourceObjectRow
from flashflood_data.shared.quality import load_quality_policy
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.backfill_rainy_seasons import HOUR, Batch, timestamp
from tools.calibration.direct_weather_backfill import fetch_archive_item, season_batches
from tools.smoke.flood_events_trino_review import literal, query

_LOG = logging.getLogger(__name__)
_VERSION = 1
_SOURCES = ("gfs_surface", "pdir_now")
_DEFAULT_OUTPUT = Path("dataset/qa/weather_calibration/offline_weather")
_TIME = pa.timestamp("us", tz="UTC")
_SCHEMA = pa.schema([
    ("basin_id", pa.string()), ("basin_version", pa.string()),
    ("source_id", pa.string()), ("source_product", pa.string()), ("source_grid_version", pa.string()),
    ("source_cycle_id", pa.string()), ("source_revision", pa.int64()), ("source_slice_id", pa.string()),
    ("business_key_hash", pa.string()), ("model_run_time", _TIME),
    ("valid_time", _TIME), ("window_start", _TIME), ("window_end", _TIME), ("available_at", _TIME),
    ("value", pa.float64()), ("valid_coverage_fraction", pa.float64()),
    ("variable", pa.string()), ("vertical_level", pa.string()), ("unit", pa.string()),
    ("value_kind", pa.string()), ("origin", pa.string()),
    ("payload_sha256", pa.string()), ("archive_index_latest_at", _TIME),
])
_STAMPS = ("model_run_time", "valid_time", "window_start", "window_end", "available_at")
_DATA_TABLE = "silver.basin_weather_value"


def _json_write(path, data):
    with atomic_target(path) as temporary:
        temporary.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _snapshot(server, namespace, table):
    result = query(server, f"""
        SELECT snapshot_id FROM lakehouse.{namespace}."{table}$refs" WHERE name = 'main'
    """)["rows"]
    return int(result[0]["snapshot_id"])


def _slot(row):
    return row["model_run_time"], row["window_end"]


def _silver_rows(server, snapshot, batch, grid, product, variable, basin_version, basin_ids):
    ends = [end for _, end in batch.slots()]
    cycle_filter = (
        f"AND model_run_time >= {timestamp(batch.start)} AND model_run_time < {timestamp(batch.end)}"
        if batch.gfs else "AND model_run_time IS NULL"
    )
    columns = _SCHEMA.names[:-3]
    fields = ", ".join(f"to_iso8601({name}) AS {name}" if name in _STAMPS else name for name in columns)
    result = query(server, f"""
        SELECT {fields} FROM lakehouse.{_DATA_TABLE} FOR VERSION AS OF {snapshot}
        WHERE source_id = {literal(batch.source)} AND source_product = {literal(product)}
          AND source_grid_version = {literal(grid.source_grid_version)}
          AND basin_version = {literal(basin_version)} AND variable = {literal(variable)}
          AND unit = 'mm' AND value_kind = 'interval_sum' AND vertical_level = 'surface'
          AND valid_time BETWEEN {timestamp(min(ends))} AND {timestamp(max(ends))}
          AND window_end = valid_time AND window_start = date_add('hour', -1, valid_time)
          {cycle_filter}
        ORDER BY available_at DESC, source_revision DESC, source_slice_id DESC
    """)
    expected = set(batch.slots())
    by_slot = defaultdict(dict)
    latest_slice = {}
    for row in result["rows"]:
        for field in _STAMPS:
            if row[field] is not None:
                row[field] = datetime.fromisoformat(row[field]).astimezone(UTC)
        key = _slot(row)
        if key in expected and row["basin_id"] in basin_ids:
            slice_id = row["source_slice_id"]
            if slice_id == latest_slice.setdefault(key, slice_id):
                by_slot[key].setdefault(row["basin_id"], {**row, "origin": "silver"})
    return dict(by_slot), result["query_id"]


def _local_row(scoped, run_id):
    plan = scoped.planned
    checksum = scoped.scoped_payload_checksum
    selection = weather_object_selection(scoped, checksum)
    return SourceObjectRow(
        object_id=sha256(f"offline:{plan.request_fingerprint}:{checksum}".encode()).hexdigest(),
        asset_id=plan.asset_id, source_id=plan.source_id, source_version=plan.source_version,
        source_type="dynamic", product=plan.product, object_uri=scoped.path.as_uri(), manifest_uri="",
        media_type=scoped.media_type, size_bytes=scoped.scoped_payload_size_bytes, checksum=checksum,
        source_uri=scoped.source_uri, model_run_time=plan.model_run_time.isoformat() if plan.model_run_time else None,
        available_at=scoped.available_at.isoformat(), retrieved_at=scoped.retrieved_at,
        first_seen_at=scoped.retrieved_at, ingest_run_id=run_id, selection_json=json.dumps(selection),
    )


def _archive_index_time(scoped):
    indexes = scoped.provider_metadata.get("archive_index_last_modified_by_lead")
    if not indexes or set(indexes) != {str(lead) for lead in range(1, 13)} or not all(indexes.values()):
        return None
    try:
        stamps = [parsedate_to_datetime(value) for value in indexes.values()]
    except (TypeError, ValueError):
        return None
    return max(stamps).astimezone(UTC) if all(value.utcoffset() is not None for value in stamps) else None


def _aggregate(runtime, grid, policy, fetched, run_id, basin_version, weights, threshold):
    scoped = runtime.scope_fetched(fetched, grid)
    row = _local_row(scoped, run_id)
    validate_scoped_payload(scoped.path, scoped.media_type, scoped.cell_indices, scoped.planned.variables)
    parsed = tuple(parse_weather_object(row, scoped.path, run_id=run_id, parser_version=runtime.config.parser_version))
    evaluation = evaluate_weather_slices(parsed, set(scoped.cell_indices), policy, object_context={
        "object_id": row.object_id,
        "checksum_valid": sha256_file(scoped.path) == row.checksum,
        "readable": True, "required_variables": scoped.planned.variables,
        "cell_selection_digest": scoped.cell_selection_digest, "source_grid_version": scoped.source_grid_version,
    })
    if evaluation.disposition == "block_object":
        raise ValueError("offline object failed Bronze quality checks")
    index_time = _archive_index_time(scoped)
    rows = []
    for item in hourly_cells(evaluation.accepted_rows):
        for basin, reading in basin_values(item, weights, threshold).items():
            rows.append({
                "basin_id": basin, "basin_version": basin_version, "source_id": row.source_id,
                "source_product": row.product, "source_grid_version": scoped.source_grid_version,
                "source_cycle_id": item["source_cycle_id"], "source_revision": item["source_revision"],
                "source_slice_id": item["slice_id"], "model_run_time": item["model_run_time"],
                "business_key_hash": sha256(f"offline:{item['slice_id']}:{basin}:{basin_version}".encode()).hexdigest(),
                "valid_time": item["valid_time"], "window_start": item["window_start"],
                "window_end": item["window_end"], "available_at": item["available_at"],
                "value": reading["value_mm"], "valid_coverage_fraction": reading["coverage"],
                "variable": item["variable"], "vertical_level": "surface", "unit": "mm",
                "value_kind": "interval_sum", "origin": "archive", "payload_sha256": row.checksum,
                "archive_index_latest_at": index_time,
            })
    return rows


def _worker_count(source, requested):
    return requested if requested is not None else (6 if source == "pdir_now" else 3)


def _part_path(folder, item, pins):
    # Bound to the exact request, grid, basin weights, parser and campaign snapshot.
    identity = json.dumps([item.asset_id, item.request_fingerprint, pins], sort_keys=True)
    return folder / (sha256(identity.encode()).hexdigest() + ".parquet")


def _read_part(path):
    digest = path.with_suffix(".sha256")
    if not path.is_file() or not digest.is_file() or sha256_file(path) != digest.read_text():
        return None
    return pq.ParquetFile(path).read().to_pylist()


def _write_part(path, rows):
    with atomic_target(path) as tmp:
        pq.write_table(pa.Table.from_pylist(rows, schema=_SCHEMA), tmp, compression="zstd")
    with atomic_target(path.with_suffix(".sha256")) as tmp:
        tmp.write_text(sha256_file(path))


def _backfill(runtime, grid, batch, missing, policy, pins, weights, threshold, workers, parts):
    if not missing:
        return [], []
    stream, = runtime.config.streams
    plan = plan_expected_objects(
        source_id=batch.source, source_version=runtime.config.source_version, spatial_scope_id=grid.scope_id,
        stream=stream, start=batch.start, end=batch.end,
        request_options={**stream.options, "aoi_bounds": list(_aoi_bounds(runtime.root, runtime.config.aoi_path))},
        source_grid_version=grid.source_grid_version, cell_indices=tuple(grid.cell_index_by_grid_id.values()),
    )
    starts = {cycle if batch.gfs else end - HOUR for cycle, end in missing}
    planned = [item for item in plan if item.window.start in starts]
    # The per-source campaign lock makes this staging namespace safe to reuse on restart.
    run_id = f"offline-{batch.key}-{sha256(str(parts.resolve()).encode()).hexdigest()[:16]}"
    rows, errors, pending = [], [], []
    for item in planned:
        cached = _read_part(_part_path(parts, item, pins))
        if cached is None:
            pending.append(item)
        else:
            rows.extend(cached)
    _LOG.info("%s fetching %s archive objects for %s missing slots workers=%d restored=%d",
              batch.key, len(pending), len(missing), workers, len(planned) - len(pending))
    if not pending:
        runtime.cleanup_run_staging(run_id)
        return rows, errors

    limits = httpx.Limits(max_connections=workers, max_keepalive_connections=workers, keepalive_expiry=60)
    started = perf_counter()
    retries = throttled = size = 0
    local_seconds = 0.0
    try:
        # httpx.Client supports concurrent requests. Close it only after all workers exit.
        with (
            httpx.Client(timeout=45 if batch.gfs else 60, follow_redirects=not batch.gfs, limits=limits) as client,
            ThreadPoolExecutor(max_workers=workers) as pool,
        ):
            provider = (GfsSurfaceProvider if batch.gfs else PdirNowProvider)(stream, client=client)
            futures = {
                pool.submit(fetch_archive_item, runtime, grid, item, run_id, provider=provider): item
                for item in pending
            }
            for count, future in enumerate(as_completed(futures), 1):
                item = futures[future]
                fetched, attempts = future.result()
                retries += len(attempts) - int(fetched is None)
                throttled += sum(a["http_status"] == 429 for a in attempts)
                if fetched is None:
                    errors.append({"asset_id": item.asset_id, "error": attempts[-1]["error_code"],
                                   "http_status": attempts[-1]["http_status"]})
                else:
                    local_start = perf_counter()
                    size += fetched.path.stat().st_size
                    try:
                        values = _aggregate(runtime, grid, policy, fetched, run_id,
                                            pins["basin_version"], weights, threshold)
                    except (EOFError, KeyError, OSError, TypeError, ValueError) as error:
                        errors.append({"asset_id": item.asset_id, "error": type(error).__name__, "detail": str(error)})
                    else:
                        # Do not cache partial cycles as complete. Their gaps must remain retryable.
                        expected = (int(item.options["forecast_hours"]) if batch.gfs else 1) * len(weights)
                        if len(values) == expected:
                            _write_part(_part_path(parts, item, pins), values)
                        rows.extend(values)
                    local_seconds += perf_counter() - local_start
                if count % 12 == 0 or count == len(pending):
                    _LOG.info("%s processed=%d/%d archive_rows=%d errors=%d retries=%d http429=%d "
                              "MB=%.1f elapsed_s=%.1f aggregate_checkpoint_s=%.1f",
                              batch.key, count, len(pending), len(rows), len(errors), retries, throttled,
                              size / 1e6, perf_counter() - started, local_seconds)
    finally:
        runtime.cleanup_run_staging(run_id)
    return rows, errors


def _resume(path, receipt_path, pins, batch=None):
    if not path.exists() or not receipt_path.exists():
        return {}, False
    receipt = json.loads(receipt_path.read_text())
    if batch is not None and (receipt["batch_start"], receipt["batch_end"]) != (
        batch.start.isoformat(), batch.end.isoformat(),
    ):
        raise ValueError(f"Calibration interval changed for {path.name}. Start a new output directory.")
    if receipt["pins"] != pins:
        raise ValueError(f"Calibration pins changed for {path.name}. Start a new output directory.")
    if sha256_file(path) != receipt["sha256"]:
        return {}, False
    if receipt["status"] == "complete":
        return {}, True
    rows = defaultdict(dict)
    for row in pq.read_table(path).to_pylist():
        rows[_slot(row)][row["basin_id"]] = row
    return rows, False


def _prepare_batch(args, batch, runtime, grid, weights, policy, pins, threshold):
    started = perf_counter()
    folder = args.output / batch.source / f"{batch.start:%Y}"
    folder.mkdir(parents=True, exist_ok=True)
    path, receipt_path = (folder / f"{batch.key}.{extension}" for extension in ("parquet", "json"))
    parts = folder / ".parts" / batch.key
    current, complete = _resume(path, receipt_path, pins, batch)
    if complete:
        if parts.exists():
            shutil.rmtree(parts)
        return True, False
    domain = set(weights)
    expected = set(batch.slots())
    stream, = runtime.config.streams
    gaps = {slot for slot in expected if domain != current.get(slot, {}).keys()}
    reader_started = perf_counter()
    read, query_id = _silver_rows(
        args.trino, pins["silver_snapshot"], batch, grid, stream.product, stream.variables[0],
        pins["basin_version"], domain,
    ) if gaps else ({}, None)
    read_seconds = round(perf_counter() - reader_started, 3)
    for slot in gaps:
        silver = read.get(slot, {})
        if silver.keys() == domain or not current.get(slot):
            current[slot] = silver
    remaining = {slot for slot in expected if domain != current.get(slot, {}).keys()}
    archive_started = perf_counter()
    rows, errors = _backfill(runtime, grid, batch, remaining, policy, pins, weights,
                             threshold, _worker_count(batch.source, args.fetch_workers), parts)
    archive_seconds = round(perf_counter() - archive_started, 3)
    for row in rows:
        slot = _slot(row)
        if slot in remaining:
            current.setdefault(slot, {})[row["basin_id"]] = row
    missing = expected - {slot for slot, values in current.items() if values.keys() == domain}
    records = [row for slot in batch.slots() for _, row in sorted(current.get(slot, {}).items())]
    with atomic_target(path) as temporary:
        pq.write_table(pa.Table.from_pylist(records, schema=_SCHEMA), temporary, compression="zstd")
    status = "complete" if not missing else "incomplete"
    report = {
        "status": status, "pins": pins, "sha256": sha256_file(path), "query_id": query_id,
        "source_id": batch.source, "batch_start": batch.start.isoformat(), "batch_end": batch.end.isoformat(),
        "expected_slots": len(expected), "complete_slots": len(expected) - len(missing),
        "missing_slots": [{"cycle": cycle.isoformat() if cycle else None, "end": end.isoformat()}
                          for cycle, end in sorted(missing)],
        "rows": len(records), "valid_values": sum(row["value"] is not None for row in records),
        "silver_rows": sum(row["origin"] == "silver" for row in records),
        "archive_rows": sum(row["origin"] == "archive" for row in records),
        "silver_read_seconds": read_seconds, "archive_seconds": archive_seconds,
        "total_seconds": round(perf_counter() - started, 3), "errors": errors,
    }
    _json_write(receipt_path, report)
    # The reader sees only batch receipts, never pending per-object checkpoints.
    if not missing and parts.exists():
        shutil.rmtree(parts)
    _LOG.info("%s status=%s slots=%s/%s silver_rows=%s archive_rows=%s errors=%s seconds=%.1f",
              batch.key, status, report["complete_slots"], len(expected), report["silver_rows"],
              report["archive_rows"], len(errors), report["total_seconds"])
    return not missing, True


def _run(args):
    pin_path = args.output / "campaign.json"
    if not pin_path.exists():
        with (args.output / "campaign.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not pin_path.exists():
                _json_write(pin_path, {
                    "schema_version": _VERSION,
                    "silver_snapshot": _snapshot(args.trino, "silver", "basin_weather_value"),
                })
    campaign = json.loads(pin_path.read_text())
    if campaign["schema_version"] != _VERSION:
        raise ValueError("Offline weather schema changed. Start a new output directory.")
    incomplete = False
    policy = load_quality_policy(args.root / "config/quality/bronze_weather.yaml")
    for source in dict.fromkeys(args.source or _SOURCES):
        with (args.output / f"{source}.lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                _LOG.warning("An offline job is already writing %s in this campaign", source)
                incomplete = True
                continue
            incomplete |= not _prepare_source(args, source, policy, campaign)
    return int(incomplete)


def _prepare_source(args, source, policy, campaign):
    runtime = build_weather_runtime(args.root / f"config/pipelines/weather/{source}.yaml", args.root, read_only=True)
    grid = runtime.read_source_grid()
    worker = GridWorker(runtime)
    _, basin_version, weight_snapshot, weights = worker.load_weights(grid)
    if not weight_snapshot or not weights or any(not cells for cells in weights.values()):
        raise ValueError(f"Incomplete registered grid weights for {source}")
    threshold = worker.config.min_valid_coverage_fraction
    pins = {
        **campaign, "basin_version": basin_version, "basin_count": len(weights), "weight_snapshot": weight_snapshot,
        "grid_version": grid.source_grid_version, "scope": grid.scope_id, "cell_digest": grid.cell_selection_digest,
        "parser_version": runtime.config.parser_version, "minimum_coverage": threshold,
    }
    if args.event_start is not None:
        start, end = args.event_start, args.event_end
        if source == "gfs_surface":
            start = start.replace(hour=(start.hour // 6) * 6) - 12 * HOUR
            end = end.replace(hour=(end.hour // 6) * 6) + 6 * HOUR
        else:
            start -= 48 * HOUR
        batches = (Batch(source, start, end, campaign="live_event_review"),)
    else:
        batches = (
            batch for year in dict.fromkeys(args.year or (2022, 2023)) for batch in season_batches(source, year)
            if args.batch_start is None or batch.start == args.batch_start
        )
    count, incomplete = 0, False
    for batch in batches:
        complete, processed = _prepare_batch(args, batch, runtime, grid, weights, policy, pins, threshold)
        incomplete |= not complete
        count += processed
        if args.max_batches == count:
            break
    if not count:
        _LOG.info("All requested %s batches in this campaign are already complete", source)
    return not incomplete


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--output", type=Path)
    parser.add_argument("--trino", default="http://trino:8080")
    parser.add_argument("--source", choices=_SOURCES, action="append")
    parser.add_argument("--year", type=int, choices=(2022, 2023, 2024), action="append")
    parser.add_argument("--batch-start", type=datetime.fromisoformat)
    parser.add_argument("--event-start", type=datetime.fromisoformat)
    parser.add_argument("--event-end", type=datetime.fromisoformat)
    parser.add_argument("--max-batches", type=int, help="Process at most this many pending batches per source")
    parser.add_argument("--fetch-workers", type=int, choices=range(1, 7),
                        help="Concurrent archive requests per source (default: 6 PDIR-Now, 3 GFS)")
    args = parser.parse_args()
    if args.event_start is not None or args.event_end is not None:
        if args.year or args.batch_start:
            parser.error("event bounds are separate from seasonal batch selection")
        bounds = (args.event_start, args.event_end)
        if any(value is None or value.utcoffset() is None or value.minute or value.second or value.microsecond
               for value in bounds) or args.event_start >= args.event_end:
            parser.error("provide increasing timezone-aware hour-aligned event bounds")
        args.event_start, args.event_end = (value.astimezone(UTC) for value in bounds)
    if args.max_batches is not None and args.max_batches < 1:
        parser.error("--max-batches must be positive")
    if args.batch_start:
        if args.batch_start.utcoffset() is None or not args.source or len(set(args.source)) != 1:
            parser.error("--batch-start requires a timestamp with timezone and one --source")
        if not any(batch.start == args.batch_start for year in args.year or (2022, 2023)
                   for batch in season_batches(args.source[0], year)):
            parser.error("--batch-start does not identify a batch in the requested seasons")
    args.root = args.root.resolve()
    args.output = (args.output or args.root / _DEFAULT_OUTPUT).resolve()
    args.output.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return _run(args)


if __name__ == "__main__":
    raise SystemExit(main())
