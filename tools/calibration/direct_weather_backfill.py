"""Backfill the live-calibration fit seasons through Silver without Airflow."""

import argparse
import fcntl
import json
import logging
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from itertools import islice, zip_longest
from pathlib import Path
from uuid import uuid4

import httpx

from flashflood_data.pipelines.silver_weather.incremental_runtime import (
    execute_incremental_change,
    plan_incremental_change,
)
from flashflood_data.pipelines.silver_weather.runtime import build_weather_silver_runtime
from flashflood_data.pipelines.weather_ingest.changes import WeatherChangeStore
from flashflood_data.pipelines.weather_ingest.models import PlannedWeatherObject
from flashflood_data.pipelines.weather_ingest.providers.pdir_now import PdirNowNotPublished
from flashflood_data.pipelines.weather_ingest.runtime import build_weather_runtime
from flashflood_data.shared.quality import DataQualityBlock
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.backfill_rainy_seasons import DAY, HOUR, Batch, slot_counts
from tools.smoke.flood_events_trino_review import query

_LOG = logging.getLogger(__name__)
_SOURCES = ("gfs_surface", "pdir_now")
_FIT_YEARS = (2022, 2023)
_STATE_DIR = Path("dataset/qa/weather_calibration")


def season_batches(source, year):
    """Use June–September in Sơn La and include the necessary warm-up."""
    season_start = datetime(year, 5, 31, 17, tzinfo=UTC)
    season_end = datetime(year, 9, 30, 17, tzinfo=UTC)
    if source == "gfs_surface":
        start, end, step = season_start - 11 * HOUR, season_end + HOUR, 3 * DAY
    else:
        start, end, step = season_start - 7 * DAY, season_end, 6 * DAY
    while start < end:
        yield Batch(source, start, min(start + step, end), campaign="direct_rainy_fit")
        start += step


def fetch_archive_item(runtime, grid, planned, run_id, *, provider=None):
    """Retry transient transport failures and retain every attempt for audit."""
    attempts = []
    for attempt in range(1, 4):
        started = datetime.now(UTC)
        try:
            if provider is None:
                fetched = runtime.fetch(planned, run_id, grid=grid)
            else:
                fetched = provider.fetch(planned, runtime.run_staging_dir(run_id) / "provider")
            return fetched, attempts
        except (httpx.HTTPError, ValueError) as error:
            status = getattr(getattr(error, "response", None), "status_code", None)
            absent = isinstance(error, PdirNowNotPublished) or status == 404
            retryable = isinstance(error, httpx.TransportError) or status in (429, 500, 502, 503, 504)
            attempts.append({
                "ingest_run_id": run_id, "source_id": planned.source_id,
                "asset_id": planned.asset_id, "request_fingerprint": planned.request_fingerprint,
                "attempt_no": attempt, "status": "skipped" if absent else "failed",
                "started_at": started, "ended_at": datetime.now(UTC),
                "error_code": type(error).__name__, "http_status": status,
            })
            if not retryable or attempt == 3:
                _LOG.warning("archive asset=%s error=%s http_status=%s",
                             planned.asset_id, type(error).__name__, status)
                return None, attempts
            time.sleep(3 ** attempt)


def land(runtime, grid, planned, run_id, fetch_workers):
    """Download concurrently and serialize all Raw and Meta writes."""
    scoped_by_attempt = {}
    audit = []
    with ThreadPoolExecutor(max_workers=fetch_workers) as pool:
        jobs = [pool.submit(fetch_archive_item, runtime, grid, item, run_id) for item in planned]
        for job in jobs:
            fetched, attempts = job.result()
            audit.extend(attempts)
            if fetched is None:
                continue
            attempt = len(attempts) + 1
            try:
                scoped = runtime.scope_fetched(fetched, grid, run_id=run_id)
            except DataQualityBlock as error:
                _LOG.warning("raw object quarantined asset=%s", fetched.planned.asset_id)
                audit.append({
                    "ingest_run_id": run_id, "source_id": fetched.planned.source_id,
                    "asset_id": fetched.planned.asset_id, "attempt_no": attempt,
                    "request_fingerprint": fetched.planned.request_fingerprint,
                    "status": "failed", "started_at": fetched.retrieved_at,
                    "ended_at": datetime.now(UTC), "error_code": type(error).__name__,
                })
                continue
            scoped_by_attempt.setdefault(attempt, []).append(scoped)
    if audit:
        runtime.meta.record_attempts(audit)
    service = runtime.landing_service()
    return tuple(
        published.object_id
        for attempt, scoped in scoped_by_attempt.items()
        for offset in range(0, len(scoped), 24)
        for published in service.publish_many(
            scoped[offset:offset + 24], run_id=run_id, attempt_no=attempt,
        )
    )


def drain_silver(silver, store, run_id):
    while plan := plan_incremental_change(silver, store=store):
        execute_incremental_change(silver, plan, orchestrator_run_id=run_id, store=store)


def run_batch(batch, runtime, grid, silver, store, coverage, fetch_workers):
    run_id = f"{batch.key}_{uuid4().hex[:8]}"
    drain_silver(silver, store, run_id)
    before = coverage(batch)
    if not before["missing"]:
        return before
    plan = runtime.plan_document(
        {}, runtime.safe_end_document(), mode="backfill",
        requested_start=batch.start.isoformat(), requested_end=batch.end.isoformat(),
        requested_limit=str(len(batch.objects())), spatial_scope_id=grid.scope_id,
        grid_registration=grid, include_existing_objects=True,
    )
    planned = [PlannedWeatherObject.model_validate(item) for item in plan["missing"]]
    _LOG.info("batch=%s archive_missing=%s bronze=%s silver=%s expected=%s", batch.key,
              len(planned), before["bronze_slots"], before["silver_slots"], before["expected_slots"])
    try:
        new_ids = land(runtime, grid, planned, run_id, fetch_workers)
    finally:
        runtime.cleanup_run_staging(run_id)
    object_ids = tuple(sorted(set(new_ids).union(plan["existing_object_ids"])))
    bronze = runtime.bronze_service()
    unparsed = bronze.unparsed_objects(
        object_ids, runtime.config.parser_version,
        products=tuple(stream.product for stream in runtime.config.streams),
    )
    if unparsed:
        try:
            result = bronze.process_batch(
                batch.source, unparsed, run_id=run_id, parser_version=runtime.config.parser_version,
            )
        except DataQualityBlock:
            _LOG.warning("batch=%s all parsed objects were quarantined", batch.key)
        else:
            runtime.publish_bronze_change(result, store=store)
    # Recover the gap where Bronze committed on an earlier run and Silver never did.
    missing_bronze_publications = [
        item for item in before["missing"] if item["in_bronze"] and item["basins"] != coverage.basin_count
    ]
    if missing_bronze_publications:
        existing_ids = sorted(set(object_ids).difference(unparsed))
        table = runtime.table_store.catalog.load_table(("bronze", "weather_raster_slice"))
        snapshot = table.current_snapshot()
        if existing_ids and snapshot is not None:
            runtime.publish_bronze_change({
                "object_ids": existing_ids, "snapshot_id": snapshot.snapshot_id,
                "pipeline_run_id": run_id, "status": "succeeded",
            }, store=store)
    drain_silver(silver, store, run_id)
    return coverage(batch)


class Coverage:
    def __init__(self, server):
        self.server = server
        active = query(server, """
            SELECT basin_version, count(DISTINCT basin_id) AS basins
            FROM lakehouse.silver.dim_basin WHERE valid_to IS NULL GROUP BY 1
        """)["rows"]
        if len(active) != 1 or not active[0]["basins"]:
            raise RuntimeError("Expected one active Sơn La basin version in Silver")
        self.version = active[0]["basin_version"]
        self.basin_count = active[0]["basins"]

    def __call__(self, batch):
        return slot_counts(batch, self.version, self.basin_count, server=self.server)


def run(args, state_path):
    coverage = Coverage(args.trino_url)
    state = json.loads(state_path.read_text()) if state_path.exists() else {"batches": {}}
    if state.get("basin_version", coverage.version) != coverage.version:
        raise RuntimeError("The basin version changed. Use a new direct backfill checkpoint.")
    state["basin_version"] = coverage.version
    state["basin_count"] = coverage.basin_count
    silver = build_weather_silver_runtime(args.root)
    store = WeatherChangeStore(silver.object_store, direct_backfill=True)
    incomplete = False
    runtimes = {}
    queues = []
    for source in dict.fromkeys(args.source or _SOURCES):
        config = args.root / "config" / "pipelines" / "weather" / f"{source}.yaml"
        runtime = build_weather_runtime(config, args.root)
        runtime.register_meta()
        grid = runtime.find_registered_source_grid() or runtime.ensure_source_grid()
        runtimes[source] = runtime, grid
        pending = [
            batch
            for year in dict.fromkeys(args.year or _FIT_YEARS)
            for batch in season_batches(source, year)
            if state["batches"].get(batch.key, {}).get("status") != "complete"
        ]
        queues.append(islice(pending, args.max_batches))
        _LOG.info("source=%s grid_scope=%s remaining_batches=%s", source, grid.scope_id, len(pending))
    for round_batches in zip_longest(*queues):
        for batch in round_batches:
            if batch is None:
                continue
            if shutil.disk_usage(args.root).free < args.min_free_gib * 1024 ** 3:
                raise RuntimeError("Direct backfill paused at its minimum free disk threshold")
            runtime, grid = runtimes[batch.source]
            started = time.monotonic()
            failure = None
            try:
                counts = run_batch(batch, runtime, grid, silver, store, coverage, args.fetch_workers)
                result = {**counts, "status": "incomplete" if counts["missing"] else "complete"}
            except Exception as error:  # noqa: BLE001 - checkpoint the failed batch, then re-raise
                failure = error
                result = {"status": "failed", "error": type(error).__name__}
            result["seconds"] = round(time.monotonic() - started, 1)
            result["checked_at"] = datetime.now(UTC).isoformat()
            state["batches"][batch.key] = result
            with atomic_target(state_path) as temporary:
                temporary.write_text(json.dumps(state, indent=2) + "\n")
            _LOG.info("batch=%s %s", batch.key,
                      {key: value for key, value in result.items() if key != "missing"})
            incomplete |= result["status"] != "complete"
            if failure is not None:
                raise RuntimeError(f"Backfill stopped at {batch.key}. Rerun to resume.") from failure
    return int(incomplete)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--source", choices=_SOURCES, action="append")
    parser.add_argument("--year", choices=_FIT_YEARS, type=int, action="append")
    parser.add_argument("--max-batches", type=int, help="Process at most this many batches per source")
    parser.add_argument("--fetch-workers", type=int, choices=(1, 2, 3, 4), default=3)
    parser.add_argument("--min-free-gib", type=int, default=8)
    parser.add_argument("--trino-url", default="http://trino:8080")
    args = parser.parse_args()
    if args.max_batches is not None and args.max_batches < 1:
        parser.error("--max-batches must be positive")
    if args.min_free_gib < 1:
        parser.error("--min-free-gib must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    state_dir = args.root / _STATE_DIR
    state_dir.mkdir(parents=True, exist_ok=True)
    with (state_dir / "direct_rainy_fit.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.exit(2, "A direct rainy-season backfill is already running.\n")
        return run(args, state_dir / "direct_rainy_fit.json")


if __name__ == "__main__":
    raise SystemExit(main())
