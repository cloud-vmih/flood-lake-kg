"""Collect three gridded weather sources and deliver their durable receipts."""

import json
import logging
import os
import sqlite3
import time
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from threading import Event
from uuid import uuid4

import httpx

from flashflood_data.live.grid_receipts import SOURCES, TOPIC, stage_receipt
from flashflood_data.pipelines.weather_ingest.live import plan_live_weather
from flashflood_data.pipelines.weather_ingest.models import PlannedWeatherObject
from flashflood_data.pipelines.weather_ingest.runtime import _aoi_bounds, build_weather_runtime

_LOG = logging.getLogger(__name__)
_INTERVAL = {"pdir_now": 60, "gsmap_now": 60, "gfs_surface": 180}


def source_runtime(key, *, read_only=False):
    if key not in SOURCES:
        raise ValueError("unknown Live grid source")
    root = Path(os.environ.get("FLASHFLOOD_PROJECT_ROOT", ".")).resolve()
    return build_weather_runtime(root / f"config/pipelines/weather/{key}.yaml", root, read_only=read_only)


def expected(runtime, grid, key, now):
    if key == "gsmap_now":
        recent = tuple(asset for asset in runtime.list_live_now()
                       if now - timedelta(hours=3) <= asset.window.end <= now)

        def inventory(times):
            return runtime.inventory.available_objects(
                runtime.config.source_id, valid_times=[stamp.strftime("%Y-%m-%dT%H:%M:%SZ") for stamp in times],
            )

        return plan_live_weather(
            runtime.config, grid, now=now, available=recent, inventory=inventory,
            bounds=_aoi_bounds(runtime.root, runtime.config.aoi_path), limit=6,
        )["missing"]

    stream = runtime.config.streams[0]
    safe = runtime.safe_end_document(now)
    end = datetime.fromisoformat(safe[stream.stream_id])
    span = timedelta(hours=4 if key == "pdir_now" else 12)
    if key == "gfs_surface":
        cycle = now.replace(hour=now.hour // 6 * 6, minute=0, second=0, microsecond=0)
        if now - cycle >= timedelta(hours=2) and end <= cycle:
            provider = runtime.provider(stream.stream_id)
            if provider.cycle_available(cycle, forecast_hours=int(stream.options["forecast_hours"])):
                end = cycle + timedelta(hours=6)
                safe[stream.stream_id] = end.isoformat()
    return runtime.plan_document(
        {}, safe, mode="backfill", requested_start=(end - span).isoformat(),
        requested_end=end.isoformat(), requested_limit="4", spatial_scope_id=grid.scope_id,
        grid_registration=grid, include_existing_objects=True,
    )["missing"]


def collect(runtime, key, ledger, deliver, *, now):
    grid = runtime.read_source_grid()
    for payload in reversed(expected(runtime, grid, key, now)):
        planned = PlannedWeatherObject.model_validate(payload)
        revision = planned.options.get("provider_listing_revision", "")
        ticket = sha256(f"{planned.request_fingerprint}:{revision}".encode()).hexdigest()
        if ledger.execute("SELECT 1 FROM outbox WHERE ticket=?", (ticket,)).fetchone():
            continue
        run_id = f"grid-collect-{uuid4().hex[:20]}"
        try:
            fetched = runtime.fetch(planned, run_id, grid=grid)
            scoped = runtime.scope_fetched(fetched, grid)
            scoped = scoped.model_copy(update={
                "provider_metadata": {**scoped.provider_metadata, "live_detected_at": now.isoformat()},
            })
            receipt = stage_receipt(runtime, key, scoped, run_id)
            with ledger:
                ledger.execute(
                    "INSERT INTO outbox(ticket, event, created_at) VALUES (?, ?, ?)",
                    (ticket, json.dumps(receipt.event()), now.timestamp()),
                )
            _LOG.info("grid_receipt_ready source=%s event_id=%s retrieved_at=%s", key, receipt.event_id,
                      receipt.row.retrieved_at)
            deliver()
        except (httpx.HTTPError, ValueError) as error:
            _LOG.warning("grid source deferred source=%s asset=%s error=%s",
                         key, planned.asset_id, type(error).__name__)
        finally:
            runtime.cleanup_run_staging(run_id)


def flush(ledger, producer):
    for ticket, text in ledger.execute("SELECT ticket,event FROM outbox WHERE sent=0 ORDER BY rowid").fetchall():
        event = json.loads(text)
        key = "/".join(event[name] for name in ("source_id", "product", "scope_id"))
        producer.send(TOPIC, key=key.encode(), value=text.encode()).get(timeout=15)
        with ledger:
            ledger.execute("UPDATE outbox SET sent=1 WHERE ticket=?", (ticket,))
        _LOG.info("grid_receipt_sent event_id=%s kafka_at=%s", event["event_id"], datetime.now(UTC).isoformat())


def _source_loop(key, state, bootstrap, stop):
    from kafka import KafkaProducer
    from kafka.errors import KafkaError

    runtime = source_runtime(key, read_only=True)
    with closing(sqlite3.connect(state)) as ledger, KafkaProducer(
        bootstrap_servers=bootstrap, acks="all", max_block_ms=15000,
    ) as producer:
        ledger.execute("""CREATE TABLE IF NOT EXISTS outbox (
            ticket TEXT PRIMARY KEY, event TEXT NOT NULL, created_at REAL NOT NULL,
            sent INTEGER NOT NULL DEFAULT 0)""")
        def deliver():
            try:
                flush(ledger, producer)
            except KafkaError as error:
                _LOG.warning("grid Kafka outbox pending source=%s error=%s", key, type(error).__name__)

        while not stop.is_set():
            deliver()
            try:
                collect(runtime, key, ledger, deliver, now=datetime.now(UTC))
            except (OSError, ValueError, RuntimeError, httpx.HTTPError) as error:
                _LOG.warning("grid collector will retry source=%s error=%s", key, type(error).__name__)
            with ledger:
                ledger.execute("DELETE FROM outbox WHERE sent=1 AND created_at < ?", (time.time() - 864000,))
            stop.wait(_INTERVAL[key])


def run(sources, state, bootstrap):
    if not sources or set(sources) - SOURCES.keys():
        raise ValueError("configure at least one valid WEATHER_GRID_STREAM_SOURCES entry")
    state.parent.mkdir(parents=True, exist_ok=True)
    stop = Event()
    with ThreadPoolExecutor(max_workers=len(sources)) as pool:
        jobs = [
            pool.submit(
                _source_loop, key, state.with_name(f"{state.stem}-{key}{state.suffix}"), bootstrap, stop,
            )
            for key in sources
        ]
        try:
            finished, _ = wait(jobs, return_when=FIRST_EXCEPTION)
            for job in finished:
                job.result()
        finally:
            stop.set()
