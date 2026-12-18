"""Commands for the Live weather collector and its two Kafka consumers."""

import argparse
import json
import logging
import os
import re
import time
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from flashflood_data.live import grid_collector
from flashflood_data.live.grid_receipts import SOURCES, TOPIC, receipt_key
from flashflood_data.live.grid_worker import GridWorker

_LOG = logging.getLogger(__name__)
_DAGS = {source: f"{source}_ingest" for source in SOURCES}
_RECOVERY_KEY = "floodlake:grid-weather:v1:worker-initialized"


class AirflowArchive:
    def __init__(self, client, username, password):
        self.client = client
        self.credentials = {"username": username, "password": password}

    def _request(self, method, route, **kwargs):
        for attempt in range(3):
            try:
                response = self.client.request(method, route, **kwargs)
            except httpx.TransportError as error:
                if attempt == 2:
                    raise
                reason = type(error).__name__
            else:
                if attempt == 2 or response.status_code not in {502, 503, 504}:
                    return response
                reason = str(response.status_code)
            _LOG.warning("grid archive Airflow request retry method=%s reason=%s", method, reason)
            time.sleep(2 ** attempt)

    def request(self, method, path, **kwargs):
        route = f"/api/v2/{path}"
        response = self._request(method, route, **kwargs)
        if response.status_code != 401:
            return response
        token = self._request("POST", "/auth/token", json=self.credentials).raise_for_status().json()["access_token"]
        self.client.headers["Authorization"] = f"Bearer {token}"
        return self._request(method, route, **kwargs)

    def archive(self, event, *, timeout_seconds=2700):
        key = event["source_key"]
        prefix = f"dags/{_DAGS[key]}/dagRuns"
        deadline = time.monotonic() + timeout_seconds
        for attempt in range(1, 10):
            run_id = f"grid_stream__{event['event_id']}__{attempt}"
            url = f"{prefix}/{run_id}"
            result = self.request("GET", url)
            if result.status_code == 404:
                result = self.request("POST", prefix, json={
                    "dag_run_id": run_id, "logical_date": None,
                    "conf": {"mode": "ingest_manifest", "grid_receipt_uri": event["receipt_uri"]},
                })
                if result.status_code == 409:
                    result = self.request("GET", url)
            while time.monotonic() < deadline:
                state = result.raise_for_status().json()["state"]
                if state == "success":
                    return
                if state == "failed":
                    _LOG.warning("grid archive retry run_id=%s", run_id)
                    break
                time.sleep(10)
                result = self.request("GET", url)
            else:
                raise TimeoutError(f"Airflow has not finished {run_id}")
        raise RuntimeError(f"grid archive exhausted retries event={event['event_id']}")


def grid_event(data):
    event = json.loads(data)
    if not isinstance(event, dict) or event.get("kind") != "grid":
        return None
    if event.get("schema_version") != 1 or event.get("event_type") != TOPIC:
        raise ValueError("unknown grid event version")
    source = SOURCES.get(event.get("source_key"))
    if source != (event.get("source_id"), event.get("product")):
        raise ValueError("grid event has invalid source")
    identity = event.get("event_id", "")
    if not isinstance(identity, str) or not re.fullmatch(r"[a-f0-9]{64}", identity):
        raise ValueError("grid event has invalid identity")
    if not receipt_key(event["receipt_uri"]).endswith(f"/{identity}.json"):
        raise ValueError("grid event and receipt have different identities")
    return event


def consume(bootstrap, group, handle, *, reset=None):
    from kafka import KafkaConsumer
    from kafka.structs import OffsetAndMetadata

    with KafkaConsumer(
        TOPIC, bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False,
        auto_offset_reset="earliest", max_poll_interval_ms=3600000, max_poll_records=1,
    ) as consumer:
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=1)
            if reset is not None and consumer.assignment() and reset(consumer):
                continue
            for partition, batch in records.items():
                for record in batch:
                    try:
                        event = grid_event(record.value)
                    except (KeyError, ValueError, TypeError):
                        _LOG.warning("invalid grid event partition=%s offset=%s", partition, record.offset)
                        event = None
                    if event is not None:
                        handle(event)
                    consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "", -1)})


def run_worker(bootstrap, redis_url):
    from kafka import KafkaProducer
    from redis import Redis

    workers = {}
    with ExitStack() as stack:
        redis = stack.enter_context(Redis.from_url(redis_url, decode_responses=True, socket_timeout=4))
        producer = stack.enter_context(KafkaProducer(
            bootstrap_servers=bootstrap, acks="all", max_block_ms=15000,
        ))

        def rebuild_cache(consumer):
            if redis.exists(_RECOVERY_KEY):
                return False
            recent = int((datetime.now(UTC) - timedelta(hours=14)).timestamp() * 1000)
            offsets = consumer.offsets_for_times(dict.fromkeys(consumer.assignment(), recent))
            ends = consumer.end_offsets([partition for partition, offset in offsets.items() if offset is None])
            for partition, offset in offsets.items():
                consumer.seek(partition, ends[partition] if offset is None else offset.offset)
            redis.set(_RECOVERY_KEY, "1")
            return True

        def handle(event):
            key = event["source_key"]
            if key not in workers:
                runtime = grid_collector.source_runtime(key, read_only=True)
                trial = None
                if key == "pdir_now" and os.getenv("DASHBOARD_LIVE_TRIAL_ENABLED", "false").lower() == "true":
                    from neo4j import GraphDatabase

                    from flashflood_data.live.threshold_policy import read_reference
                    from flashflood_data.live.threshold_worker import TrialWorker
                    from flashflood_data.serving.trino import TrinoReader

                    client = stack.enter_context(httpx.Client(
                        base_url=os.getenv("LIVE_TRINO_URL", "http://trino:8080"),
                        headers={"X-Trino-User": "floodlakekg"},
                    ))
                    uri, password = os.getenv("NEO4J_URI"), os.getenv("NEO4J_PASSWORD")
                    graph = stack.enter_context(GraphDatabase.driver(
                        uri, auth=("neo4j", password), connection_timeout=3,
                        connection_acquisition_timeout=4, max_transaction_retry_time=0,
                    )) if uri and password else None
                    reference = read_reference(runtime.root)
                    reference_id = os.getenv("LIVE_PDIR_REFERENCE_SET_ID")

                    def load_published_reference():
                        from flashflood_data.live.gold_reference import load_gold_reference
                        from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime

                        return load_gold_reference(build_runtime(runtime.root), reference, reference_id)

                    trial = TrialWorker(
                        reference, TrinoReader(client, query_timeout=8), graph,
                        load_reference=load_published_reference if reference_id else None,
                    )
                workers[key] = GridWorker(runtime, trial)
            try:
                status = workers[key].process(event, redis, producer)
            except (ValueError, KeyError, TypeError) as error:
                _LOG.warning("grid worker rejected event=%s error=%s", event["event_id"], type(error).__name__)
                return
            _LOG.info("grid worker event=%s status=%s", event["event_id"], status)

        consume(bootstrap, "live-grid-basin-v1", handle, reset=rebuild_cache)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("collect", "worker", "archive"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    bootstrap = os.environ.get("LIVE_KAFKA_BOOTSTRAP", "kafka:29092")
    if args.role == "collect":
        sources = tuple(dict.fromkeys(filter(None, os.getenv("WEATHER_GRID_STREAM_SOURCES", "").split(","))))
        grid_collector.run(sources, Path(os.getenv("LIVE_GRID_LEDGER", "/opt/airflow/staging/grid-live.sqlite")), bootstrap)
    elif args.role == "worker":
        run_worker(bootstrap, os.environ.get("LIVE_REDIS_URL", "redis://redis:6379/0"))
    else:
        with httpx.Client(base_url=os.environ["LIVE_AIRFLOW_URL"], timeout=20) as client:
            archive = AirflowArchive(client, os.environ["LIVE_AIRFLOW_USER"], os.environ["LIVE_AIRFLOW_PASSWORD"])
            consume(bootstrap, "live-grid-archive-v1", archive.archive)


if __name__ == "__main__":
    main()
