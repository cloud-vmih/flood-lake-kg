"""Commands for the Live weather collector and its two Kafka consumers."""

import argparse
import json
import logging
import os
import re
import time
from base64 import b64encode
from contextlib import ExitStack
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from flashflood_data.live import grid_collector
from flashflood_data.live.grid_receipts import (
    SOURCES,
    TOPIC,
    InvalidGridReceipt,
    load_event_receipt,
    receipt_key,
)
from flashflood_data.live.grid_worker import GridWorker
from flashflood_data.live.worker_activity import WorkerActivity

_LOG = logging.getLogger(__name__)
_DAGS = {source: f"{source}_ingest" for source in SOURCES}
_RECOVERY_KEY = "floodlake:grid-weather:v1:worker-initialized"
REJECTED_TOPIC = "weather.grid.rejected.v1"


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
    if not isinstance(event, dict):
        raise TypeError("grid topic event must be a JSON object")
    if event.get("kind") != "grid":
        if event.get("source_id") != "tomorrow_io":
            raise ValueError("unknown weather event kind")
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


def _reject_grid_record(producer, group, record, error):
    identity = f"{record.topic}:{record.partition}:{record.offset}"
    payload = {
        "schema_version": 1,
        "source_topic": record.topic,
        "source_partition": record.partition,
        "source_offset": record.offset,
        "consumer_group": group,
        "reason": str(error),
        "key_b64": b64encode(record.key).decode("ascii") if record.key is not None else None,
        "value_b64": b64encode(record.value).decode("ascii") if record.value is not None else None,
    }
    producer.send(
        REJECTED_TOPIC, key=identity.encode(), value=json.dumps(payload).encode(),
    ).get(timeout=15)
    _LOG.warning(
        "grid event quarantined group=%s record=%s reason=%s", group, identity, payload["reason"],
    )


def consume(bootstrap, group, handle, *, reset=None):
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.errors import NoOffsetForPartitionError, OffsetOutOfRangeError
    from kafka.structs import OffsetAndMetadata

    activity = WorkerActivity()
    with ExitStack() as stack:
        consumer = stack.enter_context(KafkaConsumer(
            TOPIC, bootstrap_servers=bootstrap, group_id=group, enable_auto_commit=False,
            auto_offset_reset="none", max_poll_interval_ms=3600000, max_poll_records=1,
        ))
        rejected = None
        while True:
            try:
                records = consumer.poll(timeout_ms=1000, max_records=1)
            except NoOffsetForPartitionError as error:
                partitions, = error.args
                if any(consumer.committed(partition) is not None for partition in partitions):
                    raise
                consumer.seek_to_beginning(*partitions)
                continue
            except OffsetOutOfRangeError:
                _LOG.exception("grid Kafka offset out of range group=%s; reconcile before resuming", group)
                raise
            activity.tick()
            if reset is not None and consumer.assignment() and reset(consumer):
                continue
            for partition, batch in records.items():
                for record in batch:
                    processed = False
                    try:
                        try:
                            event = grid_event(record.value)
                        except (KeyError, ValueError, TypeError) as error:
                            raise InvalidGridReceipt("invalid grid message") from error
                        if event is not None:
                            handle(event)
                            processed = True
                    except InvalidGridReceipt as error:
                        if rejected is None:
                            rejected = stack.enter_context(KafkaProducer(
                                bootstrap_servers=bootstrap, acks="all", max_block_ms=15000,
                            ))
                        _reject_grid_record(rejected, group, record, error)
                    consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "", -1)})
                    if processed:
                        activity.tick(processed=True)


def run_worker(bootstrap, redis_url):
    from kafka import KafkaProducer
    from kafka.structs import OffsetAndMetadata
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
            positions = {
                partition: OffsetAndMetadata(ends[partition] if offset is None else offset.offset, "", -1)
                for partition, offset in offsets.items()
            }
            # A restart must resume at the rewind point even before the first replayed record commits.
            consumer.commit(positions)
            for partition, position in positions.items():
                consumer.seek(partition, position.offset)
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
                        from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
                            build_runtime,
                        )

                        return load_gold_reference(build_runtime(runtime.root), reference, reference_id)

                    trial = TrialWorker(
                        reference, TrinoReader(client, query_timeout=8), graph,
                        load_reference=load_published_reference if reference_id else None,
                    )
                workers[key] = GridWorker(runtime, trial)
            status = workers[key].process(event, redis, producer)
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
            receipt_runtimes = {}

            def archive_event(event):
                key = event["source_key"]
                if key not in receipt_runtimes:
                    receipt_runtimes[key] = grid_collector.source_runtime(key, read_only=True)
                runtime = receipt_runtimes[key]
                receipt = load_event_receipt(runtime, event)
                receipt.require_grid(runtime.read_source_grid())
                archive.archive(event)

            consume(bootstrap, "live-grid-archive-v1", archive_event)


if __name__ == "__main__":
    main()
