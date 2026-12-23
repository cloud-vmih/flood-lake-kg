import json
from base64 import b64decode
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

from flashflood_data.live.grid_receipts import TOPIC, GridReceipt, InvalidGridReceipt
from flashflood_data.live.grid_services import (
    _RECOVERY_KEY,
    REJECTED_TOPIC,
    AirflowArchive,
    consume,
    grid_event,
    run_worker,
)
from flashflood_data.live.grid_values import basin_values, hourly_cells
from flashflood_data.live.grid_worker import GridWorker

START = datetime(2026, 12, 15, 6, tzinfo=UTC)


@pytest.mark.parametrize("publish_fails", [False, True])
def test_malformed_grid_receipt_is_acknowledged_only_after_quarantine(monkeypatch, publish_fails):
    kafka = pytest.importorskip("kafka")
    partition = kafka.TopicPartition(TOPIC, 0)
    record = SimpleNamespace(topic=TOPIC, partition=0, offset=12, key=b"original", value=b"{broken")
    consumer = MagicMock()
    consumer.__enter__.return_value = consumer
    consumer.poll.side_effect = [{partition: [record]}, RuntimeError("fixture stopped")]
    producer = MagicMock()
    producer.__enter__.return_value = producer
    calls = []

    def confirm(*, timeout):
        assert timeout == 15
        if publish_fails:
            raise RuntimeError("quarantine broker unavailable")
        calls.append("quarantine")

    producer.send.return_value.get.side_effect = confirm
    consumer.commit.side_effect = lambda offsets: calls.append(offsets[partition].offset)
    monkeypatch.setattr(kafka, "KafkaConsumer", lambda *_args, **_kwargs: consumer)
    monkeypatch.setattr(kafka, "KafkaProducer", lambda **_kwargs: producer)

    handler = MagicMock()
    with pytest.raises(RuntimeError, match="quarantine broker unavailable|fixture stopped"):
        consume("fixture", "flood-grid-test", handler)

    args, kwargs = producer.send.call_args
    assert args == (REJECTED_TOPIC,)
    assert kwargs["key"] == f"{TOPIC}:0:12".encode()
    payload = json.loads(kwargs["value"])
    assert b64decode(payload["key_b64"]) == record.key
    assert b64decode(payload["value_b64"]) == record.value
    assert payload["consumer_group"] == "flood-grid-test"
    handler.assert_not_called()
    assert calls == ([] if publish_fails else ["quarantine", 13])


def test_grid_consumer_ignores_only_the_other_known_weather_source():
    assert grid_event(b'{"source_id":"tomorrow_io"}') is None
    with pytest.raises(TypeError):
        grid_event(b"[]")
    for payload in (b"{}", b'{"kind":"unknown"}'):
        with pytest.raises(ValueError):
            grid_event(payload)


@pytest.mark.parametrize("terminal", [True, False])
def test_consumer_quarantines_bad_receipt_evidence_and_retries_storage_failures(monkeypatch, terminal):
    kafka = pytest.importorskip("kafka")
    partition = kafka.TopicPartition(TOPIC, 0)
    event_id = "e" * 64
    event = {"kind": "grid", "schema_version": 1, "event_type": TOPIC, "source_key": "pdir_now",
             "source_id": "pdir_now", "product": "pdir_now_hourly", "event_id": event_id,
             "receipt_uri": f"s3://staging/weather/grid-live/v1/{event_id}.json"}
    record = SimpleNamespace(topic=TOPIC, partition=0, offset=12, key=None, value=json.dumps(event).encode())
    consumer = MagicMock()
    consumer.__enter__.return_value = consumer
    consumer.poll.side_effect = [{partition: [record]}, TimeoutError("fixture complete")]
    producer = MagicMock()
    producer.__enter__.return_value = producer
    monkeypatch.setattr(kafka, "KafkaConsumer", lambda *_args, **_kwargs: consumer)
    monkeypatch.setattr(kafka, "KafkaProducer", lambda **_kwargs: producer)
    failure = InvalidGridReceipt("invalid stored grid receipt") if terminal else TimeoutError("storage timeout")
    handle = MagicMock(side_effect=failure)

    with pytest.raises(TimeoutError, match="fixture complete" if terminal else "storage timeout"):
        consume("fixture", "flood-grid-archive-test", handle)

    handle.assert_called_once_with(event)
    assert producer.send.call_count == consumer.commit.call_count == int(terminal)


def test_consumer_stops_when_a_committed_offset_has_expired(monkeypatch):
    kafka = pytest.importorskip("kafka")
    partition = kafka.TopicPartition(TOPIC, 0)
    consumer = MagicMock()
    consumer.__enter__.return_value = consumer
    consumer.poll.side_effect = kafka.errors.OffsetOutOfRangeError({partition: 15})
    monkeypatch.setattr(kafka, "KafkaConsumer", lambda *_args, **kw: consumer)

    handle = MagicMock()
    with pytest.raises(kafka.errors.OffsetOutOfRangeError):
        consume("fixture", "grid-archive-expired", handle)

    handle.assert_not_called()
    consumer.seek_to_beginning.assert_not_called()
    consumer.commit.assert_not_called()


def test_cache_rebuild_persists_rewind_before_setting_redis_marker(monkeypatch):
    kafka = pytest.importorskip("kafka")
    redis_lib = pytest.importorskip("redis")
    redis = MagicMock()
    redis.__enter__.return_value = redis
    redis.exists.return_value = 0
    consumer = MagicMock()
    first = kafka.TopicPartition(TOPIC, 0)
    second = kafka.TopicPartition(TOPIC, 1)
    consumer.assignment.return_value = {first, second}
    consumer.offsets_for_times.return_value = {first: SimpleNamespace(offset=4), second: None}
    consumer.end_offsets.return_value = {second: 12}

    def check_rewind(_bootstrap, _group, _handle, *, reset):
        consumer.commit.side_effect = RuntimeError("Kafka unavailable")
        with pytest.raises(RuntimeError, match="Kafka unavailable"):
            reset(consumer)
        redis.set.assert_not_called()

        def rewind(offsets):
            redis.set.assert_not_called()
            assert {part: item.offset for part, item in offsets.items()} == {first: 4, second: 12}

        consumer.commit.side_effect = rewind
        assert reset(consumer)
        redis.set.assert_called_once_with(_RECOVERY_KEY, "1")

    monkeypatch.setattr(redis_lib.Redis, "from_url", lambda *args, **kwargs: redis)
    monkeypatch.setattr(kafka, "KafkaProducer", MagicMock())
    monkeypatch.setattr("flashflood_data.live.grid_services.consume", check_rewind)
    run_worker("fixture", "redis://fixture")


def test_worker_rejects_receipt_from_different_registered_grid(monkeypatch):
    receipt = GridReceipt.model_construct(row=SimpleNamespace(selection_json=json.dumps({
        "spatial_scope_id": "requested", "source_grid_version": "g1",
        "cell_selection_digest": "digest",
    })))
    monkeypatch.setattr("flashflood_data.live.grid_worker.load_event_receipt", lambda *_: receipt)
    runtime = MagicMock()
    runtime.root = Path.cwd()
    runtime.read_source_grid.return_value = SimpleNamespace(
        scope_id="current", source_grid_version="g1", cell_selection_digest="digest",
    )

    with pytest.raises(InvalidGridReceipt, match="current grid or AOI"):
        GridWorker(runtime).process({"scope_id": "requested"}, None, None)

    runtime.bronze_service.assert_not_called()


def gfs(lead, values, *, origin=0):
    return {
        "source_id": "gfs_surface", "source_product": "noaa_gfs_surface_flux",
        "window_start": START + timedelta(hours=origin),
        "window_end": START + timedelta(hours=lead),
        "valid_time": START + timedelta(hours=lead),
        "model_run_time": START, "cell_indices": [1, 2], "values": values,
        "variable": "surface_runoff", "unit": "kg/m2", "value_kind": "forecast_accumulation",
    }


def test_runoff_uses_preceding_lead_in_same_accumulation_block():
    rows = hourly_cells([gfs(2, [5, 1]), gfs(1, [3, 2]), gfs(7, [1, 4], origin=6)])
    assert [row["values"] for row in rows] == [[3, 2], [2, None], [1, 4]]
    assert rows[-1]["window_start"] == START + timedelta(hours=6)
    assert rows[1]["model_run_time"] == START
    assert hourly_cells([gfs(2, [5, 1])])[0]["values"] == [None, None]


@pytest.mark.parametrize(("source", "product", "unit", "kind"), [
    ("gsmap", "gauge_now_v8", "mm/h", "rate"),
    ("pdir_now", "pdir_now_hourly", "mm", "interval_sum"),
])
def test_rain_keeps_exact_hour_window_and_difference_between_missing_and_zero(source, product, unit, kind):
    start = START + timedelta(minutes=30 if source == "gsmap" else 0)
    row = {
        "source_id": source, "source_product": product, "window_start": start,
        "window_end": start + timedelta(hours=1), "valid_time": start + timedelta(hours=1),
        "unit": unit, "value_kind": kind, "cell_indices": [1, 2], "values": [0, None],
        "variable": "precipitation",
    }
    (result,) = hourly_cells([row])
    assert (result["window_start"], result["window_end"], result["values"]) == (
        start, start + timedelta(hours=1), [0, None],
    )
    assert basin_values(result, {"A": {1: 0.9, 2: 0.1}, "B": {2: 1}, "C": {}}, 0.8) == {
        "A": {"value_mm": 0.0, "coverage": 0.9},
        "B": {"value_mm": None, "coverage": 0.0},
        "C": {"value_mm": None, "coverage": 0.0},
    }


def test_archive_uses_original_run_on_duplicate_delivery():
    event = {"event_id": "e" * 64, "source_key": "pdir_now", "receipt_uri": "fixture"}
    requests = []

    def transport(request):
        requests.append((request.method, request.url.path))
        if request.method == "POST":
            document = json.loads(request.content)
            assert document["conf"] == {"mode": "ingest_manifest", "grid_receipt_uri": "fixture"}
            return httpx.Response(200, json={"state": "success"})
        if len(requests) == 1:
            return httpx.Response(404)
        return httpx.Response(200, json={"state": "success"})

    with httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(transport)) as client:
        archive = AirflowArchive(client, "user", "password")
        archive.archive(event)
        archive.archive(event)
    assert [method for method, _ in requests] == ["GET", "POST", "GET"]
    assert requests[0][1] == requests[2][1]


def test_archive_retries_ambiguous_airflow_post_with_same_run_id(monkeypatch):
    event = {"event_id": "a" * 64, "source_key": "gsmap_now", "receipt_uri": "fixture"}
    gets = []
    posts = []
    monkeypatch.setattr("flashflood_data.live.grid_services.time.sleep", lambda _seconds: None)

    def transport(request):
        if request.method == "GET":
            gets.append(request.url.path)
            return httpx.Response(404 if len(gets) == 1 else 200, json={"state": "success"})
        posts.append(json.loads(request.content)["dag_run_id"])
        if len(posts) == 1:
            raise httpx.ReadTimeout("reply lost after creation", request=request)
        if len(posts) == 2:
            return httpx.Response(503)
        return httpx.Response(409)

    with httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(transport)) as client:
        AirflowArchive(client, "user", "password").archive(event)
    assert len(posts) == 3 and len(set(posts)) == 1
    assert gets[0] == gets[1] and gets[0].endswith(posts[0])
