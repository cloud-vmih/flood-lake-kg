import asyncio
import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from flashflood_data.live import events, monitoring
from flashflood_data.live.state import cache_forecast
from flashflood_data.live.tomorrow_normalize import RejectedReceipt, normalize_receipt
from flashflood_data.storage.object_store import ObjectPublisher


class MemoryRaw:
    def __init__(self):
        self.objects = {}

    def exists(self, key):
        return key in self.objects

    def size(self, key):
        return len(self.read(key))

    def sha256(self, key):
        return sha256(self.read(key)).hexdigest()

    def read(self, key):
        return self.objects[key]

    def upload(self, path, key, metadata):
        self.objects[key] = Path(path).read_bytes()

    def copy(self, source, destination):
        self.objects[destination] = self.read(source)

    def delete(self, key):
        del self.objects[key]


def _save_poll(ledger, folder, now, indent, *, intervals=None):
    job = monitoring.reserve_due_poll(ledger, now)
    assert job is not None
    folder.mkdir()
    if intervals is None:
        intervals = [{
            "startTime": "2026-12-13T09:38:00Z", "values": {"rainIntensity": 0},
        }]
    payload = {"data": {"timelines": [{"timestep": "1m", "intervals": intervals}]}}
    (folder / "response.json").write_text(json.dumps(payload, indent=indent))
    (folder / "metadata.txt").write_text(
        f'request_id={job["request_id"]}\nlocation_id=point\nretrieved_at={now.isoformat()}\n'
        "source_id=tomorrow_io\nsource_version=v4\nproduct=precipitation_1min\n"
    )
    monitoring.finish_poll(ledger, job["request_id"], raw_dir=folder)


def test_restart_deduplicates_raw_and_retries_event(tmp_path, monkeypatch):
    ledger = tmp_path / "control.sqlite"
    raw = MemoryRaw()
    publisher = ObjectPublisher(raw, "raw")
    now = datetime(2026, 12, 13, 9, 35, tzinfo=UTC)
    monitoring.initialize(ledger)
    monitoring.open_session(ledger, basin_id="a", location_id="point", latitude=21.56,
                            longitude=103.60, interval_seconds=60, duration_seconds=900, now=now)
    _save_poll(ledger, tmp_path / "first", now, indent=None)
    _save_poll(ledger, tmp_path / "duplicate", now + timedelta(minutes=1), indent=2)

    def unavailable(*args):
        raise OSError("unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(events, "enqueue_archived_poll", unavailable)
        with pytest.raises(OSError, match="unavailable"):
            events.archive_pending_captures(ledger, publisher, scope_id="pilot")
    assert len(raw.objects) == 2
    assert monitoring.pending_events(ledger) == []


    archived = events.archive_pending_captures(ledger, publisher, scope_id="pilot")
    assert len(archived) == 2 and archived[0] == archived[1]
    assert len(raw.objects) == 2
    assert events.archive_pending_captures(ledger, publisher, scope_id="pilot") == []
    event = json.loads(monitoring.pending_events(ledger)[0])
    assert event["retrieved_at"] == now.isoformat()
    assert event["sha256"] == raw.sha256(event["payload_uri"].removeprefix("s3://"))

    def read_raw(uri):
        return raw.read(uri.removeprefix("s3://"))

    normalized = normalize_receipt(event, bucket="raw", read_raw=read_raw)
    assert normalized["forecast"][0]["rainfall_mm"] == 0
    assert normalized["forecast"][0]["object_id"] == event["object_id"]
    with pytest.raises(RejectedReceipt, match="checksum"):
        normalize_receipt(event, bucket="raw", read_raw=lambda _: b"corrupt")
    with pytest.raises(RejectedReceipt, match="URI"):
        normalize_receipt({**event, "payload_uri": "s3://elsewhere/object"},
                          bucket="raw", read_raw=unavailable)

    with pytest.raises(OSError, match="unavailable"):
        events.deliver_pending_events(ledger, unavailable)
    sent = []
    assert events.deliver_pending_events(ledger, lambda *args: sent.append(args)) == 1
    topic, key, document = sent[0]
    assert topic == events.TOPIC
    assert key == "tomorrow_io/precipitation_1min/point"
    assert json.loads(document)["event_id"] == event["event_id"]
    assert monitoring.pending_events(ledger) == []


def test_live_api_preserves_positive_zero_and_missing_rain(tmp_path, monkeypatch):
    pytest.importorskip("fastapi")
    pytest.importorskip("redis")
    from flashflood_data.serving.live.api import app

    now = datetime.now(UTC).replace(second=0, microsecond=0)
    ledger = tmp_path / "control.sqlite"
    raw = MemoryRaw()
    monitoring.initialize(ledger)
    monitoring.open_session(
        ledger, basin_id="a", location_id="point", latitude=21.56, longitude=103.60,
        interval_seconds=60, duration_seconds=900, now=now,
    )
    intervals = [
        {"startTime": (now + timedelta(minutes=minute)).isoformat(), "values": values}
        for minute, values in enumerate(({"rainIntensity": 12}, {"rainIntensity": 0}, {}), 1)
    ]
    _save_poll(ledger, tmp_path / "synthetic", now, indent=None, intervals=intervals)
    events.archive_pending_captures(ledger, ObjectPublisher(raw, "raw"), scope_id="pilot")
    event = json.loads(monitoring.pending_events(ledger)[0])
    result = normalize_receipt(
        event, bucket="raw", read_raw=lambda uri: raw.read(uri.removeprefix("s3://")),
    )

    entries = {}

    def cache_write(_script, keys, args):
        entries[keys[0]] = args[2]
        entries[keys[1]] = args[3]
        return "CACHED"

    assert cache_forecast(result, run_script=cache_write, now=now, max_age_seconds=300) == "CACHED"
    redis = AsyncMock()
    redis.get.side_effect = entries.get
    monkeypatch.setattr(app.state, "redis", redis, raising=False)

    async def request_forecast():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
        ) as client:
            return await client.get(
                "/api/v1/live/provisional", params={"scope_id": "pilot", "location_id": "point"},
            )

    response = asyncio.run(request_forecast())
    assert response.status_code == 200
    document = response.json()
    assert document["status"] == "PROVISIONAL"
    rows = document["forecast"]["forecast"]
    assert [row["rain_rate_mm_h"] for row in rows] == [12, 0, None]
    assert [row["rainfall_mm"] for row in rows] == [0.2, 0, None]
    assert [row["quality_status"] for row in rows] == ["PASS", "PASS", "NO_DATA"]
