import asyncio
import json
from contextlib import aclosing
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from flashflood_data.live.state import cache_group, provisional_lookup_key
from flashflood_data.serving.live.repository import PRODUCT, read_forecast

pytest.importorskip("fastapi")
pytest.importorskip("redis")

from flashflood_data.serving.live.api import _watch

ID = "a" * 64


class FakeRedis:
    def __init__(self):
        self.entries = {}

    async def get(self, key):
        return self.entries.get(key)


def _seed(redis):
    group = cache_group("pilot", PRODUCT, "point")
    expiry = datetime.now(UTC) + timedelta(minutes=1)
    pointer = {"provisional_id": ID, "expires_at": expiry.isoformat()}
    document = {**pointer, "scope_id": "pilot", "source_id": "tomorrow_io", "product": PRODUCT,
                "location_id": "point", "forecast_revision_id": "b" * 64,
                "generated_at": expiry.isoformat(), "window_start": expiry.isoformat(),
                "window_end": expiry.isoformat(), "forecast": [{"rainfall_mm": 0}]}
    revision = f"{group}:revision:{ID}"
    redis.entries[revision] = json.dumps(document)
    redis.entries[f"{group}:latest"] = json.dumps(pointer)
    redis.entries[f"{group}:last"] = json.dumps(pointer)
    redis.entries[provisional_lookup_key(ID)] = revision
    return group


def test_read_latest_and_revision_then_expiry():
    async def scenario():
        redis = FakeRedis()
        absent = await read_forecast(redis, scope_id="pilot", location_id="point")
        assert absent["status"] == "NO_DATA"
        group = _seed(redis)
        latest = await read_forecast(redis, scope_id="pilot", location_id="point")
        pinned = await read_forecast(redis, scope_id="pilot", location_id=None, provisional_id=ID)
        assert latest == pinned and latest["status"] == "PROVISIONAL"
        cross_scope = await read_forecast(redis, scope_id="other", location_id=None, provisional_id=ID)
        assert cross_scope["status"] == "NO_DATA"
        del redis.entries[f"{group}:latest"]
        del redis.entries[f"{group}:revision:{ID}"]
        stale = await read_forecast(redis, scope_id="pilot", location_id="point")
        assert stale == {"status": "STALE", "forecast": None}

    asyncio.run(scenario())


def test_sse_discovery_announces_current_revision():
    async def scenario():
        async def is_disconnected():
            return False

        redis = FakeRedis()
        _seed(redis)
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(redis=redis)),
                                  is_disconnected=is_disconnected)
        async with aclosing(_watch(request, "pilot", "point")) as stream:
            message = await anext(stream)
            assert message.startswith("event: provisional.updated\n")
            data = json.loads(message.split("data: ", 1)[1])
            assert data["provisional_id"] == ID
            assert "forecast" not in data

    asyncio.run(scenario())


def test_monitoring_points_only_lists_configured_basin():
    from httpx import ASGITransport, AsyncClient

    from flashflood_data.serving.live.api import app

    async def scenario():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            route = "/api/v1/live/points"
            configured = await client.get(route, params={"basin_id": "4120068000"})
            assert configured.status_code == 200
            assert configured.json() == {"points": [
                {"scope_id": "sonla-pilot", "location_id": "sonla-pilot-01"},
            ]}
            unknown = await client.get(route, params={"basin_id": "unconfigured"})
            assert unknown.status_code == 200
            assert unknown.json() == {"points": []}
            all_points = await client.get(route)
            assert all_points.json() == {"points": [
                {"scope_id": "sonla-pilot", "basin_id": "4120068000", "location_id": "sonla-pilot-01"},
            ]}

    asyncio.run(scenario())


def test_open_session_uses_configured_point_and_reuses_open_session(tmp_path, monkeypatch):
    from httpx import ASGITransport, AsyncClient

    from flashflood_data.live import monitoring
    from flashflood_data.serving.live import session_api
    from flashflood_data.serving.live.api import app

    ledger = tmp_path / "pilot.sqlite"
    monitoring.initialize(ledger)
    mapping = tmp_path / "points.json"
    mapping.write_text(json.dumps([{
        "basin_id": "420001", "location_id": "other-point", "latitude": 21.4, "longitude": 103.5,
        "basin_version": "v1", "sampling_version": "v1", "weight": 1,
    }]))
    monkeypatch.setattr(session_api, "POINT_MAPPING", mapping)
    monkeypatch.setenv("LIVE_MONITOR_LEDGER", str(ledger))
    monkeypatch.setenv("LIVE_MONITOR_OPERATOR_TOKEN", "fixture-only")

    async def in_process(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(session_api.asyncio, "to_thread", in_process)

    async def scenario():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            route = "/api/v1/live/sessions"
            headers = {"Authorization": "Bearer fixture-only"}
            data = {"basin_id": "420001", "location_id": "other-point"}
            missing = await client.post(route, json={**data, "basin_id": "wrong"}, headers=headers)
            assert missing.status_code == 404
            first = await client.post(route, json=data, headers=headers)
            second = await client.post(route, json=data, headers=headers)
            assert first.status_code == second.status_code == 201
            assert first.json() == second.json()
            now = datetime.now(UTC)
            assert len(monitoring.sessions(ledger, now)) == 1
            job = monitoring.reserve_due_poll(ledger, now)
            assert (job["location_id"], job["latitude"], job["longitude"]) == ("other-point", 21.4, 103.5)

    asyncio.run(scenario())


def test_operator_token_required_to_open_and_close_pilot_session(tmp_path, monkeypatch):
    from httpx import ASGITransport, AsyncClient

    from flashflood_data.live.monitoring import initialize
    from flashflood_data.serving.live import session_api
    from flashflood_data.serving.live.api import app

    ledger = tmp_path / "pilot.sqlite"
    initialize(ledger)
    monkeypatch.setenv("LIVE_MONITOR_LEDGER", str(ledger))
    monkeypatch.setenv("LIVE_MONITOR_OPERATOR_TOKEN", "fixture-only")

    async def in_process(function, *args, **kwargs):
        return function(*args, **kwargs)

    monkeypatch.setattr(session_api.asyncio, "to_thread", in_process)
    async def scenario():
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            route = "/api/v1/live/sessions"
            assert (await client.post(route)).status_code == 403
            headers = {"Authorization": "Bearer fixture-only"}
            started = await client.post(route, headers=headers)
            assert started.status_code == 201
            identifier = started.json()["session_id"]
            active = (await client.get(route, headers=headers)).json()["sessions"]
            assert [row["status"] for row in active] == ["QUEUED"]
            assert (await client.delete(f"{route}/{identifier}", headers=headers)).status_code == 204
            closed = (await client.get(route, headers=headers)).json()["sessions"]
            assert [row["status"] for row in closed] == ["CLOSED"]

    asyncio.run(scenario())
