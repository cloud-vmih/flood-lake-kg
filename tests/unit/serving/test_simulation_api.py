import json
from uuid import uuid4

import httpx
import pytest
from redis import ConnectionError as RedisConnectionError

redis = pytest.importorskip("fakeredis")
pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from flashflood_data.live.simulation import sim_key
from flashflood_data.live.simulation_dispatch import dispatch_once
from flashflood_data.serving.live import simulation_api as api

SID = "sim-" + "a" * 32
BASE = "/api/v1/simulations"
AUTH = {"Authorization": "Bearer local"}


def key(suffix):
    return sim_key(SID, suffix)


@pytest.fixture()
def store(monkeypatch):
    db = redis.FakeRedis(decode_responses=True)
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "true")
    monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "true")
    monkeypatch.setenv("LIVE_SIMULATION_OPERATOR_TOKEN", "local")
    monkeypatch.setattr(api, "store", lambda: db)
    db.set(
        key("session"),
        json.dumps(
            {
                "simulation_id": SID,
                "spec": {
                    "start": "2026-12-18T00:00:00Z",
                    "hours": 2,
                    "seconds_per_hour": 1,
                    "impact_steps": [1],
                },
                "curve_numbers": {},
                "basin_ids": [],
                "source": "synthetic",
                "thresholds": {},
                "basin_version": "b",
                "graph_version": "g",
                "run_mode": "simulation",
                "label": "test",
            }
        ),
    )
    db.set(key("state"), '{"sequence":1,"status":"paused"}')
    db.set(key("frame:1"), '{"sequence":1,"revision":"r1"}')
    return db


def test_simulation_commands_and_missing_frames(store, monkeypatch):
    with TestClient(api.app) as client:
        uri = f"{BASE}/{SID}"
        payload = {"command": "request_impact", "sequence": 1, "request_id": str(uuid4())}
        assert client.post(uri + "/commands", json=payload).status_code == 403
        assert client.get(uri + "/frames/2").status_code == 404
        for _ in range(2):
            state = client.post(uri + "/commands", json=payload, headers=AUTH).json()
            assert state["impacts"]["1"]["attempt"] == 1
        monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "false")
        assert client.post(uri + "/commands", json=payload, headers=AUTH).status_code == 409
        monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "false")
        assert client.get(uri).status_code == 404
        assert client.get(BASE + "/capabilities").json()["enabled"] is False


def test_simulation_readiness_distinguishes_disabled_and_unreachable_redis(store, monkeypatch):
    class Offline:
        def ping(self):
            raise RedisConnectionError("Redis temporarily unavailable")

    with TestClient(api.app) as client:
        assert client.get("/ready").json() == {"status": "OK"}
        monkeypatch.setattr(api, "store", Offline)
        result = client.get("/ready")
        assert result.status_code == 503
        assert result.json() == {"status": "DOWN", "reason_code": "redis_unavailable"}
        monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "false")
        assert client.get("/ready").json() == {"status": "DISABLED"}


class Airflow:
    def __init__(self):
        self.runs = {}
        self.posted = []

    def request(self, method, path, **kw):
        request = httpx.Request(method, "http://api/" + path)
        if method == "POST":
            payload = kw["json"]
            self.posted.append(payload)
            path += "/" + payload["dag_run_id"]
            self.runs[path] = "queued"
        return httpx.Response(
            200 if path in self.runs else 404, request=request, json={"state": self.runs.get(path)}
        )


def test_two_dags_recover_without_duplicate_trigger(store):
    airflow = Airflow()
    dispatch_once(store, airflow)
    dispatch_once(store, airflow)
    assert len(airflow.posted) == 1
    (path,) = airflow.runs
    assert "gold_live_assessment" in path
    airflow.runs[path] = "success"
    store.set(
        key("assessment:1:r1"),
        json.dumps(
            {
                "assessment_set_id": "a",
                "graph_version": "g",
                "target_time": "t",
                "as_of_time": "now",
            }
        ),
    )
    dispatch_once(store, airflow)
    dispatch_once(store, airflow)
    assert len(airflow.posted) == 2
    assert airflow.posted[1]["conf"]["assessment_set_id"] == "a"
    assert airflow.posted[1]["conf"]["simulation_id"] == SID
    last = list(airflow.runs)[-1]
    assert "gold_impact_and_publish" in last
    airflow.runs[last] = "success"
    store.set(key("release:1:r1"), '{"release_id":"p1"}')
    dispatch_once(store, airflow)
    assert json.loads(store.hget(key("impacts"), "1"))["release_id"] == "p1"
    store.set(key("frame:1"), '{"sequence":1,"revision":"r2"}')
    dispatch_once(store, airflow)
    assert airflow.posted[-1]["conf"]["revision"] == "r2"
    assert len(airflow.posted) == 3


def test_failed_impact_retry_and_cancellation(store):
    airflow = Airflow()
    dispatch_once(store, airflow)
    (path,) = airflow.runs
    airflow.runs[path] = "failed"
    dispatch_once(store, airflow)
    assert json.loads(store.hget(key("impacts"), "1"))["status"] == "failed"
    api.queue_impact(store, SID, 1, str(uuid4()))
    assert json.loads(store.hget(key("impacts"), "1"))["attempt"] == 2
    store.set(key("state"), '{"sequence":1,"status":"stopped"}')
    dispatch_once(store, airflow)
    assert json.loads(store.hget(key("impacts"), "1"))["status"] == "cancelled"
    assert len(airflow.posted) == 1


def test_late_event_notifies_at_same_cursor(store):
    before = api._notification(store, SID)
    store.hset(key("committed"), "revision-two", "now")
    assert api._notification(store, SID) != before


def test_preview_api_checks_frame_before_and_after_read(store, monkeypatch):
    revision = "a" * 64
    signature = {"simulation_id": SID, "sequence": 1, "revision": revision, "graph_version": "g",
                     "target_time": "2026-12-18T00:00:00Z"}
    store.set(key("frame:1"), json.dumps(signature))
    store.hset(key("previews"), "1", json.dumps({**signature, "status": "PROVISIONAL", "basins": {}}))
    store.hset(key("impacts"), "1", json.dumps({"status":"queued", "revision":revision}))
    uri = f"{BASE}/{SID}/previews/1/{revision}"
    body = {"action":"points", "target_time":signature["target_time"]}
    headers = {"X-Simulation-ID":SID}
    with TestClient(api.app) as client:
        assert client.post(uri, json=body, headers={"X-Simulation-ID":"sim-"+"b"*32}).status_code == 409
        assert client.post(uri, json={**body, "target_time":"2026-12-18T10:00:00Z"}, headers=headers).status_code == 409
        monkeypatch.setattr(api, "read_preview", lambda *a: {"points":[]})
        result = client.post(uri, json=body, headers=headers).json()
        assert result["preview_id"] == "preview-1-" + revision
        assert result["result_stage"] == "PROVISIONAL" and "release_id" not in result

        def publish(*args):
            store.hset(key("impacts"), "1", json.dumps({"status":"published","revision":revision}))
            return {"points":[]}

        monkeypatch.setattr(api, "read_preview", publish)
        assert client.post(uri, json=body, headers=headers).status_code == 409
        assert client.post(uri, json=body, headers=headers).status_code == 409
