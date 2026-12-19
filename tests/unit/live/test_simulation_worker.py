"""Exercise the real simulation clock, assessments, Redis transactions and retries."""

from uuid import uuid4

import pytest

from flashflood_data.live import simulation as sim
from flashflood_data.live.simulation_worker import (
    TOPIC,
    frame_event,
    frame_key,
    process_frame,
    pump_commands,
)
from tests.unit.live.test_simulation import BASIN, DOWNSTREAM, pins, spec


@pytest.fixture
def redis():
    return pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)


@pytest.fixture
def session(redis, monkeypatch):
    monkeypatch.setattr(sim, "load_pins", lambda scenario: pins())
    scenario = spec()
    ready = sim.create_session(redis, scenario)
    assert sim.create_session(redis, scenario) == ready
    assert ready["cn_ii"][BASIN] == 80
    with pytest.raises(ValueError):
        sim.create_session(redis, spec(request_id=scenario.request_id, seconds_per_hour=17))
    return sim.read_session(redis, ready["simulation_id"])


def test_isolated_keys_and_transport():
    assert frame_key("sim-a", 1) == "floodlake:sim:v1:{sim-a}:frame:1"
    assert frame_key("sim-a", 1) != frame_key("sim-b", 1)
    assert TOPIC == "floodlake.simulation.rain.v1"


def test_duplicates_and_late_correction_rebuild_immutable_history(redis, session):
    sid = session["simulation_id"]
    first = frame_event(session, 1)
    partial = process_frame(session, frame_event(session, 2), redis)
    assert partial["basins"][BASIN]["rainfall"]["3"]["value_mm"] is None
    assert partial["basins"][BASIN]["excess"]["value_mm"] is None
    process_frame(session, first, redis)
    frame = sim.get_frame(redis, sid, 2)
    assert frame["basins"][BASIN]["rainfall"]["3"]["value_mm"] == 61.0
    assert frame["basins"][BASIN]["rainfall_excess_policy"]["priority_level"] == "PRIORITY_REVIEW"
    assert frame["basins"][DOWNSTREAM]["upstream"]
    assert len(frame["basins"]) == 179
    assert sim.get_session(redis, sid)["sequence"] == 2
    process_frame(session, first, redis)
    assert sim.get_frame(redis, sid, 2) == frame
    with pytest.raises(ValueError):
        process_frame(session, {**first, "rainfall_mm": {BASIN: 0}}, redis)
    correction = {**first, "event_id": "fix", "input_revision": 2, "rainfall_mm": {BASIN: 0}}
    process_frame(session, correction, redis)
    latest = sim.get_frame(redis, sid, 2)
    assert latest["basins"][BASIN]["rainfall"]["3"]["value_mm"] == 60.0
    assert latest["revision"] != frame["revision"]
    assert sim._read(redis, sim.sim_key(sid, "state"))["revision"] == latest["revision"]
    process_frame(session, {**first, "event_id": "stale"}, redis)
    process_frame(session, {**correction, "event_id": "noop", "input_revision": 3}, redis)
    assert sim.get_frame(redis, sid, 2) == latest
    frozen = sim.gold_frame(redis, sid, 2, frame["revision"])
    assert sim.recompute_gold_frame(frozen) == frame["basins"]
    assert frozen["basins"] == frame["basins"]
    assert all(0 < redis.ttl(key) <= 86400 for key in redis.scan_iter())


def test_pdir_copy_keeps_gaps_and_missing_graph(redis, monkeypatch):
    from flashflood_data.live.threshold_worker import TrialWorker

    scenario = spec(source="pdir_copy", dry_background=False, rainfall_mm={})
    row = {"basin_id": BASIN, "window_end": scenario.start.isoformat(), "value": 9.0,
           "coverage": 0.99, "available_at": "2026-12-18T02:00:00Z", "source_slice_id": "real"}
    monkeypatch.setattr(TrialWorker, "_curve_numbers", lambda _: pins()["curve_numbers"])
    monkeypatch.setattr(TrialWorker, "_silver_rain", lambda *_: (
        "42", [row, {**row, "basin_id": DOWNSTREAM, "coverage": 0.1}],
    ))
    monkeypatch.delenv("NEO4J_PASSWORD", raising=False)
    sid = sim.create_session(redis, scenario)["simulation_id"]
    session = sim.read_session(redis, sid)
    event = frame_event(session, 1)
    result = process_frame(session, event, redis)
    assert result["upstream_status"] == "UNAVAILABLE"
    assert result["basins"][BASIN]["rainfall"]["1"]["value_mm"] == 9
    assert result["basins"][BASIN]["rainfall"]["3"]["value_mm"] is None
    assert result["basins"][DOWNSTREAM]["confidence"] == "NO_DATA"
    assert sim.gold_frame(redis, sid, 1, result["revision"])["weather_snapshot_id"] == "42"
    with pytest.raises(ValueError):
        process_frame(session, {**event, "event_id": "fake", "rainfall_mm": {BASIN: 0}}, redis)


def test_simulation_clock_and_commands(redis, session):
    sid = session["simulation_id"]
    sent = []

    def send(key, event):
        assert key == sid
        sent.append(event)

    request_id = str(uuid4())
    sim.command_session(redis, sid, "step", None, request_id)
    pump_commands(redis, send, now=1)
    process_frame(session, sent[0], redis, now=1)
    sim.command_session(redis, sid, "step", None, request_id)
    pump_commands(redis, send, now=11)
    assert len(sent) == 1
    assert sim.get_session(redis, sid)["status"] == "paused"
    sim.command_session(redis, sid, "resume", None, str(uuid4()))
    pump_commands(redis, send, now=12)
    process_frame(session, sent[1], redis, now=12)
    pump_commands(redis, send, now=21)
    assert len(sent) == 2
    sim.command_session(redis, sid, "pause", None, str(uuid4()))
    pump_commands(redis, send, now=22)
    assert len(sent) == 2
    sim.command_session(redis, sid, "resume", None, str(uuid4()))
    pump_commands(redis, send, now=23)
    process_frame(session, sent[2], redis, now=23)
    assert sim.get_session(redis, sid)["status"] == "completed"
