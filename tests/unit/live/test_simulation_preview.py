import json
from uuid import uuid4

import pytest

from flashflood_data.live import simulation as sim
from flashflood_data.live.simulation_dispatch import queue_impact
from flashflood_data.live.simulation_preview import preview_once
from flashflood_data.live.simulation_worker import frame_event, process_frame
from tests.unit.live.test_simulation import BASIN, pins, spec


def test_preview_follows_revision_and_is_never_published(monkeypatch):
    db = pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)
    monkeypatch.setattr(sim, "load_pins", lambda _: pins())
    sid = sim.create_session(db, spec(impact_steps=[]))["simulation_id"]
    session = sim.read_session(db, sid)
    sim.command_session(db, sid, "start", None, str(uuid4()))
    source = frame_event(session, 1)
    frame = process_frame(session, source, db)
    assert not preview_once(db, lambda _: pytest.fail("unselected"))
    queue_impact(db, sid, 1)
    result = {BASIN: {"facility_count": 17}}
    assert preview_once(db, lambda _: result)
    assert not preview_once(db, lambda _: pytest.fail("already computed"))
    visible = sim.get_session(db, sid)["frame"]["preview"]
    assert visible["revision"] == frame["revision"]
    assert visible["basins"] == result and "release_id" not in visible
    assert sim.get_session(db, sid)["impacts"]["1"]["status"] == "queued"
    assert sim.get_session(db, sid)["impacts"]["1"]["preview_ready"] is True
    preview_key = sim.sim_key(sid, "previews")
    db.hset(preview_key, "1", json.dumps({**visible, "target_time": "2000-01-01T00:00:00Z"}))
    assert not sim.get_session(db, sid)["impacts"]["1"].get("preview_ready")
    db.hset(preview_key, "1", json.dumps(visible))
    revised = {**source, "rainfall_mm": {BASIN: 25}, "event_id": "revision-2", "input_revision": 2}
    second = process_frame(session, revised, db)
    assert "preview" not in sim.get_frame(db, sid, 1)
    queue_impact(db, sid, 1)
    assert not sim.get_session(db, sid)["impacts"]["1"].get("preview_ready")
    assert preview_once(db, lambda _: result)
    assert sim.get_frame(db, sid, 1)["preview"]["revision"] == second["revision"]
    db.hset(
        sim.sim_key(sid, "impacts"),
        "1",
        json.dumps({"status": "published", "revision": second["revision"]}),
    )
    assert "preview" not in sim.get_frame(db, sid, 1)


def test_publication_during_kg_query_discards_early_result(monkeypatch):
    db = pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)
    monkeypatch.setattr(sim, "load_pins", lambda _: pins())
    sid = sim.create_session(db, spec(impact_steps=[]))["simulation_id"]
    session = sim.read_session(db, sid)
    sim.command_session(db, sid, "start", None, str(uuid4()))
    process_frame(session, frame_event(session, 1), db)
    queue_impact(db, sid, 1)

    def finish_before_preview(frame):
        db.hset(
            sim.sim_key(sid, "impacts"),
            "1",
            json.dumps(
                {
                    "status": "published",
                    "revision": frame["revision"],
                    "release_id": "final",
                }
            ),
        )
        return {BASIN: {"facility_count": 3}}

    assert not preview_once(db, finish_before_preview)
    assert not db.exists(sim.sim_key(sid, "previews"))
    assert "preview" not in sim.get_frame(db, sid, 1)
