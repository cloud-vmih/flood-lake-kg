"""Run the worker and Gold writers against isolated Redis and local Iceberg."""

import json
from uuid import uuid4

import pytest

from flashflood_data.live import simulation as sim
from flashflood_data.live.simulation_worker import frame_event, process_frame
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation
from flashflood_data.shared.gold_impact_tables import BASIN_IMPACT, RELEASE
from flashflood_data.shared.quality import load_quality_policy
from tests.integration.pipelines.test_gold_impact_publish import ROOT, _coverage, _inputs, _outputs
from tests.unit.live.test_simulation import BASIN, DOWNSTREAM, pins, spec
from tools.calibration.cleanup_live_simulation import cleanup
from tools.calibration.verify_live_simulation import verify


@pytest.fixture
def demo(monkeypatch, tmp_path):
    db = pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)
    catalog, publisher, store, inputs = _inputs(tmp_path)
    store.list_files = lambda path: [key for key in store.objects if key.startswith(path + "/")]
    policy = load_quality_policy(ROOT / "config/quality/gold_basin_flood_assessment.yaml")
    selected = pins()
    selected["curve_numbers"][BASIN]["cn_ii"] = 75
    monkeypatch.setattr(sim, "load_pins", lambda _: selected)
    scenario = spec(rainfall_mm={BASIN: [0, 5, 30]}, impact_steps=[3])
    sid = sim.create_session(db, scenario)["simulation_id"]
    session = sim.read_session(db, sid)
    sim.command_session(db, sid, "start", None, str(uuid4()))
    for step, priority in enumerate(["NOT_FLAGGED", "MONITOR", "PRIORITY_REVIEW"], 1):
        result = process_frame(session, frame_event(session, step), db, emitted_at="2026-12-18T00:00:00Z")
        assert result["basins"][BASIN]["rainfall_excess_policy"]["priority_level"] == priority
    assert result["basins"][DOWNSTREAM]["upstream"]
    frame = sim.gold_frame(db, sid, 3, result["revision"])
    plan, rows = plan_simulation(frame)
    receipt = AssessmentPublisher(catalog, policy).publish(plan, rows, orchestrator_run_id="demo")
    release = {**inputs, "simulation_id": sid, "run_mode": "simulation",
               "assessment_set_ids": [receipt["sets"][0]["assessment_set_id"]],
               "revision": frame["revision"], "sequence": 3}
    release.update(
        scope_id=frame["scope_id"], graph_version=frame["graph_version"],
        basin_version=frame["basin_version"], target_times=[frame["target_time"]],
        as_of_time=frame["as_of_time"], road_status_time=frame["as_of_time"],
        expected_basin_keys=[[frame["target_time"], basin, frame["basin_version"]] for basin in frame["basin_ids"]],
    )
    outputs = _outputs()
    template, = outputs["gold.basin_impact"]
    outputs["gold.basin_impact"] = [
        dict(template, target_time=frame["target_time"], basin_id=basin, basin_version=frame["basin_version"])
        for basin in frame["basin_ids"]
    ]
    coverage = _coverage()
    coverage["covered_keys"][0][0] = frame["target_time"]
    publisher.publish_release(release, publisher.commit_impacts(release, outputs, coverage))
    return db, catalog, store, sid, inputs, publisher


def test_dry_run_and_targeted_cleanup_keep_replay_and_audit(demo):
    db, catalog, store, sid, inputs, publisher = demo
    replay = dict(inputs, fact_digest="b"*64, release_id="risk-release-"+"b"*64)
    publisher.publish_release(replay, publisher.commit_impacts(replay, _outputs(), _coverage()))
    before = verify(db, catalog, sid)
    assert before["frame_count"] == 3
    assert before["kafka_to_redis_seconds"]["samples"] == 3
    assert before["assessment_rows"] == 179
    assert cleanup(db, catalog, store, sid)["releases"] == [inputs["release_id"]]
    assert catalog.load_table(RELEASE).scan().count() == 2
    audit = catalog.load_table(("meta", "pipeline_runs")).scan().count()
    cleanup(db, catalog, store, sid, confirm=True, check_idle=lambda: None)
    assert catalog.load_table(("meta", "pipeline_runs")).scan().count() == audit
    assert catalog.load_table(("gold", "basin_flood_assessment")).scan().count() == 0
    assert catalog.load_table(BASIN_IMPACT).scan().count() == 1
    assert catalog.load_table(RELEASE).scan().count() == 1
    assert publisher.get_release(replay["release_id"])
    assert not list(db.scan_iter(match=sim.sim_key(sid, "*")))


def test_never_delete_during_writes_or_when_cross_referenced(demo):
    db, catalog, store, sid, inputs, publisher = demo
    with pytest.raises(ValueError):
        cleanup(db, catalog, store, "sim-*")
    key = sim.sim_key(sid, "impacts")
    db.hset(key, "3", json.dumps({"status": "assessing"}))
    with pytest.raises(ValueError):
        cleanup(db, catalog, store, sid, confirm=True, check_idle=lambda: None)
    db.delete(key)
    existing, = catalog.load_table(RELEASE).scan().to_arrow().to_pylist()
    replay = dict(inputs, fact_digest="c"*64, release_id="risk-release-"+"c"*64,
                  assessment_set_ids=existing["assessment_set_ids"])
    publisher.publish_release(replay, publisher.commit_impacts(replay, _outputs(), _coverage()))
    with pytest.raises(ValueError):
        cleanup(db, catalog, store, sid, confirm=True, check_idle=lambda: None)
    assert catalog.load_table(RELEASE).scan().count() == 2
