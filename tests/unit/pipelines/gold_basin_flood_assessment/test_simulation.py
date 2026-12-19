"""December demo assessments must reproduce the Live calculation and stay scoped."""

import json
from datetime import datetime, timedelta

import pytest

from flashflood_data.live import simulation
from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import prepare_sets
from flashflood_data.pipelines.gold_impact.assessment import current_assessment
from tests.unit.live.test_simulation import BASIN, pins, spec


def demo_frame():
    scenario = spec(start="2027-12-18T01:00:00Z")
    session = simulation.prepare_session(scenario, pins())
    target = scenario.start + timedelta(hours=1)
    rain = {
        (target - timedelta(hours=offset)).isoformat(): {
            basin: float((60, 1)[offset]) if basin == BASIN and offset < 2 else 0.0
            for basin in session["basin_ids"]
        } for offset in range(48)
    }
    frame = dict(session, sequence=2, revision="a"*64, target_time=target.isoformat(),
                 frame_id="frame-2", source_inputs=[], weather_snapshot_id=None, rainfall_mm=rain)
    frame["basins"] = simulation.recompute_gold_frame(frame)
    return frame


def test_december_assessment_routes_only_in_its_own_simulation():
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation

    frame = demo_frame()
    plan, rows = plan_simulation(frame)
    with pytest.raises(ValueError):
        AssessmentRequest.model_validate(plan["request"])
    batch, = prepare_sets(plan, rows)
    assert len(batch.rows) == 179
    row = next(row for row in batch.rows if row["basin_id"] == BASIN)
    assert row["priority_level"] == "PRIORITY_REVIEW"
    assert row["data_status"] == "OK" and row["runoff_mm"] is None
    assert row["threshold_version"] is None
    assert row["target_time"] == datetime.fromisoformat("2027-12-18T02:00:00Z")
    classification = json.loads(row["source_refs"])["classification"]
    assert classification["reference_status"] == "assumed"
    assert classification["policy_id"] == "live-simulation-v1"
    assert "reference_set_id" not in classification
    assert set(classification["rainfall"]) == {"1", "3", "6"}
    scope = {key: frame[key] for key in ("simulation_id", "revision", "graph_version", "sequence")}
    assert current_assessment(row, simulation=scope, allow_experimental_routing=True)["routing_ready"]
    with pytest.raises(ValueError):
        current_assessment(row, allow_experimental_routing=True)
    for key in scope:
        with pytest.raises(ValueError):
            current_assessment(row, simulation={**scope, key: "mismatch"})
    with pytest.raises(ValueError):
        prepare_sets(plan, [{**row, "simulation_id": "sim-b"} for row in rows])


def test_reject_changed_evidence_or_missing_scope():
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation

    frame = demo_frame()
    basins = dict(frame["basins"])
    changed = basins.pop(BASIN)
    for invalid in [
        dict(frame, basins=basins), dict(frame, basins={**basins, "wrong": changed}),
        dict(frame, graph_version=None), dict(frame, cn_snapshot=1), dict(frame, run_mode="operational"),
    ]:
        with pytest.raises(ValueError):
            plan_simulation(invalid)
    frame["basins"][BASIN]["rainfall"]["3"]["value_mm"] = 0
    with pytest.raises(ValueError):
        plan_simulation(frame)


def test_manual_request_requires_both_flags_and_excludes_other_parameters(monkeypatch):
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import manual_frame

    conf = {"run_mode": "simulation", "simulation_id": "sim-"+"1"*32, "sequence": 1, "revision": "b"*64}
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "true")
    monkeypatch.delenv("LIVE_SIMULATION_GOLD_ENABLED", raising=False)
    with pytest.raises(ValueError):
        manual_frame("manual", conf)
    monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "true")
    assert manual_frame("manual", conf).sequence == 1
    assert manual_frame("scheduled", {}) is None
    for kind, params in [
        ("manual", dict(conf, uri="s3://outside")),
        ("manual", dict(conf, simulation_id="other")),
        ("manual", dict(conf, run_mode="operational")),
        ("scheduled", conf),
    ]:
        with pytest.raises(ValueError):
            manual_frame(kind, params)


def test_mismatched_session_and_missing_cn():
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation

    frame = demo_frame()
    session = {key: frame[key] for key in ("simulation_id", "graph_version", "spec", "thresholds")}
    with pytest.raises(ValueError):
        plan_simulation(frame, dict(session, simulation_id="sim-" + "b" * 32))
    del frame["curve_numbers"][BASIN]
    frame["basins"] = simulation.recompute_gold_frame(frame)
    plan, rows = plan_simulation(frame, session)
    batch, = prepare_sets(plan, rows)
    row = next(row for row in batch.rows if row["basin_id"] == BASIN)
    assert row["data_status"] == "PARTIAL"
    assert row["excess_rainfall_mm"] is None and row["priority_level"] == "MONITOR"
