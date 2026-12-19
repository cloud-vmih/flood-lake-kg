"""Simulation contracts use the committed Son La scope, including basin identities."""

from uuid import uuid4

import pytest

from flashflood_data.live.simulation import SimulationSpec, prepare_session
from flashflood_data.live.threshold_policy import read_reference

BASIN = "4120068000"
DOWNSTREAM = "4120069620"


def spec(**changes):
    return SimulationSpec.model_validate({
        "source": "synthetic", "start": "2026-12-18T01:00:00Z", "hours": 3,
        "rainfall_mm": {BASIN: [1.0, 60.0, 0.0]}, "dry_background": True,
        "seconds_per_hour": 10, "impact_steps": [2], "request_id": str(uuid4()), **changes,
    })


def pins():
    ref = read_reference()
    return {
        **{key: ref[key] for key in ("scope_id", "basin_version", "cn_snapshot", "cn_build_version")},
        "graph_version": "graph-1", "links": {DOWNSTREAM: [BASIN]},
        "curve_numbers": {
            basin: {"cn_ii": 80.0, "basin_id": basin, "cn_build_version": ref["cn_build_version"],
                    "quality_status": "passed", "coverage_fraction": 1.0}
            for basin in ref["thresholds"]
        },
    }


@pytest.mark.parametrize("change", [
    {"start": "2026-12-18T01:30:00Z"}, {"start": "2026-12-18T01:00:00"},
    {"start": "2026-12-18T08:00:00+07:00"}, {"dry_background": False},
    {"hours": 25}, {"hours": 0}, {"seconds_per_hour": 0}, {"impact_steps": [0]},
    {"impact_steps": [3, 3]}, {"impact_steps": [4]}, {"rainfall_mm": {BASIN: [1]}},
    {"rainfall_mm": {BASIN: [1, -1, 0]}}, {"rainfall_mm": {BASIN: [1, float("nan"), 0]}},
    {"rainfall_mm": {BASIN: [True, 0, 0]}}, {"rainfall_mm": {}}, {"source": "pdir_copy"},
    {"simulation_id": "sim-fake"}, {"request_id": "not-a-uuid"},
])
def test_reject_invalid_scenario(change):
    with pytest.raises(ValueError):
        spec(**change)


def test_prepared_session_freezes_assumptions_and_scope():
    scenario, data = spec(), pins()
    result = prepare_session(scenario, data)
    assert result["thresholds"]["rain_1h_mm"] == 0.5
    assert result["thresholds"]["status"] == "assumed"
    assert result["simulation_id"] != prepare_session(scenario, data)["simulation_id"]
    data["curve_numbers"][BASIN]["cn_ii"] = 1
    assert result["curve_numbers"][BASIN]["cn_ii"] == 80


def test_basin_id_and_cn_identity_must_match():
    with pytest.raises(ValueError):
        prepare_session(spec(rainfall_mm={"unknown": [0, 0, 0]}), pins())
    data = pins()
    data["curve_numbers"]["unexpected"] = data["curve_numbers"].pop(BASIN)
    with pytest.raises(ValueError):
        prepare_session(spec(), data)
    with pytest.raises(ValueError):
        prepare_session(spec(), {**pins(), "cn_snapshot": 1})
