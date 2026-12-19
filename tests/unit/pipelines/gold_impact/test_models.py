from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from flashflood_data.pipelines.gold_impact.models import ImpactConfig, ImpactRequest


def test_impact_request_normalizes_utc_and_rejects_future_road_status():
    request = ImpactRequest.model_validate({
        "assessment_set_id": "assessment-example",
        "target_time": "2026-12-08T14:00:00+07:00",
        "as_of_time": "2026-12-08T08:00:00Z",
    })
    assert request.target_time == datetime(2026, 12, 8, 7, tzinfo=UTC)
    with pytest.raises(ValidationError, match="road status time"):
        ImpactRequest.model_validate({
            **request.model_dump(), "road_status_time": "2026-12-08T09:00:00Z",
        })


def test_policy_identity_ignores_schedule_settings_but_changes_with_routing():
    policy = ImpactConfig()
    assert policy.fact_config() == policy.model_copy(update={
        "enable_operational_schedule": True, "reconcile_minutes": 30,
    }).fact_config()
    assert policy.fact_config() != policy.model_copy(update={
        "comparison_metric": "distance_m",
    }).fact_config()


def test_strict_policy_requires_both_flagged_levels_and_one_downstream_hop():
    with pytest.raises(ValidationError, match="requires avoidance"):
        ImpactConfig(avoid_levels=("PRIORITY_REVIEW",))
    with pytest.raises(ValidationError, match="single downstream hop"):
        ImpactConfig(downstream_max_hops=2)


def test_modes_are_exclusive_and_manual_simulation_has_exact_keys():
    from flashflood_data.pipelines.gold_impact.models import (
        ImpactRequest,
        SimulationImpactRequest,
        check_mode,
    )

    check_mode("simulation", "sim-a")
    for mode, identity in (("simulation", None), ("simulation", " "), ("other", None),
                           ("operational", "sim-a"), ("retrospective", "sim-b")):
        with pytest.raises(ValueError):
            check_mode(mode, identity)
    request = {"run_mode": "simulation", "simulation_id": "sim-" + "a"*32, "sequence": 2,
                   "revision": "e"*64, "target_time": "2027-12-01T00:00:00Z",
                   "as_of_time": "2026-12-01T00:00:00Z", "assessment_set_id": "assessment-set-" + "f"*64,
                   "graph_version": "graph-1"}
    assert SimulationImpactRequest(**request).target_time.year == 2027
    with pytest.raises(ValueError):
        ImpactRequest(**request)
    with pytest.raises(ValueError):
        SimulationImpactRequest(**request, road_status_time=request["target_time"])
