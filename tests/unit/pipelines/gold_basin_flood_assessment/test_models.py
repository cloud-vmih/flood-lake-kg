import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment.models import AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import prepare_sets


def request(**overrides):
    return AssessmentRequest.model_validate(
        {
            "start": "2022-06-24T00:00:00Z",
            "end": "2022-06-24T01:00:00Z",
            "as_of_time": "2026-12-04T00:00:00Z",
            **overrides,
        }
    )


def candidate(basin, target, rain):
    return {
        "basin_id": basin,
        "basin_version": "basin-v1",
        "target_time": target,
        "rainfall_mm": rain,
        "excess_rainfall_mm": None,
        "runoff_mm": 0.0,
        "data_status": "PARTIAL",
        "quality_status": "warning",
        "coverage_by_signal": {"rainfall": {"valid_hours": 3}},
        "source_refs": {"rainfall": {"source": "fixture"}},
        "reason_codes": ["fixture_gap"],
    }


def test_request_bounds_and_utc():
    result = request(start="2022-06-24T07:00:00+07:00")
    assert result.targets[0].hour == 0
    assert (result.start - result.warmup_start).total_seconds() == 48 * 3600
    with pytest.raises(ValueError, match="aligned"):
        request(end="2022-06-24T01:30:00Z")
    with pytest.raises(ValueError, match="as.of"):
        request(as_of_time="2022-06-24T00:00:00Z")
    with pytest.raises(ValueError, match="72"):
        request(end="2022-07-01T00:00:00Z")


def test_set_identity_is_complete_order_independent_and_content_addressed():
    args = request()
    target = args.targets[0]
    plan = {
        "request": args.model_dump(mode="json"),
        "configuration_id": "scs-cn-fixed-fixture",
        "basin_ids": ["100", "101"],
        "basin_version": "basin-v1",
        "cn_build_version": "cn-fixture",
    }
    rows = [candidate("100", target, 0), candidate("101", target, 5)]
    (batch,) = prepare_sets(plan, rows)
    (same,) = prepare_sets(plan, list(reversed(rows)))
    (updated,) = prepare_sets(plan, [rows[0], {**rows[1], "rainfall_mm": 6}])
    assert batch == same
    assert updated.set_id != batch.set_id
    assert updated.rows[0]["assessment_id"] != batch.rows[0]["assessment_id"]
    assert batch.rows[0]["rainfall_mm"] == 0
    assert batch.rows[0]["priority_level"] is None
    with pytest.raises(ValueError, match="complete"):
        prepare_sets(plan, rows[:1])
    with pytest.raises(ValueError, match="duplicate"):
        prepare_sets(plan, [*rows, rows[1]])
