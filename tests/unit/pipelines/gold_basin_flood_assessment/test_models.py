from datetime import datetime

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


def test_operational_as_of_can_precede_end_but_cannot_precede_the_last_target():
    live = request(run_mode="operational", as_of_time="2022-06-24T00:30:00Z")
    assert live.targets == (live.start,)
    with pytest.raises(ValueError, match="as.of"):
        request(
            run_mode="operational",
            end="2022-06-24T02:00:00Z",
            as_of_time="2022-06-24T00:30:00Z",
        )


def test_live_timer_and_asset_targets_use_the_utc_deadline_and_bound_late_revisions():
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import live_targets

    as_of = datetime.fromisoformat("2026-12-06T10:30:00Z")
    now = {"source_id": "gsmap", "source_product": "gauge_now_v8"}
    pdir = {"source_id": "pdir_now", "source_product": "pdir_now_hourly"}
    changes = [
        {**now, "valid_times": ["2026-12-06T09:00:00Z", "2026-12-06T08:30:00Z"]},
        {**pdir, "valid_times": ["2026-12-06T08:00:00Z"]},
        {"source_id": "ifs_openmeteo", "source_product": "ifs",
         "valid_times": ["2026-12-06T07:00:00Z"]},
    ]

    def hours(targets):
        return [target.hour for target in targets]

    assert hours(live_targets(as_of)) == [10]
    assert hours(live_targets(as_of, changes, allow_pdir_now_fallback=True)) == [8, 9, 10]
    assert hours(live_targets(as_of, changes)) == [9, 10]
    assert live_targets(as_of, [{**now, "valid_times": ["2026-12-01T10:00:00Z"]}]) == ()
    assert hours(live_targets(datetime.fromisoformat("2026-12-06T10:00:00Z"))) == [9]


def test_gfs_event_targets_only_windows_that_overlap_the_changed_hour():
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import live_targets

    targets = live_targets(datetime.fromisoformat("2026-12-06T10:20:00Z"), [{
        "source_id": "gfs_surface", "source_product": "noaa_gfs_surface_flux",
        "valid_times": ["2026-12-06T02:00:00Z", "2026-12-06T14:00:00Z"],
    }], max_window_hours=3)
    assert [target.hour for target in targets] == [2, 3, 4]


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


def test_multiscale_sets_keep_windows_separate_and_require_all_basins():
    args = request()
    target = args.targets[0]
    plan = {
        "request": args.model_dump(mode="json"),
        "configuration_id": "multiscale-fixture",
        "basin_ids": ["100", "101"],
        "basin_version": "basin-v1",
        "cn_build_version": "cn-fixture",
        "config": {"window_hours": [1, 3, 6]},
    }
    rows = [
        {**candidate(basin, target, window), "window_hours": window}
        for basin in plan["basin_ids"] for window in (1, 3, 6)
    ]

    batches = prepare_sets(plan, rows)
    assert len({batch.set_id for batch in batches}) == 3
    assert batches == prepare_sets(plan, reversed(rows))
    assert [batch.rows[0]["window_hours"] for batch in batches] == [1, 3, 6]
    assert all(len(batch.rows) == 2 for batch in batches)
    for batch in batches:
        for row in batch.rows:
            assert row["window_end"] == target
            assert (target - row["window_start"]).total_seconds() == 3600 * row["window_hours"]
    with pytest.raises(ValueError, match="complete"):
        prepare_sets(plan, rows[:-1])
