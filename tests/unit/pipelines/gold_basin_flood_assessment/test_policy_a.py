from copy import deepcopy
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment.publish import prepare_sets

TARGET = datetime(2026, 7, 27, 7, tzinfo=UTC)
RAIN = {"source_id": "gsmap", "source_product": "standard", "source_grid_version": "grid-rain"}
RUNOFF = {"source_id": "era5_land", "source_product": "era5", "source_grid_version": "grid-runoff"}


def bundle(*, run_mode="retrospective", validation="validated"):
    return {
        "version": "thresholds-v1", "validation_status": validation,
        "cohort_id": "wet-event-v1", "calibration_run_id": "cal-001",
        "reference_start": "2020-01-01T00:00:00Z", "reference_end": "2025-12-31T00:00:00Z",
        "published_at": "2026-01-01T00:00:00Z", "unit": "mm",
        "quality_gate": {"minimum_samples": 500, "minimum_independent_storms": 25,
                         "minimum_tail_samples": 20, "minimum_coverage_fraction": 0.8},
        "thresholds": [
            {
                "basin_id": "b1", "basin_version": "v1", "configuration_id": "config-a",
                "run_mode": run_mode, "signal": signal, "quantile": 0.95, "value_mm": value,
                **({"cn_build_version": "cn-a"} if signal == "excess_rainfall_mm" else {}),
                "source_profile": [list(source.values())],
                "sample_count": 1000, "independent_storm_count": 100, "tail_sample_count": 40,
                "reference_coverage_fraction": 0.96,
            }
            for signal, value, source in (("excess_rainfall_mm", 8, RAIN), ("runoff_mm", 3, RUNOFF))
        ],
    }


def prepared(excess, runoff, thresholds, *, run_mode="retrospective", warmup=(), window=3,
             threshold_sha=None):
    from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import PolicyThresholdSet

    plan = {
        "basin_ids": ["b1"], "basin_version": "v1", "cn_build_version": "cn-a",
        "configuration_id": "config-a", "config": {"window_hours": [window]},
        "request": {"start": TARGET, "end": TARGET + timedelta(hours=1),
                    "as_of_time": TARGET + timedelta(hours=1), "run_mode": run_mode},
    }
    if threshold_sha:
        plan["classification_threshold_ref"] = {"sha256": threshold_sha}
    candidates = [{
        "basin_id": "b1", "basin_version": "v1", "window_hours": window,
        "target_time": TARGET, "observation_cutoff": None,
        "rainfall_mm": 25.0, "excess_rainfall_mm": excess, "runoff_mm": runoff,
        "quality_status": "passed", "data_status": "PARTIAL" if None in (excess, runoff) else "OK",
        "coverage_by_signal": {}, "reason_codes": [],
        "source_refs": {"hours": [{"rainfall": RAIN, "runoff": RUNOFF}], "storm_warmup": warmup},
    }]
    (result,) = prepare_sets(plan, candidates, thresholds=PolicyThresholdSet.model_validate(thresholds))
    return result.rows[0]


@pytest.mark.parametrize(("e", "r", "level", "status"), [
    (7, 2, "NOT_FLAGGED", "OK"), (8, 2, "MONITOR", "OK"), (7, 3, "MONITOR", "OK"),
    (8, 3, "PRIORITY_REVIEW", "OK"), (8, None, "MONITOR", "PARTIAL"),
    (7, None, "NOT_FLAGGED", "PARTIAL"), (None, None, None, "NO_DATA"),
])
def test_policy_a_classifies_current_3h_from_each_signal(e, r, level, status):
    row = prepared(e, r, bundle())
    assert (row["priority_level"], row["data_status"], row["threshold_version"]) == (
        level, status, "thresholds-v1",
    )
    ratios = [ratio for ratio in (e / 8 if e is not None else None,
                                  r / 3 if r is not None else None) if ratio is not None]
    assert row["ranking_ratio"] == max(ratios, default=None)
    assert row["priority_rank"] == (1 if level is not None else None)


def test_source_mixing_and_reference_overlap_cannot_borrow_thresholds():
    mixed = prepared(8, 2, bundle(), warmup=[{**RAIN, "source_id": "pdir_now"}])
    assert mixed["excess_rainfall_mm"] == 8
    assert mixed["excess_threshold_ref_id"] is None
    assert mixed["runoff_threshold_ref_id"]
    assert (mixed["priority_level"], mixed["data_status"]) == ("NOT_FLAGGED", "PARTIAL")

    future = deepcopy(bundle())
    future.update(reference_end=TARGET, published_at=TARGET)
    row = prepared(8, 3, future)
    assert (row["priority_level"], row["data_status"]) == (None, "NO_DATA")


def test_assessment_keeps_ids_only_for_thresholds_that_were_applied():
    import json

    full = prepared(8, 3, bundle())
    partial = prepared(8, None, bundle())
    assert "excess_threshold_mm" not in full and "runoff_threshold_mm" not in full
    assert full["excess_threshold_ref_id"] != full["runoff_threshold_ref_id"]
    assert partial["excess_threshold_ref_id"] == full["excess_threshold_ref_id"]
    assert partial["runoff_threshold_ref_id"] is None
    evidence = json.loads(full["source_refs"])["classification"]["signals"]["excess_rainfall_mm"]
    assert evidence["threshold_reference_id"] == full["excess_threshold_ref_id"]
    assert evidence["threshold"]["value_mm"] == 8


def test_policy_a_is_current_3h_and_experimental_thresholds_do_not_run_live():
    assert prepared(8, 3, bundle(), window=1)["priority_level"] is None
    experimental = bundle(validation="experimental")
    assert prepared(8, 3, experimental)["calibration_status"] == "experimental"
    live = prepared(8, 3, bundle(run_mode="operational", validation="experimental"),
                    run_mode="operational")
    assert (live["priority_level"], live["calibration_status"]) == (None, "uncalibrated")
    assert live["data_status"] == "OK"


def test_excess_threshold_cannot_overlap_the_storm_warmup():
    thresholds = bundle()
    thresholds.update(reference_end=(TARGET - timedelta(hours=4)), published_at=TARGET)
    row = prepared(30, 3, thresholds, warmup=[
        {**RAIN, "window_start": (TARGET - timedelta(hours=5)).isoformat()},
    ])
    assert (row["priority_level"], row["data_status"]) == ("MONITOR", "PARTIAL")
    assert "EXCESS_RAINFALL_MM_REFERENCE_OVERLAPS_INPUT" in row["reason_codes"]


def test_policy_a_requires_calibration_sample_and_coverage_gate_per_signal():
    thresholds = bundle()
    thresholds["thresholds"][0]["independent_storm_count"] = 3
    thresholds["thresholds"][1]["reference_coverage_fraction"] = 0.5
    row = prepared(30, 3, thresholds)
    assert (row["priority_level"], row["data_status"]) == (None, "NO_DATA")
    assert "EXCESS_RAINFALL_MM_INSUFFICIENT_REFERENCE" in row["reason_codes"]
    assert "RUNOFF_MM_INSUFFICIENT_REFERENCE" in row["reason_codes"]


def test_policy_a_keeps_runoff_threshold_when_curve_number_build_changes():
    thresholds = bundle()
    thresholds["thresholds"][0]["cn_build_version"] = "cn-before"
    row = prepared(30, 3, thresholds)
    assert (row["priority_level"], row["data_status"]) == ("MONITOR", "PARTIAL")


def test_published_3h_identity_includes_the_exact_threshold_artifact():
    first = prepared(8, 3, bundle(), threshold_sha="a" * 64)
    revised = prepared(8, 3, bundle(), threshold_sha="b" * 64)
    assert first["priority_level"] == revised["priority_level"]
    assert first["assessment_set_id"] != revised["assessment_set_id"]
    assert first["assessment_set_id"] == prepared(8, 3, bundle(), threshold_sha="a" * 64)[
        "assessment_set_id"
    ]
    assert prepared(8, 3, bundle(), threshold_sha="a" * 64, window=1)["assessment_set_id"] == (
        prepared(8, 3, bundle(), threshold_sha="b" * 64, window=1)["assessment_set_id"]
    )
