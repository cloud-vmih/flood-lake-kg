from types import SimpleNamespace

import pandas as pd
import pytest

from tools.calibration.compare_live_reference import paired_policy
from tools.calibration.compare_upstream_live_signals import compare, immediate_downstream
from tools.calibration.fit_live_reference import policy_workload, scan_split
from tools.calibration.live_pdir_signals import basin_signals
from tools.calibration.review_live_event import apply_reference


def test_operational_pdir_excess_requires_dry_evidence_within_the_48_hour_lookback():
    hours = pd.date_range("2024-06-01", periods=50, freq="h", tz="UTC")
    rain = {
        hour: {"source_id": "pdir_now", "value": 0.0 if i < 6 else 2.0}
        for i, hour in enumerate(hours)
    }
    basin = {
        "basin_id": "1", "basin_version": "v1", "cn_ii": 90.0, "cn_build_version": "cn",
        "cn_coverage_fraction": 1.0, "cn_quality_status": "passed",
    }
    config = SimpleNamespace(dry_gap_hours=6, initial_abstraction_ratio=0.2)
    rows = basin_signals(basin, "grid-a", rain, hours, hours[47:49], config)
    assert rows["rain_3h_mm"].to_list() == [6.0, 6.0]
    assert rows.loc[0, "excess_3h_mm"] > 0
    assert pd.isna(rows.loc[1, "excess_3h_mm"])


def test_holdout_can_measure_exceedances_without_moving_fitted_quantile():
    fit = pd.DataFrame([
        {"year": year, "value": float(i), "event_id": f"{year}-{i % 20}"}
        for year in (2022, 2023) for i in range(250)
    ])
    test = pd.DataFrame([{"year": 2024, "value": 1000.0, "event_id": "storm"}])
    result = scan_split(fit, test, {2022: 250, 2023: 250, 2024: 10}, 2024, 0.95)
    assert result["candidate_mm"] == pytest.approx(237)
    assert result["held_out_exceedances"] == 1
    assert result["held_out_coverage"] == 0.1


def test_policy_workload_counts_missing_signal_as_partial():
    observations = pd.DataFrame([
        {"basin_id": "1", "pdir_grid": "pdir", "gfs_grid": "gfs", "excess_3h_mm": 3, "runoff_3h_mm": 4},
        {"basin_id": "1", "pdir_grid": "pdir", "gfs_grid": "gfs", "excess_3h_mm": 2, "runoff_3h_mm": None},
        {"basin_id": "1", "pdir_grid": "pdir", "gfs_grid": "gfs", "excess_3h_mm": 1, "runoff_3h_mm": 1},
        {"basin_id": "1", "pdir_grid": "pdir", "gfs_grid": "gfs", "excess_3h_mm": None, "runoff_3h_mm": None},
    ])
    candidates = [
        {"signal": "excess_3h_mm", "basin_id": "1", "source_grid_version": "pdir", "candidate_mm": 2.0},
        {"signal": "runoff_3h_mm", "basin_id": "1", "source_grid_version": "gfs", "candidate_mm": 4.0},
    ]
    assert policy_workload(observations, candidates) == {
        "basin_hours": 4, "two_thresholds_available": 2, "one_threshold_available": 1,
        "no_threshold_or_signal": 1, "not_flagged": 1, "monitor": 1, "priority_review": 1,
    }


def test_event_review_uses_frozen_thresholds_only_for_the_matching_grid():
    row = {
        "basin_id": "100", "pdir_grid": "rain-grid", "gfs_grid": "runoff-grid", "rain_1h_mm": 10,
        "rain_3h_mm": 20, "rain_6h_mm": 30, "excess_3h_mm": 2, "runoff_3h_mm": 2,
    }
    input_rows = pd.DataFrame([row, {**row, "gfs_grid": "other-grid"}])
    reference = {"basin_results": [
        {"basin_id": "100", "source_grid_version": "rain-grid", "signal": "rain_3h_mm", "candidate_mm": 21},
        {"basin_id": "100", "source_grid_version": "rain-grid", "signal": "excess_3h_mm", "candidate_mm": 2},
        {"basin_id": "100", "source_grid_version": "runoff-grid", "signal": "runoff_3h_mm", "candidate_mm": 2},
    ]}
    evaluated = apply_reference(input_rows, reference)
    assert evaluated["priority_level"].tolist() == ["PRIORITY_REVIEW", "MONITOR"]
    assert evaluated["policy_data_status"].tolist() == ["OK", "PARTIAL"]
    assert evaluated["rain_3h_mm_exceeds"].tolist() == [False, False]
    assert pd.isna(evaluated.loc[1, "runoff_3h_mm_exceeds"])


def test_holdout_pairing_separates_changed_decisions_from_newly_complete_hours():
    keys = {"basin_id": "100", "target": pd.date_range("2024-06-01", periods=3, freq="h", tz="UTC")}
    baseline = pd.DataFrame({
        **keys, "policy_data_status": ["OK", "OK", "PARTIAL"],
        "priority_level": ["PRIORITY_REVIEW", "MONITOR", "MONITOR"],
    })
    candidate = pd.DataFrame({
        **keys, "policy_data_status": ["OK", "OK", "OK"],
        "priority_level": ["MONITOR", "PRIORITY_REVIEW", "PRIORITY_REVIEW"],
    })
    assert paired_policy(baseline, candidate) == {
        "both_complete": 2, "priority_in_both": 0,
        "priority_only_in_baseline": 1, "priority_only_in_candidate": 1,
        "candidate_priority_without_baseline_complete": 1,
    }


def test_recent_upstream_rain_follows_flow_direction_and_excludes_future_hours():
    hours = pd.date_range("2024-06-01", periods=6, freq="h", tz="UTC")
    graph = immediate_downstream([
        {"basin_id": "headwater", "next_down_id": "middle"},
        {"basin_id": "middle", "next_down_id": "outlet"},
        {"basin_id": "outlet", "next_down_id": None},
    ])
    scores = pd.DataFrame([
        {
            "basin_id": basin,
            "target": stamp,
            "rain_1h_mm_exceeds": basin == "headwater" and i == 1,
            "rain_3h_mm_exceeds": False,
            "rain_6h_mm_exceeds": False,
            "excess_3h_mm_exceeds": basin == "outlet",
        }
        for basin in ("headwater", "middle", "outlet")
        for i, stamp in enumerate(hours)
    ])
    result = compare(scores, graph)
    assert result.loc["outlet", "upstream_direct_priority"].tolist() == [False] * 6
    assert result.loc["outlet", "upstream_all_priority"].tolist() == [
        False, True, True, True, True, False,
    ]
    assert not result.loc["headwater", "upstream_all_p99"].any()
    assert not result.loc["middle", "upstream_all_priority"].any()
