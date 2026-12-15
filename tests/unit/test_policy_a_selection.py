from datetime import UTC, datetime

import pandas as pd
import pytest

from tools.calibration.select_policy_a import REFERENCE_GATE, check_periods, compute_quantile


def test_positive_quantile_with_enough_distinct_tail_storms_is_eligible():
    frame = pd.DataFrame({"value": list(range(1, 401)), "event_id": [f"storm-{i // 5}" for i in range(400)]})
    row = compute_quantile(frame, expected=400, quantile=0.95, gate=REFERENCE_GATE)
    assert row["value_mm"] == pytest.approx(380.05)
    assert row["tail_sample_count"] == 20
    assert row["tail_storm_count"] == 4
    assert row["eligible"]


def test_overlapping_windows_in_one_storm_do_not_make_tail_independent():
    frame = pd.DataFrame({"value": list(range(1, 401)), "event_id": [f"storm-{i // 40}" for i in range(400)]})
    row = compute_quantile(frame, expected=400, quantile=0.95, gate=REFERENCE_GATE)
    assert row["tail_sample_count"] == 20
    assert row["tail_storm_count"] == 1
    assert not row["eligible"]


def test_zero_quantile_is_rejected_without_replacing_it_with_epsilon():
    frame = pd.DataFrame({"value": [0.0] * 400, "event_id": [f"storm-{i // 5}" for i in range(400)]})
    row = compute_quantile(frame, expected=400, quantile=0.95, gate=REFERENCE_GATE)
    assert row["value_mm"] == 0
    assert not row["eligible"]


def test_overlapping_temporal_splits_are_rejected():
    def stamp(day):
        return datetime(2025, 7, day, tzinfo=UTC)

    with pytest.raises(ValueError, match="chronological"):
        check_periods(((stamp(1), stamp(5)),), (stamp(4), stamp(10)), (stamp(11), stamp(15)))
