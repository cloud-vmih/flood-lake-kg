import pandas as pd

from tools.calibration.compare_seasons import GROUPS, decide, season_for_targets, summarize_rain


def test_season_uses_vietnam_date_and_keeps_explicit_grouping():
    targets = pd.Series(pd.to_datetime([
        "2025-06-30T16:00Z", "2025-06-30T17:00Z", "2025-08-31T17:00Z",
    ]))
    assert season_for_targets(targets, GROUPS["split_both"]).tolist() == ["06", "07-08", "09"]


def test_rain_exceedance_uses_only_classifiable_hours():
    frame = pd.DataFrame({
        "rainfall": [4.0, 6.0, 12.0, None],
        "basin_id": ["b1"] * 4,
        "event_id": ["a", "a", "b", None],
    })
    limits = pd.Series([5.0, 5.0, None, 5.0])
    result = summarize_rain(frame, limits)
    assert result["eligible"] == 2
    assert result["flagged"] == 1
    assert result["flagged_fraction"] == 0.5


def test_split_with_fewer_flags_and_less_coverage_is_not_selected():
    month = {
        "complete_fraction": 0.84, "pooled_complete_fraction": 0.90,
        "common_complete": 84, "total_targets": 100,
        "common_flagged": 0.05, "common_pooled_flagged": 0.10,
    }
    split = {"stable_fraction": 0.8, "calendar_months": {"6": month}, **month}
    recommendation = decide("policy_a", {"pooled": {"stable_fraction": 0.8}, "split_june": split})
    assert recommendation["recommended_scheme"] == "pooled"
    assert recommendation["candidates"]["split_june"]["reasons"] == ["MONTHLY_COVERAGE_LOSS"]
