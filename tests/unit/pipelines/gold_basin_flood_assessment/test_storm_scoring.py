import json
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.gold_basin_flood_assessment.scoring import score_basin

START = datetime(2025, 7, 25, tzinfo=UTC)
BASIN = {
    "basin_id": "41241212",
    "basin_version": "l12-v1",
    "cn_ii": 80.0,
    "cn_build_version": "cn-v1",
    "cn_coverage_fraction": 0.99,
}


def weather(variable, depths, *, coverage=0.96):
    source = "gsmap" if variable == "precipitation" else "era5_land"
    return [
        {
            "variable": variable,
            "source_id": source,
            "source_slice_id": f"{source}-{index}",
            "source_revision": 1,
            "value": value,
            "valid_coverage_fraction": coverage,
            "available_at": START + timedelta(hours=index + 5),
            "window_start": START + timedelta(hours=index),
            "window_end": START + timedelta(hours=index + 1),
        }
        for index, value in enumerate(depths)
        if value is not None
    ]


def score(rows, end_hours, *, basin=BASIN, dry_gap_hours=6):
    return score_basin(
        basin,
        rows,
        tuple(START + timedelta(hours=hour) for hour in end_hours),
        dry_gap_hours=dry_gap_hours,
        initial_abstraction_ratio=0.2,
    )


def test_excess_is_difference_since_event_start_not_from_rolling_rain():
    rain = weather("precipitation", [0] * 6 + [24, 20, 3, 10])
    runoff = weather("surface_runoff", [0] * 7 + [0.5, 2.0, 0.0])

    at_9, at_10 = score(rain + runoff, (9, 10))

    # CN 80 has S = 63.5 mm and Ia = 12.7 mm. The first wet hour occurred
    # before the final window yet its P and E remain in storm state.
    def excess_after_abstraction(net_rain):
        return net_rain**2 / (net_rain + 63.5)

    assert at_10["rainfall_mm"] == 33
    assert at_10["excess_rainfall_mm"] == pytest.approx(
        excess_after_abstraction(57 - 12.7) - excess_after_abstraction(24 - 12.7)
    )
    assert at_10["runoff_mm"] == 2.5
    assert at_10["cn_selected"] == 80
    assert at_10["arc_class"] == "II"
    assert at_10["cn_fallback"] is False
    assert at_10["observation_cutoff"] == START + timedelta(hours=10)
    assert at_9["rain_event_id"] == at_10["rain_event_id"]
    assert at_9["storm_state_ref"] != at_10["storm_state_ref"]
    assert at_10["data_status"] == "OK"
    assert at_10["quality_status"] == "passed"
    assert at_10["coverage_by_signal"]["rainfall"]["basin_area_time_fraction"] == pytest.approx(
        0.96
    )
    json.dumps(at_10["source_refs"], allow_nan=False)


def test_missing_rain_and_leading_wet_hours_require_a_confirmed_dry_reset():
    rains = weather("precipitation", [10, 0, None, 0, 8, 0, 0, 7, 10, 0])
    runoff = weather("surface_runoff", [1] * 10)

    early, gap, after_reset = score(
        rains + runoff, (3, 6, 9), dry_gap_hours=2, basin={**BASIN, "cn_ii": 100.0}
    )

    assert early["rainfall_mm"] is None
    assert early["coverage_by_signal"]["rainfall"]["valid_hours"] == 2
    assert early["runoff_mm"] == 3
    assert early["excess_rainfall_mm"] is None
    assert early["data_status"] == "PARTIAL"
    assert "RAINFALL_WINDOW_INCOMPLETE" in early["reason_codes"]
    assert gap["rainfall_mm"] == 8
    assert gap["excess_rainfall_mm"] is None
    assert gap["rain_event_id"] is None
    assert "STORM_WARMUP_UNCONFIRMED" in gap["reason_codes"]
    assert after_reset["excess_rainfall_mm"] == 17
    assert after_reset["rain_event_id"]
    assert after_reset["data_status"] == "OK"


def test_zero_is_valid_and_missing_cn_affects_only_excess():
    rain = weather("precipitation", [0] * 6 + [0] * 3)
    runoff = weather("surface_runoff", [0] * 9)

    complete = score(rain + runoff, (9,))[0]
    missing_cn = score(rain + runoff, (9,), basin={**BASIN, "cn_ii": None})[0]
    empty = score([], (9,))[0]

    assert complete["rainfall_mm"] == complete["excess_rainfall_mm"] == complete["runoff_mm"] == 0
    assert complete["rain_event_id"] is None
    assert missing_cn["rainfall_mm"] == missing_cn["runoff_mm"] == 0
    assert missing_cn["excess_rainfall_mm"] is None
    assert missing_cn["data_status"] == "PARTIAL"
    assert "CN_II_UNAVAILABLE" in missing_cn["reason_codes"]
    assert empty["data_status"] == "NO_DATA"
    assert empty["quality_status"] == "warning"
    assert empty["observation_cutoff"] is None


def test_revision_before_window_is_part_of_the_storm_evidence():
    rain = weather("precipitation", [0] * 6 + [24, 20, 3, 10, 11])
    runoff = weather("surface_runoff", [0] * 11)

    before = score(rain + runoff, (10,))[0]
    changed_warmup = [dict(row) for row in rain]
    changed_warmup[6]["source_revision"] = 2
    after = score(changed_warmup + runoff, (10,))[0]
    changed_future = [dict(row) for row in rain]
    changed_future[10]["source_revision"] = 2
    unrelated = score(changed_future + runoff, (10,))[0]

    assert before["rainfall_mm"] == after["rainfall_mm"]
    assert before["excess_rainfall_mm"] == after["excess_rainfall_mm"]
    assert before["rain_event_id"] == after["rain_event_id"]
    assert before["source_refs"] != after["source_refs"]
    assert unrelated == before


def test_window_can_sum_excess_from_two_separate_events():
    rain = weather("precipitation", [0, 100, 0, 100])

    row = score(rain, (4,), dry_gap_hours=1)[0]

    assert row["rainfall_mm"] == 200
    assert row["excess_rainfall_mm"] == pytest.approx(2 * 87.3**2 / (87.3 + 63.5))
    assert len(row["source_refs"]["rain_event_ids"]) == 2
    assert row["rain_event_id"] == row["source_refs"]["rain_event_ids"][-1]
    assert row["runoff_mm"] is None
    assert row["data_status"] == "PARTIAL"


def test_score_rejects_duplicate_canonical_weather_hours():
    rain = weather("precipitation", [1])
    with pytest.raises(ValueError, match="duplicate canonical"):
        score(rain + rain, (3,))
