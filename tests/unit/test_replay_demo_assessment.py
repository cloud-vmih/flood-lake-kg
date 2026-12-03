from pathlib import Path
from runpy import run_path

import pytest


@pytest.fixture(scope="module")
def assess_series():
    path = Path(__file__).parents[2] / "tools/replay_demo/assessment.py"
    return run_path(str(path))["assess_series"]


def _hour(rain=0.0, runoff=0.0):
    return {"rain_mm": rain, "runoff_mm": runoff, "soil_moisture": 0.3}


def test_incremental_excess_keeps_rain_from_before_the_rolling_window(assess_series):
    wet_hours = [_hour(rain) for rain in (50.8, 25.4, 25.4, 25.4)]
    rows = assess_series([_hour()] * 6 + wet_hours, 50.0)

    assert rows[6]["excess_mm"] == pytest.approx(0.0)
    assert rows[7]["excess_mm"] == pytest.approx(2.309090909)
    assert rows[-1]["event_rain_mm"] == pytest.approx(127.0)
    assert rows[-1]["event_excess_mm"] == pytest.approx(17.584615385)
    assert rows[-1]["rain_3h_mm"] == pytest.approx(76.2)
    assert rows[-1]["excess_3h_mm"] == pytest.approx(17.584615385)


def test_requires_a_complete_dry_gap_before_using_storm_state(assess_series):
    hours = [_hour(0.0000005)] * 6 + [_hour(10.0)]
    rows = assess_series(hours, 100.0)

    assert all(row["event_rain_mm"] is None for row in rows[:5])
    assert all(row["excess_mm"] is None for row in rows[:5])
    assert rows[5]["event_rain_mm"] == 0.0
    assert rows[5]["excess_mm"] == 0.0
    assert rows[6]["event_rain_mm"] == 10.0
    assert rows[6]["excess_mm"] == 10.0
    assert rows[6]["excess_3h_mm"] is None
    assert rows[6]["rain_3h_mm"] == pytest.approx(10.000001)


def test_missing_rain_discards_storm_state_and_breaks_the_dry_streak(assess_series):
    hours = (
        [_hour()] * 6 + [_hour(20.0)] + [_hour()] * 5 + [_hour(None)] + [_hour()] * 6 + [_hour(4.0)]
    )
    rows = assess_series(hours, 100.0)

    assert rows[11]["event_rain_mm"] == 20.0
    assert all(row["event_rain_mm"] is None for row in rows[12:18])
    assert rows[13]["rain_3h_mm"] is None
    assert rows[15]["rain_3h_mm"] == 0.0
    assert rows[15]["excess_3h_mm"] is None
    assert rows[18]["event_rain_mm"] == 0.0
    assert rows[19]["event_rain_mm"] == 4.0
    assert rows[19]["excess_mm"] == 4.0


def test_completed_dry_gap_resets_excess_for_the_next_storm(assess_series):
    hours = [_hour()] * 6 + [_hour(76.2)] + [_hour()] * 6 + [_hour(25.4)]
    rows = assess_series(hours, 50.0)

    assert rows[11]["event_excess_mm"] == pytest.approx(2.309090909)
    assert rows[12]["event_excess_mm"] == 0.0
    assert rows[13]["event_rain_mm"] == 25.4
    assert rows[13]["event_excess_mm"] == 0.0
    assert rows[13]["excess_3h_mm"] == 0.0


def test_missing_curve_number_keeps_rain_and_independent_runoff(assess_series):
    hours = [_hour()] * 6 + [_hour(1.0, 2.0)] * 3
    hours[-1]["rain_coverage"] = 0.9
    rows = assess_series(hours, None)

    assert rows[-1] == {
        **hours[-1],
        "excess_mm": None,
        "rain_3h_mm": 3.0,
        "excess_3h_mm": None,
        "runoff_3h_mm": 6.0,
        "event_rain_mm": 3.0,
        "event_excess_mm": None,
        "level": "MONITOR",
        "status": "PARTIAL",
        "ranking_ratio": 2.0,
    }
    assert "excess_mm" not in hours[-1]


@pytest.mark.parametrize(
    ("rain", "runoff", "expected_level", "expected_status", "expected_ratio"),
    [
        (8.0, 3.0, "PRIORITY_REVIEW", "OK", 1.0),
        (16.0, 1.5, "MONITOR", "OK", 2.0),
        (4.0, 3.0, "MONITOR", "OK", 1.0),
        (4.0, 1.5, "NOT_FLAGGED", "OK", 0.5),
        (8.0, None, "MONITOR", "PARTIAL", 1.0),
        (4.0, None, "NOT_FLAGGED", "PARTIAL", 0.5),
        (None, 3.0, "MONITOR", "PARTIAL", 1.0),
        (None, 1.5, "NOT_FLAGGED", "PARTIAL", 0.5),
        (None, None, "NO_DATA", "NO_DATA", None),
    ],
)
def test_levels_follow_the_available_three_hour_signals(
    assess_series, rain, runoff, expected_level, expected_status, expected_ratio
):
    rows = assess_series([_hour()] * 6 + [_hour(rain, runoff), _hour(), _hour()], 100.0)

    assert rows[-1]["level"] == expected_level
    assert rows[-1]["status"] == expected_status
    assert rows[-1]["ranking_ratio"] == expected_ratio


def test_short_series_requires_three_consecutive_hours(assess_series):
    rows = assess_series([_hour(1.0, 6.0)] * 2, 100.0, dry_hours=1)

    assert all(row["rain_3h_mm"] is None for row in rows)
    assert all(row["runoff_3h_mm"] is None for row in rows)
    assert all(row["level"] == "NO_DATA" for row in rows)


def test_demo_thresholds_and_dry_gap_can_be_configured(assess_series):
    rows = assess_series(
        [_hour()] * 2 + [_hour(2.0, 0.5)] * 3,
        100.0,
        excess_threshold=6.0,
        runoff_threshold=1.5,
        dry_hours=2,
    )

    assert rows[-1]["level"] == "PRIORITY_REVIEW"
    assert rows[-1]["ranking_ratio"] == 1.0


def test_demo_can_treat_trace_as_dry_without_erasing_input(assess_series):
    rows = assess_series([_hour(0.05), _hour(0.05), _hour(20)], 100.0, dry_hours=2, dry_rain_mm=0.1)
    assert rows[0]["event_rain_mm"] is None
    assert rows[1]["event_rain_mm"] == 0.0
    assert rows[2]["excess_mm"] == 20.0
    assert rows[2]["rain_3h_mm"] == pytest.approx(20.1)


@pytest.mark.parametrize("cn", [0.0, 100.1, float("nan"), True])
def test_rejects_invalid_curve_number(assess_series, cn):
    with pytest.raises(ValueError, match="cn"):
        assess_series([], cn)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("excess_threshold", 0.0),
        ("excess_threshold", float("inf")),
        ("runoff_threshold", -1.0),
        ("runoff_threshold", float("nan")),
        ("dry_hours", 0),
        ("dry_hours", 1.5),
        ("dry_hours", True),
    ],
)
def test_rejects_invalid_scoring_configuration(assess_series, field, value):
    with pytest.raises(ValueError, match=field):
        assess_series([], 50.0, **{field: value})
