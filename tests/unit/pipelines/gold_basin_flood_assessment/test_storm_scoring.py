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


def score(rows, end_hours, *, basin=BASIN, dry_gap_hours=6, **options):
    return score_basin(
        basin,
        rows,
        tuple(START + timedelta(hours=hour) for hour in end_hours),
        dry_gap_hours=dry_gap_hours,
        initial_abstraction_ratio=0.2,
        **options,
    )


def test_live_gfs_runoff_uses_one_complete_cycle_per_window():
    def forecast(cycle, depths, *, ready, revision=1):
        rows = weather("surface_runoff", [None] * cycle + depths)
        for row in rows:
            row.update(
                source_id="gfs_surface", source_product="noaa_gfs_surface_flux",
                source_grid_version="gaussian-grid", source_cycle_id=f"cycle-{cycle}",
                source_revision=revision, model_run_time=START + timedelta(hours=cycle),
                available_at=START + timedelta(hours=ready),
                business_key_hash=f"{cycle}-{revision}-{row['source_slice_id']}",
            )
        return rows

    older = forecast(0, [1.0] * 12, ready=5)
    newer = forecast(6, [2.0] * 6, ready=10)
    # The latest usable run can cover three hours at 11Z but was not available at 09Z.
    fallback = weather("surface_runoff", [9.0] * 12)
    cutoff = START + timedelta(hours=11)
    short, medium, long = score(
        older + newer + fallback, (11,), run_mode="operational", as_of_time=cutoff,
        window_hours=(1, 3, 6),
    )
    assert [row["runoff_mm"] for row in (short, medium, long)] == [2.0, 6.0, 6.0]
    assert {hour["runoff"]["source_cycle_id"] for hour in long["source_refs"]["hours"]} == {"cycle-0"}
    (early,) = score(
        older + newer, (9,), run_mode="operational", as_of_time=START + timedelta(hours=9),
    )
    assert early["runoff_mm"] == 3.0

    # A replacement with a missing hour cannot be filled using the previous revision of that cycle.
    revised = forecast(6, [4.0] * 6, ready=11, revision=2)
    revised[3]["value"] = None
    revised[3]["valid_coverage_fraction"] = 0.0
    (older_cycle,) = score(older + newer + revised, (11,), run_mode="operational", as_of_time=cutoff)
    assert older_cycle["runoff_mm"] == 3.0
    (era5,) = score(newer + revised + fallback, (11,), run_mode="operational", as_of_time=cutoff)
    assert era5["runoff_mm"] == 27.0
    (replay,) = score(older + newer + fallback, (11,), as_of_time=cutoff)
    assert replay["runoff_mm"] == 27.0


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


@pytest.mark.parametrize(
    ("lead", "initialized"),
    [
        ([0.02] * 6, True),
        ([0.04] * 6, False),
        ([0.01] * 5 + [0.06], False),
        ([0.02] * 5 + [None], False),
    ],
)
def test_trace_rain_needs_a_complete_gap_below_both_limits(lead, initialized):
    from flashflood_data.pipelines.gold_basin_flood_assessment.config import DryGapPolicy

    rain = weather("precipitation", lead + [10, 20, 30])
    row = score(
        rain, (9,), basin={**BASIN, "cn_ii": 100.0},
        dry_gap_policy=DryGapPolicy(hourly_max_mm=0.05, total_max_mm=0.12),
    )[0]
    assert row["rainfall_mm"] == 60
    assert row["excess_rainfall_mm"] == (60 if initialized else None)


def test_unconfirmed_trace_rain_stays_in_active_storm_and_reported_rain():
    from flashflood_data.pipelines.gold_basin_flood_assessment.config import DryGapPolicy

    rain = weather("precipitation", [0.01] * 6 + [10, 0.04, 0.03, 10, 0])
    row = score(
        rain, (11,), basin={**BASIN, "cn_ii": 100.0}, window_hours=(6,),
        dry_gap_policy=DryGapPolicy(hourly_max_mm=0.05, total_max_mm=0.12),
    )[0]
    assert row["rainfall_mm"] == pytest.approx(20.08)
    assert row["excess_rainfall_mm"] == pytest.approx(20.07)


def test_trace_rain_policy_is_versioned_and_only_enabled_for_retrospective_config():
    from flashflood_data.pipelines.gold_basin_flood_assessment.config import (
        CONFIG_PATH,
        AssessmentConfig,
        load_config,
    )

    default = load_config(CONFIG_PATH).model_copy(update={"retrospective_dry_gap": None})
    experimental = AssessmentConfig.model_validate({
        **default.model_dump(), "retrospective_dry_gap": {"hourly_max_mm": 0.05, "total_max_mm": 0.12},
    })
    assert experimental.for_assessment("operational") == default.for_assessment("operational")
    assert "retrospective_dry_gap" not in default.for_assessment("retrospective")
    assert experimental.for_assessment("retrospective")["retrospective_dry_gap"] == {
        "hourly_max_mm": 0.05, "total_max_mm": 0.12,
    }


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


@pytest.mark.parametrize("run_mode", ["operational", "retrospective"])
def test_provenance_includes_pdir_in_the_window_and_warmup(run_mode):
    rain = weather("precipitation", [0, 0, 20, 5, 10, 10, None], coverage=0.9)
    for index in (0, 5):
        rain[index].update(source_id="pdir_now", source_product="pdir_now_hourly")
    complete, gap = score(rain, (6, 7), dry_gap_hours=2, run_mode=run_mode)

    assert complete["rainfall_mm"] == 25
    assert complete["excess_rainfall_mm"] is not None
    assert complete["observation_cutoff"] == START + timedelta(hours=6)
    assert complete["source_refs"]["hours"][-1]["rainfall"]["source_id"] == "pdir_now"
    assert complete["source_refs"]["storm_warmup"][0]["source_id"] == "pdir_now"
    assert "PDIR_NOW_FALLBACK" in complete["reason_codes"]
    assert gap["rainfall_mm"] is None
    assert ("SATELLITE_RAIN_UNAVAILABLE" in gap["reason_codes"]) == (run_mode == "operational")
    assert gap["coverage_by_signal"]["rainfall"]["basin_area_time_fraction"] == pytest.approx(0.6)


def soil(hour, value, *, available_hour=None, evidence_id="soil"):
    valid = START + timedelta(hours=hour)
    return {
        "variable": "soil_moisture",
        "source_id": "era5_land",
        "source_product": "reanalysis-era5-land",
        "vertical_level": "layer_1",
        "unit": "m3/m3",
        "value_kind": "instantaneous",
        "source_slice_id": evidence_id,
        "valid_time": valid,
        "available_at": START + timedelta(hours=hour if available_hour is None else available_hour),
        "value": value,
        "valid_coverage_fraction": 0.95,
    }


def test_rolling_rain_uses_each_window_reference_without_filling_a_missing_hour():
    rain = weather("precipitation", [0, 0, 0, 0, 0, None, 5, 10, 20])
    expected = {
        1: {"p99_mm": 10, "reference_id": "p99-1"},
        3: {"p99_mm": 30, "reference_id": "p99-3"},
        6: {"p99_mm": 45, "reference_id": "p99-6"},
    }
    results = score(rain, (9,), window_hours=(1, 3, 6), rain_references=expected)
    assert [(row["window_hours"], row["rainfall_mm"], row["rain_ratio"]) for row in results] == [
        (1, 20, 2.0),
        (3, 35, 35 / 30),
        (6, None, None),
    ]
    assert [row["rain_reference_id"] for row in results] == ["p99-1", "p99-3", "p99-6"]
    assert results[-1]["coverage_by_signal"]["rainfall"]["valid_hours"] == 5


def test_replay_locks_cn_to_antecedent_moisture_available_when_the_storm_opens():
    rain = weather("precipitation", [0] * 6 + [40, 25, 30])
    samples = [
        soil(5, 0.1, evidence_id="eligible"),
        soil(5, 0.4, available_hour=7, evidence_id="late-revision"),
        soil(6, 0.4, evidence_id="at-event-start"),
        soil(7, 0.4, evidence_id="during-event"),
    ]
    options = {
        "basin": {**BASIN, "cn_i": 60.0, "cn_iii": 95.0},
        "window_hours": (1, 3, 6),
        "moisture_enabled": True,
        "moisture_references": {
            "JJA": {"q33_m3m3": 0.2, "q67_m3m3": 0.3, "reference_id": "soil-jja"}
        },
        "as_of_time": START + timedelta(hours=12),
    }
    operational = score(rain + samples, (8, 9), run_mode="operational", **options)
    retrospective = score(rain + samples, (8, 9), **options)
    assert {row["arc_class"] for row in operational} == {"I"}
    assert {row["cn_selected"] for row in operational} == {60.0}
    assert {row["arc_class"] for row in retrospective} == {"III"}
    assert {row["cn_selected"] for row in retrospective} == {95.0}
    assert {row["moisture_reference_id"] for row in operational} == {"soil-jja"}
    assert {row["soil_moisture_at_event_start"] for row in operational} == {0.1}
    assert operational[-2]["excess_rainfall_mm"] < retrospective[-2]["excess_rainfall_mm"]


@pytest.mark.parametrize(
    ("samples", "reference_end", "reason"),
    [
        ([soil(-1, 0.4)], None, "SOIL_MOISTURE_STALE"),
        ([soil(5, 0.4)], START + timedelta(hours=7), "MOISTURE_REFERENCE_UNAVAILABLE"),
    ],
)
def test_moisture_fallback_uses_cn_ii_when_sample_or_reference_is_unusable(
    samples,
    reference_end,
    reason,
):
    rainfall = weather("precipitation", [0] * 6 + [50, 30, 10])
    row = score(
        rainfall + samples,
        (9,),
        basin={**BASIN, "cn_i": 60.0, "cn_iii": 95.0},
        moisture_enabled=True,
        as_of_time=START + timedelta(hours=12),
        moisture_references={
            "JJA": {
                "q33_m3m3": 0.2,
                "q67_m3m3": 0.3,
                "reference_id": "soil-jja",
                "reference_end": reference_end,
            }
        },
    )[0]
    assert row["cn_fallback"] is True
    assert row["cn_selected"] == 80.0
    assert row["arc_class"] == "II"
    assert reason in row["reason_codes"]


def test_each_new_storm_can_select_a_different_cn_and_its_own_provenance():
    rainfall = weather("precipitation", [0, 40, 20, 0, 60, 20])
    rows = score(
        rainfall + [soil(0, 0.15), soil(3, 0.4)],
        (3, 6),
        basin={**BASIN, "cn_i": 60.0, "cn_iii": 95.0},
        moisture_enabled=True,
        dry_gap_hours=1,
        window_hours=(3, 6),
        as_of_time=START + timedelta(hours=12),
        moisture_references={"JJA": {"q33_m3m3": 0.2, "q67_m3m3": 0.3, "reference_id": "soil-jja"}},
    )
    first, latest = rows[0], rows[-1]
    assert first["cn_selected"] == 60.0
    assert latest["cn_selected"] == 95.0
    assert first["rain_event_id"] != latest["rain_event_id"]
    events = latest["source_refs"]["event_curve_numbers"]
    assert events[first["rain_event_id"]]["value"] == 60.0
    assert events[latest["rain_event_id"]]["value"] == 95.0


def test_operational_falls_back_if_soil_reference_was_published_after_event_start():
    rain = weather("precipitation", [0] * 6 + [40, 25, 30])
    options = {
        "basin": {**BASIN, "cn_i": 60.0, "cn_iii": 95.0},
        "moisture_enabled": True,
        "moisture_references": {
            "JJA": {
                "q33_m3m3": 0.2,
                "q67_m3m3": 0.3,
                "reference_id": "soil-jja",
                "reference_published_at": (START + timedelta(hours=8)).isoformat(),
            }
        },
        "as_of_time": START + timedelta(hours=12),
    }
    retro = score(rain + [soil(5, 0.4)], (9,), **options)[0]
    live = score(rain + [soil(5, 0.4)], (9,), run_mode="operational", **options)[0]
    assert retro["cn_selected"] == 95.0
    assert live["cn_selected"] == 80.0
    assert "MOISTURE_REFERENCE_UNAVAILABLE" in live["reason_codes"]


def test_rain_reference_fit_cannot_overlap_the_window_being_scored():
    row = score(
        weather("precipitation", [1, 2, 3]),
        (3,),
        basin={**BASIN, "cn_ii": None},
        rain_references={
            3: {
                "reference_id": "overlap",
                "p99_mm": 10,
                "reference_end": START + timedelta(hours=1),
            }
        },
    )[0]
    assert row["rainfall_mm"] == 6
    assert row["rain_ratio"] is None
    assert "RAINFALL_REFERENCE_UNAVAILABLE" in row["reason_codes"]
