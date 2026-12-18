import csv
import json
import shutil
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    OUTPUT,
    REFERENCE,
    WEATHER,
    AssessmentRequest,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import AssessmentRuntime
from flashflood_data.pipelines.gold_scs_cn_reference import live_pdir, models, seasonal
from flashflood_data.pipelines.gold_scs_cn_reference.runtime import ReferenceRuntime
from flashflood_data.shared.basin_scope import assessment_scope_id

ROOT = Path(__file__).resolve().parents[4]
GRID = "era5-grid"
PROFILE = [["era5_land", "reanalysis-era5-land", GRID]]
VARIANTS = (
    ("rainfall", 1, "rainfall", 0.99, 10),
    ("rainfall", 3, "rainfall", 0.99, 20),
    ("rainfall", 6, "rainfall", 0.99, 35),
    ("policy_a", 3, "excess", 0.95, 8),
    ("policy_a", 3, "runoff", 0.95, 3),
)


def _artifact(directory, config):
    directory.mkdir()
    frozen, stats = {}, []
    for product, window, signal, quantile, value in VARIANTS:
        variant = f"{product}_{window}h"
        frozen.setdefault(variant, [])
        for basin in ("1", "2"):
            eligible = basin == "1" or signal != "excess"
            row = {
                "season_group": "06-09", "basin_id": basin, "source_profile": json.dumps(PROFILE),
                "signal": signal, "value_mm": value, "eligible": eligible, "stable_within_factor_two": True,
            }
            if eligible:
                frozen[variant].append(row)
            stats.append(dict(
                product=product, window_hours=window, quantile=quantile, **row,
                sample_count=5500 if eligible else 900, independent_storm_count=28,
                tail_sample_count=70, tail_storm_count=5, tied_threshold_samples=0,
                reference_coverage_fraction=(5500 if eligible else 900) / 5856,
                reference_year_values_mm=json.dumps({2022: value, 2023: value}),
                reference_failures="" if eligible else "LOW_REFERENCE_COVERAGE",
            ))
    selection = {
        "status": "experimental", "timezone": "Asia/Ho_Chi_Minh",
        "reference_years": [2022, 2023], "calibration_year": 2024, "holdout_year": 2025,
        "groups": {"pooled": [[6, 7, 8, 9]]},
        "context": {
            "config": {**config, "moisture_enabled": False, "retrospective_dry_gap": {"hourly_max_mm": 0.2, "total_max_mm": 0.8}},
            "cn_mode": "cn_ii", "configuration_id": "fit-id", "basin_version": "v1",
            "cn_build_version": "cn-v1", "weather_snapshot": 303, "as_of_time": "2026-12-09T00:00:00Z",
            "basin_snapshot": 101, "cn_snapshot": 202,
        },
        "inputs": {variant: [
            {"year": year, "period": [f"{year}-05-31T17:00:00Z", f"{year}-09-30T17:00:00Z"],
             "warmup_start": f"{year}-05-24T17:00:00Z", "rows_per_window": 5856,
             "basin_query_id": f"basins-{year}", "weather_query_ids": [f"weather-{year}"]}
            for year in (2022, 2023, 2024)
        ] for variant in frozen},
        "choices": {key: {"recommended_scheme": "pooled", "technical_trial": True} for key in frozen},
        "selection_gates": {"threshold_quality": {
            "minimum_samples": 240, "minimum_independent_storms": 10, "minimum_tail_samples": 10,
            "minimum_coverage_fraction": 0.75,
        }, "minimum_independent_tail_storms": 3},
        "threshold_statistics_digest": digest(stats), "frozen_thresholds_digest": digest(frozen),
    }
    for name, payload in (("season-selection.json", {**selection, "selection_digest": digest(selection)}),
                          ("season-frozen-thresholds.json", frozen)):
        (directory / name).write_text(json.dumps(payload), encoding="utf-8")
    with (directory / "season-thresholds-by-basin.csv").open("w", newline="", encoding="utf-8") as sink:
        csv.DictWriter(sink, fieldnames=list(stats[0])).writeheader()
        csv.DictWriter(sink, fieldnames=list(stats[0])).writerows(stats)


@pytest.fixture
def runtime(tmp_path):
    (tmp_path / "config").symlink_to(ROOT / "config", target_is_directory=True)
    catalog = SqlCatalog("fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri())
    assessment = AssessmentRuntime(root=tmp_path, catalog=catalog, object_store=SimpleNamespace(),
                                   submitter=SimpleNamespace(), checkpoint_root=tmp_path)
    audited = assessment._audited_snapshots
    sources = {BASIN: [(101, {"build_signature": "basis-basin"})],
               CURVE_NUMBER: [(202, {"cn_build_version": "cn-v1"})],
               WEATHER: [(303, {"published_at": "2026-12-09T00:00:00+00:00"})]}
    assessment._audited_snapshots = lambda name, **opts: sources[name] if name in sources else audited(name, **opts)
    assessment._basins = lambda request, cutoff, **kwargs: (101, "v1", ["1", "2"], True)
    assessment._curve_number = lambda request, version, cutoff, **kwargs: (202, "cn-v1")
    _artifact(tmp_path / "seasonal", assessment.config.for_assessment("retrospective"))
    return ReferenceRuntime(assessment)


def _request(runtime):
    return models.SeasonalPublishRequest.model_validate({
        "mode": "publish_seasonal", "artifact_dir": "seasonal",
        "artifact_sha256": seasonal.artifact_digest(runtime.assessment.root / "seasonal"),
    })


def test_publishes_selected_artifact_as_audited_p99_and_p95_rows(runtime):
    plan = runtime.plan(_request(runtime))
    receipt = runtime.publish(runtime.fit(plan), "seasonal-first")
    retry = runtime.publish(runtime.fit(plan), "seasonal-retry")

    assert (receipt["usable_rows"], receipt["warning_rows"]) == (9, 1)
    assert retry == {"reference_set_id": receipt["reference_set_id"],
                     "snapshot_id": receipt["snapshot_id"], "status": "skipped"}
    assert plan["pins"] == {BASIN: 101, CURVE_NUMBER: 202, WEATHER: 303}
    snapshot, metadata = runtime.assessment._audited_snapshots(REFERENCE)[0]
    assert snapshot == receipt["snapshot_id"]
    assert metadata["artifact_sha256"] == _request(runtime).artifact_sha256
    assert metadata["reference_end"] == "2023-09-30T17:00:00+00:00"
    assert metadata["selection_end"] == "2024-09-30T17:00:00+00:00"
    rows = runtime.assessment._table(REFERENCE).scan(snapshot_id=snapshot).to_arrow().to_pylist()
    assert {row["selection_end"] for row in rows} == {datetime(2024, 9, 30, 17, tzinfo=UTC)}
    assert {(r["window_hours"], r["p99_mm"]) for r in rows if r["p99_mm"]} == {(1, 10), (3, 20), (6, 35)}
    assert {r["p95_mm"] for r in rows if r["quality_status"] == "passed" and r["p95_mm"]} == {8, 3}
    rejected, = [r for r in rows if r["quality_status"] == "warning"]
    assert rejected["p95_mm"] is None
    assert "LOW_REFERENCE_COVERAGE" in rejected["quality_flags_json"]


def test_artifact_mutation_after_planning_rejects_publish(runtime):
    plan = runtime.plan(_request(runtime))
    path = runtime.assessment.root / "seasonal" / "season-thresholds-by-basin.csv"
    with path.open("a", encoding="utf-8") as stream:
        stream.write("\n")
    with pytest.raises(ValueError, match="digest"):
        runtime.publish(plan, "unexpected-calibration-content")


def test_identical_study_copy_keeps_reference_identity(runtime):
    root = runtime.assessment.root
    shutil.copytree(root / "seasonal", root / "seasonal-copy")
    request = _request(runtime)
    copied = request.model_copy(update={"artifact_dir": "seasonal-copy"})
    assert runtime.plan(request)["reference_set_id"] == runtime.plan(copied)["reference_set_id"]


def test_publish_defaults_to_the_mounted_study_directory():
    request = models.SeasonalPublishRequest(mode="publish_seasonal", artifact_sha256="a" * 64)
    assert request.artifact_dir == "dataset/lakehouse/staging/seasonal-threshold-study-repaired"


def test_only_exact_local_season_and_era5_profiles_receive_thresholds(runtime):
    receipt = runtime.publish(runtime.plan(_request(runtime)), "seasonal-first")
    as_of = datetime.now(UTC) + timedelta(hours=1)
    assessment = runtime.assessment
    target = datetime(2025, 5, 31, 17, tzinfo=UTC)
    profile = dict(zip(("source_id", "source_product", "source_grid_version"), PROFILE[0], strict=True))
    results = []
    other_grid = {**profile, "source_grid_version": "other-grid"}
    for time, source, warmup in ((target - timedelta(hours=1), profile, []), (target, profile, []),
                                 (target, other_grid, []), (target, profile, [other_grid])):
        request = AssessmentRequest(start=time, end=time + timedelta(hours=1), as_of_time=as_of,
                                    reference_set_id=receipt["reference_set_id"])
        plan = assessment.plan(request)
        assert plan["config"]["moisture_enabled"] is False
        assert plan["config"]["retrospective_dry_gap"] == {"hourly_max_mm": 0.2, "total_max_mm": 0.8}
        assert plan["pins"][REFERENCE] == receipt["snapshot_id"]
        candidates = [{
            "basin_id": basin, "basin_version": "v1", "target_time": time, "window_hours": window,
            "excess_rainfall_mm": 10.0, "rainfall_mm": 40.0, "runoff_mm": 0.0, "data_status": "OK",
            "quality_status": "passed", "observation_cutoff": None, "coverage_by_signal": {}, "reason_codes": [],
            "source_refs": {"hours": [{"rainfall": source, "runoff": profile}] * window, "storm_warmup": warmup},
        } for window in (1, 3, 6) for basin in ("1", "2")]
        publisher = AssessmentPublisher(assessment.catalog, assessment.policy)
        batches = publisher.prepare(plan, candidates)
        results.append([batch.rows[0] for batch in batches])
        if time == target and source == profile and not warmup:
            publisher.publish(plan, candidates, orchestrator_run_id="assessment-seasonal-test")
    outside, match, different_grid, mixed_storm = results
    assert outside[1]["rain_reference_id"] is None
    assert not outside[1]["priority_level"]
    assert [r["rain_reference_mm"] for r in match] == [10, 20, 35]
    assert match[1]["priority_level"] == "MONITOR"
    assert match[1]["calibration_status"] == "experimental"
    assert different_grid[1]["rain_reference_id"] is None
    assert different_grid[1]["excess_threshold_ref_id"] is None
    assert different_grid[1]["runoff_threshold_ref_id"] == match[1]["runoff_threshold_ref_id"]
    assert mixed_storm[1]["rain_reference_id"] == match[1]["rain_reference_id"]
    assert mixed_storm[1]["excess_threshold_ref_id"] is None
    assert "EXCESS_RAINFALL_MM_THRESHOLD_UNAVAILABLE" in mixed_storm[1]["reason_codes"]
    stored = assessment._table(OUTPUT).scan().to_arrow().to_pylist()
    by_basin = {row["basin_id"]: row for row in stored if row["window_hours"] == 3}
    assert by_basin["1"]["excess_threshold_ref_id"] == match[1]["excess_threshold_ref_id"]
    assert by_basin["2"]["excess_threshold_ref_id"] is None
    assert "EXCESS_RAINFALL_MM_INSUFFICIENT_REFERENCE" in by_basin["2"]["reason_codes"]


def test_seasonal_experiment_is_rejected_in_operational_assessment(runtime):
    receipt = runtime.publish(runtime.plan(_request(runtime)), "seasonal-first")
    start = datetime(2025, 7, 15, tzinfo=UTC)
    request = AssessmentRequest(start=start, end=start + timedelta(hours=1), run_mode="operational",
                                as_of_time=datetime.now(UTC), reference_set_id=receipt["reference_set_id"])
    with pytest.raises(ValueError, match="retrospective"):
        runtime.assessment.plan(request)


def test_seasonal_reference_rejects_assessment_as_of_before_publication(runtime):
    receipt = runtime.publish(runtime.plan(_request(runtime)), "seasonal-first")
    start = datetime(2025, 7, 15, tzinfo=UTC)
    request = AssessmentRequest(start=start, end=start + timedelta(hours=1),
                                as_of_time=datetime(2026, 1, 1, tzinfo=UTC), reference_set_id=receipt["reference_set_id"])
    with pytest.raises(ValueError, match="No compatible audited Gold reference"):
        runtime.assessment.plan(request)


def test_seasonal_replay_cannot_assess_selection_year_even_after_publication(runtime):
    receipt = runtime.publish(runtime.plan(_request(runtime)), "seasonal-first")
    as_of = datetime.now(UTC) + timedelta(hours=1)
    selection_target = datetime(2024, 7, 15, tzinfo=UTC)
    request = AssessmentRequest(start=selection_target, end=selection_target + timedelta(hours=1),
                                as_of_time=as_of, reference_set_id=receipt["reference_set_id"])
    with pytest.raises(ValueError, match="seasonal model-selection cutoff"):
        runtime.assessment.plan(request)

    holdout_target = datetime(2025, 7, 15, tzinfo=UTC)
    plan = runtime.assessment.plan(request.model_copy(update={
        "start": holdout_target, "end": holdout_target + timedelta(hours=1),
        "warmup_start": holdout_target - timedelta(days=7),
    }))
    assert plan["reference_end"] == "2023-09-30T17:00:00+00:00"
    assert plan["seasonal_reference"]["selection_end"] == "2024-09-30T17:00:00+00:00"
    with pytest.raises(ValueError, match="seasonal model-selection cutoff"):
        runtime.assessment._with_request(plan, request)


@pytest.fixture
def live_request(runtime, monkeypatch):
    root = runtime.assessment.root
    folder = root / "live-study"
    folder.mkdir()
    config_path = Path("live-reference.json")
    monkeypatch.setattr(live_pdir, "REFERENCE_PATH", config_path)
    years = (2022, 2023, 2024)
    profile = ["pdir_now", "pdir_now_hourly", "pdir-test-grid"]
    parameters = {"warmup_hours": 48, "dry_gap_hours": 5, "initial_abstraction_ratio": 0.2,
                  "minimum_weather_coverage": 0.8, "minimum_cn_coverage": 0.95, "cn_snapshot": 202,
                  "basin_version": "v1", "cn_build_version": "cn-v1"}
    receipt = {
        **parameters, "cn_mode": "fixed_cn_ii", "clock": "archive_valid_time_only",
        "signal_sha256": "a" * 64, "basin_snapshot": 101, "weather_snapshot": 303, "basin_count": 2,
        "years": years, "periods": [[stamp.isoformat() for stamp in seasonal._study_period(year)] for year in years],
    }
    receipt_bytes = json.dumps(receipt).encode()
    (folder / "pdir-signals.json").write_bytes(receipt_bytes)
    thresholds = {
        "1": {"rain_1h_mm": 10, "rain_3h_mm": 20, "rain_6h_mm": 35, "excess_3h_mm": 8},
        "2": {"rain_1h_mm": 10, "rain_3h_mm": 20, "rain_6h_mm": 35, "excess_3h_mm": None},
    }
    rows = []
    for basin, metrics in thresholds.items():
        for signal, value in metrics.items():
            _, width, quantile = live_pdir._METRICS[signal]
            rows.append({
                "basin_id": basin, "signal": signal, "window_hours": width, "quantile": quantile,
                "source_id": profile[0], "source_product": profile[1], "source_grid_version": profile[2],
                "candidate_mm": value, "fit_sample_count": 5500, "fit_independent_storm_count": 28,
                "fit_tail_sample_count": 70, "fit_tail_storm_count": 5, "fit_eligible": True,
                "stable_across_fit_seasons": value is not None, "fit_reference_coverage_fraction": 5500 / 5856,
                "fit_coverage_by_year": {2022: 2750 / 2928, 2023: 2750 / 2928},
            })
    fit = {
        **parameters, "version": "pdir-trial-test", "status": "experimental", "cn_mode": "fixed_cn_ii",
        "validation": "coverage_and_workload_only", "eligible_for_operational_publish": False,
        "pdir_receipt_sha256": sha256(receipt_bytes).hexdigest(), "pdir_signals_sha256": receipt["signal_sha256"],
        "fit_years": years[:2], "holdout_year": years[-1], "months": [6, 7, 8, 9],
        "maximum_fit_year_quantile_ratio": 2, "basin_results": rows,
        "fit_quality_gate": {"minimum_samples": 240, "minimum_independent_storms": 10, "minimum_tail_samples": 10,
                             "minimum_coverage_fraction": 0.75, "minimum_tail_storms": 3},
    }
    fit_bytes = json.dumps(fit).encode()
    (folder / "experimental-reference.json").write_bytes(fit_bytes)
    (root / config_path).write_text(json.dumps({
        **parameters, "status": "experimental", "version": fit["version"], "months": fit["months"],
        "scope_id": assessment_scope_id("v1", thresholds), "profiles": dict.fromkeys(thresholds["1"], profile),
        "reference_sha256": sha256(fit_bytes).hexdigest(), "thresholds": thresholds,
    }))
    return models.LivePdirPublishRequest(mode=models.LIVE_PDIR_MODE, artifact_dir="live-study")


def test_pdir_live_trial_is_audited_idempotent_and_has_its_own_reference_kind(runtime, live_request):
    plan = runtime.plan(live_request)
    result = runtime.publish(runtime.fit(plan), "first-pdir")
    repeat = runtime.publish(runtime.fit(plan), "repeated-pdir")
    assert repeat == {"reference_set_id": result["reference_set_id"],
                      "snapshot_id": result["snapshot_id"], "status": "skipped"}
    assert (result["usable_rows"], result["warning_rows"], result["missing_metrics"]) == (7, 1, 0)
    snapshot, metadata = runtime.assessment._audited_snapshots(REFERENCE)[0]
    assert snapshot == result["snapshot_id"]
    assert metadata["reference_set_kind"] == models.LIVE_PDIR_KIND
    assert metadata["reference_years"] == [2022, 2023] and metadata["holdout_year"] == 2024
    assert metadata["eligible_for_operational_publish"] is False
    assert plan["pins"] == {BASIN: 101, CURVE_NUMBER: 202, WEATHER: 303}
    rows = runtime.assessment._table(REFERENCE).scan(snapshot_id=snapshot).to_arrow().to_pylist()
    assert len(rows) == 8 and len({r["reference_id"] for r in rows}) == 8
    assert {r["expected_count"] for r in rows} == {5856}
    rejected, = [r for r in rows if r["quality_status"] == "warning"]
    assert rejected["p95_mm"] is None and "UNSTABLE_FIT_SEASONS" in rejected["quality_flags_json"]

    target = datetime(2025, 7, 15, tzinfo=UTC)
    as_of = datetime.now(UTC) + timedelta(hours=1)
    for mode in ("operational", "retrospective"):
        request = AssessmentRequest(start=target, end=target + timedelta(hours=1), as_of_time=as_of, run_mode=mode,
                                    reference_set_id=result["reference_set_id"])
        with pytest.raises(ValueError, match="experimental PDIR references"):
            runtime.assessment._reference(request, "v1", as_of, "cn-v1")


def test_pdir_live_trial_rejects_changed_receipt(runtime, live_request):
    plan = runtime.plan(live_request)
    path = runtime.assessment.root / live_request.artifact_dir / "pdir-signals.json"
    with path.open("a", encoding="utf-8") as stream:
        stream.write("\n")
    with pytest.raises(ValueError, match="checksums"):
        runtime.publish(plan, "changed-pdir")
