import json
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.pipelines.gold_basin_flood_assessment.live_pdir import plan_current
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import (
    AssessmentPublisher,
    prepare_sets,
)
from flashflood_data.pipelines.gold_impact.assessment import current_assessment
from flashflood_data.shared.basin_scope import assessment_scope_id
from flashflood_data.shared.quality import load_quality_policy

TARGET = datetime(2027, 7, 26, 15, tzinfo=UTC)
NOW = TARGET + timedelta(minutes=6)


@pytest.fixture
def input_set():
    profile = ["pdir_now", "pdir_now_hourly", "grid"]
    basins = ("100", "101")
    scope = assessment_scope_id("basin-v", basins)
    case = {"rain_1h_mm": 8, "rain_3h_mm": 20, "rain_6h_mm": 35, "excess_3h_mm": 2}
    reference = {
        "version": "test-reference", "reference_set_id": "ref-set-1", "reference_snapshot_id": 1,
        "basin_version": "basin-v", "cn_build_version": "cn-v", "cn_snapshot": 5,
        "artifact_sha256": "checksum", "scope_id": scope,
        "reference_pins": {"gold.basin_scs_cn_reference": 1, "silver.basin_curve_number": 5},
        "months": [6, 7, 8, 9], "profiles": {"rain_1h_mm": profile},
        "thresholds": dict.fromkeys(basins, case),
        "reference_ids": {basin: dict.fromkeys(case, "gold-id") for basin in basins},
    }
    values = {
        "rainfall": {width: {"value_mm": 55, "threshold_mm": limit, "exceeds": True}
                     for width, limit in (("1", 8), ("3", 20), ("6", 35))},
        "excess": {"value_mm": 3, "threshold_mm": 2, "exceeds": True},
        "rainfall_excess_policy": {"priority_level": "PRIORITY_REVIEW", "policy_data_status": "OK"},
        "upstream": [],
    }
    document = {
        "target_time": TARGET.isoformat(), "status": "EXPERIMENTAL", "publication": "PROVISIONAL",
        "scope_id": scope, "basin_version": "basin-v", "source": profile[0], "source_product": profile[1],
        "source_grid_version": profile[2], "cn_snapshot_id": "5", "weather_snapshot_id": None,
        "graph_version": "kg-version", "reference_set_id": "ref-set-1", "reference_snapshot_id": "1",
        "threshold_version": "test-reference", "evidence_available_at": NOW.isoformat(),
        "stream_inputs": [], "silver_inputs": [], "basins": dict.fromkeys(basins, values),
    }
    checksum = sha256(json.dumps(document, sort_keys=True).encode()).hexdigest()
    document.update(as_of_time=NOW.isoformat(), published_at=NOW.isoformat(), revision=checksum)
    return document, reference


def test_same_current_set_drives_graph_and_simulated_routing(input_set):
    document, reference = input_set
    plan, rows = plan_current(document, reference, now=NOW)
    (batch,) = prepare_sets(plan, rows)
    assert {row["assessment_set_id"] for row in batch.rows} == {batch.set_id}
    assert {row["target_time"] for row in batch.rows} == {TARGET}
    assert {row["basin_id"] for row in batch.rows} == set(reference["thresholds"])
    for row in batch.rows:
        assert row["rain_reference_id"] == row["excess_threshold_ref_id"] == "gold-id"
        assert current_assessment(row, allow_experimental_routing=True)["routing_ready"]
        assert current_assessment(row)["priority_level"] == "PRIORITY_REVIEW"
        assert current_assessment(row)["routing_ready"] is False
        refs = json.loads(row["source_refs"])
        assert refs["classification"]["graph_version"] == "kg-version"
        assert refs["classification"]["reference_set_id"] == "ref-set-1"


def test_demo_wrong_reference_stale_or_incomplete_set_cannot_publish(input_set):
    document, reference = input_set
    for item in (
        {**document, "publication": "DEMO"},
        {**document, "reference_set_id": "other"},
        {**document, "basins": {"100": document["basins"]["100"]}},
    ):
        with pytest.raises(ValueError, match="approved scope"):
            plan_current(item, reference, now=NOW)
    with pytest.raises(ValueError, match="publication time"):
        plan_current(document, reference, now=TARGET + timedelta(hours=3))


def test_pdir_current_is_committed_once_and_hands_off_the_audited_graph(input_set, tmp_path):
    document, reference = input_set
    plan, rows = plan_current(document, reference, now=NOW)
    catalog = SqlCatalog("trial", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    config = Path(__file__).resolve().parents[3] / "config/quality/gold_basin_flood_assessment.yaml"
    publisher = AssessmentPublisher(catalog, load_quality_policy(config))
    first = publisher.publish(plan, rows, orchestrator_run_id="live-first")
    second = publisher.publish(plan, rows, orchestrator_run_id="live-retry")
    assert first["status"] == "succeeded" and second["status"] == "skipped"
    assert first["sets"] == second["sets"]
    (asset,) = first["sets"]
    assert asset["row_count"] == 2 and asset["graph_version"] == "kg-version"
    table = catalog.load_table(("gold", "basin_flood_assessment"))
    assert table.scan(snapshot_id=asset["snapshot_id"]).count() == 2
