"""Validate the Spark boundary before any successful River audit."""

import json
from dataclasses import asdict
from datetime import UTC, datetime

import pytest

from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationResult
from tests.unit.pipelines.silver_river.test_pipeline import _plan


def test_application_pins_all_inputs_selected_object_and_basin_version():
    from flashflood_data.pipelines.silver_river.runtime import river_application_request

    plan = _plan()
    req = river_application_request(plan, orchestrator_run_id="manual__river")
    assert req.snapshots == plan.snapshots
    assert req.entrypoint == "flashflood_data.pipelines.silver_river.spark_job"
    assert "source_object_id=new" in req.arguments
    assert "basin_version=basin-one" in req.arguments
    assert "config_hash=" + plan.config_hash in req.arguments
    assert req == river_application_request(plan, orchestrator_run_id="manual__river")


def _manifest():
    from flashflood_data.pipelines.silver_river.runtime import river_application_request

    plan = _plan()
    req = river_application_request(plan, orchestrator_run_id="manual__river")
    outputs = tuple(
        PublishedSnapshot(table, i + 1, 2, 1) for i, table in enumerate(plan.missing_outputs)
    )
    result = SparkApplicationResult(
        req.application_id, "succeeded", req.output_manifest_uri, outputs
    )
    row = {
        "pipeline_run_id": plan.pipeline_run_id,
        "dataset_id": plan.missing_outputs[0],
        "checked_at": datetime.now(UTC).isoformat(),
        "severity": "fatal",
        "status": "passed",
    }
    manifest = {
        "application_id": req.application_id,
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "config_hash": plan.config_hash,
        "algorithm_version": plan.algorithm_version,
        "dem_object_ids": list(plan.dem_object_ids),
        "outputs": [asdict(out) for out in outputs],
        "quality_rows": [row],
    }
    return plan, req, result, manifest


def test_manifest_validation_binds_identity_outputs_and_utc_quality_rows():
    from flashflood_data.pipelines.silver_river.runtime import validate_manifest

    plan, req, result, manifest = _manifest()
    outputs, rows = validate_manifest(manifest, plan=plan, request=req, result=result)
    assert outputs == result.published_snapshots
    assert rows[0]["checked_at"].tzinfo is not None
    for field, bad in [
        ("config_hash", "other"),
        ("application_id", "other"),
        ("build_signature", "other"),
        ("algorithm_version", "other"),
    ]:
        invalid = dict(manifest, **{field: bad})
        with pytest.raises(ValueError, match="identity"):
            validate_manifest(invalid, plan=plan, request=req, result=result)


@pytest.mark.parametrize(
    "change", ["duplicate_output", "wrong_snapshot", "fatal", "wrong_run", "naive"]
)
def test_invalid_manifest_never_qualifies_as_success(change):
    from flashflood_data.pipelines.silver_river.runtime import validate_manifest

    plan, req, result, manifest = _manifest()
    if change == "duplicate_output":
        manifest["outputs"].append(manifest["outputs"][0])
    if change == "wrong_snapshot":
        manifest["outputs"][0]["snapshot_id"] = 999
    if change == "fatal":
        manifest["quality_rows"][0]["status"] = "failed"
    if change == "wrong_run":
        manifest["quality_rows"][0]["pipeline_run_id"] = "other"
    if change == "naive":
        manifest["quality_rows"][0]["checked_at"] = "2026-11-15T00:00:00"
    with pytest.raises(ValueError):
        validate_manifest(manifest, plan=plan, request=req, result=result)


def test_manifest_json_roundtrip_preserves_output_evidence():
    from flashflood_data.pipelines.silver_river.runtime import validate_manifest

    plan, req, result, manifest = _manifest()
    outputs, _ = validate_manifest(
        json.loads(json.dumps(manifest)), plan=plan, request=req, result=result
    )
    assert len(outputs) == 3
