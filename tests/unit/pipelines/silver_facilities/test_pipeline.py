"""Build planning, revision selection, and Spark request contracts."""

from datetime import datetime, timezone

import pytest

from flashflood_data.pipelines.silver_facilities.pipeline import (
    INPUT_TABLES,
    OUTPUT_TABLES,
    FacilitiesExecutionPlan,
    build_facilities_execution_plan,
    select_current_osm_object,
)
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord

_NOW = datetime(2026, 11, 1, tzinfo=timezone.utc)
_PINS = tuple(PinnedSnapshot(name, index) for index, name in enumerate(INPUT_TABLES, start=1))


def test_osm_revision_selection_uses_metadata_time_and_rejects_ties() -> None:
    source_rows = [
        {"object_id": "old", "source_id": "osm", "status": "available", "retrieved_at": _NOW.replace(day=1)},
        {"object_id": "new", "source_id": "osm", "status": "available", "provider_issued_at": "2026-11-02T00:00:00Z"},
        {"object_id": "unavailable", "source_id": "osm", "status": "unavailable", "retrieved_at": _NOW},
    ]
    assert select_current_osm_object(
        bronze_object_ids=("old", "new", "unavailable"),
        source_objects=source_rows,
        source_id="osm",
    ) == "new"

    source_rows.append({
        "object_id": "also-new", "source_id": "osm", "status": "available",
        "provider_issued_at": "2026-11-02T00:00:00Z",
    })
    with pytest.raises(ValueError, match="authority is ambiguous"):
        select_current_osm_object(
            bronze_object_ids=("old", "new", "also-new"),
            source_objects=source_rows,
            source_id="osm",
        )


def test_execution_plan_is_deterministic_and_can_skip_completed_bundle() -> None:
    kwargs = dict(
        snapshots=_PINS,
        base_config_hash="config-hash",
        policy_id="policy-v1",
        algorithm_version="facilities-v1",
        contract_version="1",
        osm_object_id="osm-current",
    )
    first = build_facilities_execution_plan(**kwargs, history=())
    assert first.action == "build"
    assert first.missing_outputs == OUTPUT_TABLES
    history = (
        BuildRecord(
            pipeline_run_id=first.pipeline_run_id,
            status="succeeded",
            build_signature=first.build_signature,
            completed_outputs=OUTPUT_TABLES,
        ),
    )
    replay = build_facilities_execution_plan(**kwargs, history=history)
    assert replay.action == "skip"
    assert replay.build_signature == first.build_signature
    assert FacilitiesExecutionPlan.from_document(replay.to_document()) == replay


def test_application_request_pins_all_required_snapshots() -> None:
    from flashflood_data.pipelines.silver_facilities.runtime import facilities_application_request

    plan = build_facilities_execution_plan(
        snapshots=_PINS,
        base_config_hash="config-hash",
        policy_id="policy-v1",
        algorithm_version="facilities-v1",
        contract_version="1",
        osm_object_id="osm-current",
        history=(),
    )
    request = facilities_application_request(plan, orchestrator_run_id="manual-run-1")
    assert request.pipeline == "silver_facilities"
    assert request.entrypoint == "flashflood_data.pipelines.silver_facilities.spark_job"
    assert {snapshot.table for snapshot in request.snapshots} == set(INPUT_TABLES)
    assert set(request.arguments) == {
        "osm_object_id=osm-current",
        "orchestrator_run_id=manual-run-1",
    }


def test_manifest_requires_both_tables_and_a_complete_bundle_marker() -> None:
    import json

    from flashflood_data.pipelines.silver_facilities.runtime import (
        facilities_application_request,
        validate_facilities_manifest,
    )
    from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationResult

    plan = build_facilities_execution_plan(
        snapshots=_PINS,
        base_config_hash="config-hash",
        policy_id="policy-v1",
        algorithm_version="facilities-v1",
        contract_version="1",
        osm_object_id="osm-current",
        history=(),
    )
    request = facilities_application_request(plan, orchestrator_run_id="manual-run-1")
    outputs = (
        PublishedSnapshot("silver.dim_facility", 11, 10, 1),
        PublishedSnapshot("silver.facility_basin", 12, 12, 1),
    )
    result = SparkApplicationResult(
        application_id=request.application_id,
        status="succeeded",
        output_manifest_uri=request.output_manifest_uri,
        published_snapshots=outputs,
    )
    manifest = {
        "application_id": result.application_id,
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "bundle_complete": True,
        "outputs": [json.loads(json.dumps(output.__dict__)) for output in outputs],
    }

    assert validate_facilities_manifest(manifest, plan=plan, result=result)["bundle_complete"] is True
    manifest["bundle_complete"] = False
    with pytest.raises(ValueError, match="complete bundle"):
        validate_facilities_manifest(manifest, plan=plan, result=result)


def test_skip_plan_does_not_need_a_catalog_or_submit_spark() -> None:
    from flashflood_data.pipelines.silver_facilities.runtime import FacilitiesRuntime

    first = build_facilities_execution_plan(
        snapshots=_PINS,
        base_config_hash="config-hash",
        policy_id="policy-v1",
        algorithm_version="facilities-v1",
        contract_version="1",
        osm_object_id="osm-current",
        history=(),
    )
    plan = build_facilities_execution_plan(
        snapshots=_PINS,
        base_config_hash="config-hash",
        policy_id="policy-v1",
        algorithm_version="facilities-v1",
        contract_version="1",
        osm_object_id="osm-current",
        history=(BuildRecord(first.pipeline_run_id, "succeeded", first.build_signature, OUTPUT_TABLES),),
    )

    class Submitter:
        def submit(self, _request):
            raise AssertionError("skip must not submit Spark")

    runtime = FacilitiesRuntime(
        catalog=object(),
        object_store=object(),
        submitter=Submitter(),
        config=object(),
        policy=object(),
        config_hash="config-hash",
    )
    assert runtime.execute(plan, orchestrator_run_id="manual-run")["status"] == "skipped"
