"""Protect River revision choice, provenance and rerun decisions."""

from datetime import UTC, datetime

import pytest

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord


def _inputs():
    return (
        PinnedSnapshot("bronze.river_reach_raw", 10),
        PinnedSnapshot("silver.dim_basin", 20),
        PinnedSnapshot("meta.source_objects", 30),
        PinnedSnapshot("bronze.raster_coverage", 40),
    )


def _plan(**changes):
    from flashflood_data.pipelines.silver_river.pipeline import plan_river_build

    values = {
        "snapshots": _inputs(),
        "config_hash": "c" * 64,
        "source_object_id": "new",
        "basin_version": "basin-one",
        "dem_object_ids": ("dem-1",),
        "policy_id": "silver_river_network-v1",
        "algorithm_version": "normalize-v1:topology-v1:overlay-v1:revision-v1",
        "contract_version": "1",
        "history": (),
    }
    values.update(changes)
    return plan_river_build(**values)


def test_revision_selects_newest_available_object_already_in_pinned_bronze():
    from flashflood_data.pipelines.silver_river.pipeline import select_current_source_object

    rows = [
        {
            "object_id": oid,
            "source_id": "hydrorivers_v10",
            "status": "available",
            "retrieved_at": datetime(2026, 11, day, tzinfo=UTC),
        }
        for oid, day in [("old", 1), ("repair", 2), ("not-parsed", 3)]
    ]
    assert select_current_source_object({"old", "repair"}, rows, "hydrorivers_v10") == "repair"
    rows[1]["status"] = "quarantined"
    assert select_current_source_object({"old", "repair"}, rows, "hydrorivers_v10") == "old"
    with pytest.raises(ValueError, match="available"):
        select_current_source_object({"not-present"}, rows, "hydrorivers_v10")


def test_identical_successful_build_skips_but_failed_audit_does_not():
    from flashflood_data.pipelines.silver_river.pipeline import RIVER_OUTPUTS

    first = _plan()
    failed = BuildRecord(first.pipeline_run_id, "failed", first.build_signature, RIVER_OUTPUTS)
    assert _plan(history=(failed,)).action == "build"
    completed = BuildRecord(
        first.pipeline_run_id, "succeeded_with_warning", first.build_signature, RIVER_OUTPUTS
    )
    repeated = _plan(history=(completed,))
    assert repeated.action == "skip"
    assert repeated.pipeline_run_id == first.pipeline_run_id
    assert repeated.missing_outputs == ()


def test_each_input_and_selected_revision_changes_build_signature():
    original = _plan()
    assert _plan(source_object_id="repair-2").build_signature != original.build_signature
    assert _plan(basin_version="basin-two").build_signature != original.build_signature
    assert _plan(config_hash="d" * 64).build_signature != original.build_signature
    for i, item in enumerate(_inputs()):
        inputs = list(_inputs())
        inputs[i] = PinnedSnapshot(item.table, item.snapshot_id + 1)
        assert _plan(snapshots=inputs).build_signature != original.build_signature


def test_plan_roundtrip_and_partial_success_only_repairs_missing_output():
    from flashflood_data.pipelines.silver_river.pipeline import RIVER_OUTPUTS, RiverBuildPlan

    first = _plan()
    prior = BuildRecord(
        first.pipeline_run_id, "succeeded", first.build_signature, RIVER_OUTPUTS[:1]
    )
    partial = _plan(history=(prior,))
    assert partial.action == "repair"
    assert partial.missing_outputs == RIVER_OUTPUTS[1:]
    assert RiverBuildPlan.from_document(partial.to_document()) == partial
    malformed = partial.to_document()
    malformed["snapshots"] = malformed["snapshots"][:-1]
    with pytest.raises(ValueError, match="pins"):
        RiverBuildPlan.from_document(malformed)


def test_basin_version_requires_successful_audit_and_output_reference():
    from flashflood_data.pipelines.silver_river.pipeline import select_current_basin_version

    runs = [
        {
            "pipeline_run_id": "old",
            "status": "succeeded",
            "metrics_json": '{"build_signature":"1111111111111111aa"}',
            "published_at": datetime(2026, 11, 1, tzinfo=UTC),
        },
        {
            "pipeline_run_id": "new",
            "status": "failed",
            "metrics_json": '{"build_signature":"2222222222222222bb"}',
            "published_at": datetime(2026, 11, 2, tzinfo=UTC),
        },
    ]
    refs = [
        {"pipeline_run_id": k, "table_name": "silver.dim_basin", "role": "output"}
        for k in ("old", "new")
    ]
    versions = {"basin-1111111111111111", "basin-2222222222222222"}
    assert select_current_basin_version(versions, runs, refs) == "basin-1111111111111111"
    runs[1]["status"] = "succeeded"
    assert select_current_basin_version(versions, runs, refs) == "basin-2222222222222222"
    with pytest.raises(ValueError, match="audited"):
        select_current_basin_version(versions, runs, [])


def test_repair_object_keeps_provider_retrieval_time_but_new_publication_wins():
    from flashflood_data.pipelines.silver_river.pipeline import select_current_source_object

    provider_time = datetime(2026, 1, 1, tzinfo=UTC)
    rows = [
        {
            "object_id": "old-subset",
            "source_id": "hydrorivers_v10",
            "status": "available",
            "retrieved_at": provider_time,
            "first_seen_at": datetime(2026, 10, 1, tzinfo=UTC),
        },
        {
            "object_id": "repaired-subset",
            "source_id": "hydrorivers_v10",
            "status": "available",
            "retrieved_at": provider_time,
            "first_seen_at": datetime(2026, 11, 8, tzinfo=UTC),
        },
    ]
    assert (
        select_current_source_object({"old-subset", "repaired-subset"}, rows, "hydrorivers_v10")
        == "repaired-subset"
    )
    rows[1]["first_seen_at"] = rows[0]["first_seen_at"]
    with pytest.raises(ValueError, match="ambiguous"):
        select_current_source_object({"old-subset", "repaired-subset"}, rows, "hydrorivers_v10")


def test_dem_revision_selection_is_part_of_build_identity():
    first = _plan()
    assert _plan(dem_object_ids=("dem-2",)).build_signature != first.build_signature


def test_core_plan_does_not_rebuild_for_metadata_only_revision():
    from flashflood_data.pipelines.silver_river.pipeline import (
        CORE_INPUTS,
        plan_river_build,
    )
    from flashflood_data.shared.spark.models import PinnedSnapshot

    def plan(meta_id):
        return plan_river_build(
            tuple(
                PinnedSnapshot(table, meta_id if table == "meta.source_objects" else 1)
                for table in CORE_INPUTS
            ),
            config_hash="config",
            source_object_id="river-object",
            basin_version="basin-v1",
            dem_object_ids=(),
            policy_id="policy",
            algorithm_version="algorithm",
            contract_version="v1",
            history=(),
            stage="core",
        )

    assert plan(1).build_signature == plan(2).build_signature
    assert plan(1).missing_outputs == (
        "silver.dim_river_reach",
        "silver.river_reach_edge",
        "silver.river_basin",
    )
