from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord


def test_road_plan_changes_on_osm_or_basin_not_unrelated_meta():
    from flashflood_data.pipelines.silver_road.pipeline import INPUTS, OUTPUTS, plan_road_build

    def plan(osm=1, basin=2, meta=3, history=(), **kwargs):
        return plan_road_build(
            tuple(
                PinnedSnapshot(name, snapshot) for name, snapshot in zip(INPUTS, (osm, meta, basin))
            ),
            source_object_id="osm-source",
            basin_version="basin-current",
            config_hash="a" * 64,
            algorithm_version="road-algorithm",
            policy_id="road-policy-v1",
            contract_version="v1",
            history=history,
            **kwargs,
        )

    first = plan()
    assert first.action == "build"
    assert plan(meta=4).build_signature == first.build_signature
    assert plan(osm=4).build_signature != first.build_signature
    assert plan(basin=4).road_version == first.road_version
    assert type(first).from_document(first.to_document()) == first
    done = BuildRecord(first.pipeline_run_id, "succeeded", first.build_signature, OUTPUTS)
    assert plan(history=(done,)).action == "skip"
    partial = BuildRecord(first.pipeline_run_id, "succeeded", first.build_signature, OUTPUTS[:1])
    assert plan(history=(partial,)).missing_outputs == OUTPUTS[1:]
    old_scope = plan(routing_aoi_version="routing-" + "a" * 64)
    new_scope = plan(routing_aoi_version="routing-" + "b" * 64)
    assert old_scope.routing_aoi_version == "routing-" + "a" * 64
    assert new_scope.road_version != old_scope.road_version
    assert new_scope.build_signature != old_scope.build_signature


def test_replaying_published_road_does_not_reset_audit(monkeypatch):
    from unittest.mock import Mock

    from flashflood_data.pipelines.silver_road import runtime
    from flashflood_data.pipelines.silver_road.pipeline import INPUTS, OUTPUTS, plan_road_build

    plan = plan_road_build(
        tuple(PinnedSnapshot(name, index) for index, name in enumerate(INPUTS, 1)),
        source_object_id="osm-source",
        basin_version="basin-current",
        config_hash="a" * 64,
        algorithm_version="road-algorithm",
        policy_id="road-policy-v1",
        contract_version="v1",
    )
    road = runtime.RoadRuntime(None, None, None, None, None, plan.config_hash, (), None)
    monkeypatch.setattr(
        road,
        "_history",
        lambda: (BuildRecord(plan.pipeline_run_id, "succeeded", plan.build_signature, OUTPUTS),),
    )
    meta = Mock()
    monkeypatch.setattr(runtime, "MetaRecorder", meta)
    assert road.execute(plan, "publish")["status"] == "skipped"
    meta.assert_not_called()


def test_routing_osm_pin_requires_successful_matching_bronze_audit(tmp_path):
    from datetime import UTC, datetime

    import pyarrow as pa
    import pytest
    from pyiceberg.catalog.sql import SqlCatalog

    from flashflood_data.pipelines.silver_road.runtime import RoadRuntime
    from flashflood_data.shared.metadata.service import MetaRecorder
    from flashflood_data.storage.iceberg_tables import IcebergTableStore

    catalog = SqlCatalog("road_fixture", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    for namespace in ("meta", "bronze"):
        catalog.create_namespace(namespace)
    store = IcebergTableStore(catalog)
    table = store.ensure_table(("bronze", "osm_feature_raw"))
    schema = table.schema().as_arrow()
    now = datetime.now(UTC)
    audit = MetaRecorder(store)
    scope = "routing-" + "1" * 64

    def publish(run_id, version, status):
        row = {
            "object_id": "osm", "osm_id": "1", "osm_type": "way", "tags_json": "{}",
            "crs": "EPSG:4326", "ingest_run_id": run_id,
            "parser_version": f"v3-routing-inputs|road_aoi:{version}", "quality_status": "passed",
        }
        table.append(pa.Table.from_pylist([row], schema=schema))
        snapshot_id = table.current_snapshot().snapshot_id
        qualified_table = "road_fixture.bronze.osm_feature_raw"
        audit.record_run({
            "pipeline_run_id": run_id, "orchestrator_run_id": run_id,
            "job_name": "bronze_parse:geofabrik_vietnam_snapshot",
            "config_hash": "a" * 64, "retry_count": 0,
            "started_at": now, "finished_at": now,
            "published_at": now if status == "succeeded" else None, "status": status,
        })
        audit.record_snapshot_ref(
            pipeline_run_id=run_id, table_name=qualified_table, iceberg_snapshot_id=snapshot_id,
            role="output", quality_status="passed", created_at=now,
        )
        audit.record_lineage(
            pipeline_run_id=run_id, input_object_id="osm", output_table=qualified_table,
            output_snapshot_id=snapshot_id, transform_role="source",
            mapping_version=f"v3-routing-inputs|osm:v3-routing-inputs|aoi:legacy|road_aoi:{version}",
            created_at=now,
        )
        return snapshot_id

    publish("wrong-scope", "routing-" + "2" * 64, "succeeded")
    publish("failed-scope", scope, "failed")
    road = RoadRuntime(catalog, None, None, None, None, "", (), None)
    with pytest.raises(ValueError, match="audited Bronze OSM"):
        road._audited_routing_osm_pin("osm", scope)
    snapshot_id = publish("correct", scope, "succeeded")
    assert road._audited_routing_osm_pin("osm", scope) == PinnedSnapshot(
        "bronze.osm_feature_raw", snapshot_id
    )
