"""Real local Iceberg/Meta, fake external Spark gateway; no production I/O."""

import hashlib
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from shapely.geometry import LineString, box

from flashflood_data.pipelines.silver_river.config import load_river_config
from flashflood_data.pipelines.silver_river.pipeline import RIVER_OUTPUTS, RiverBuildPlan
from flashflood_data.pipelines.silver_river.runtime import RiverSilverRuntime
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationResult
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).parents[3]
NOW = datetime(2026, 11, 15, tzinfo=UTC)


def _row(name, **values):
    row = {}
    for field in table_schema(tuple(name.split("."))):
        typ = field.type
        if field.nullable:
            value = None
        elif pa.types.is_string(typ):
            value = "fixture"
        elif pa.types.is_timestamp(typ):
            value = NOW
        elif pa.types.is_binary(typ):
            value = LineString([(105, 21), (105.01, 21)]).wkb
        elif pa.types.is_list(typ):
            value = [105.0, 21.0, 105.01, 21.01]
        elif pa.types.is_boolean(typ):
            value = False
        else:
            value = 1
        row[field.name] = value
    return dict(row, **values)


def _append(catalog, name, rows):
    table = IcebergTableStore(catalog).ensure_table(tuple(name.split(".")))
    if name in RIVER_OUTPUTS and table.current_snapshot() is not None:
        return table.current_snapshot().snapshot_id
    table.append(pa.Table.from_pylist(rows, schema=table_schema(tuple(name.split(".")))))
    return table.current_snapshot().snapshot_id


@pytest.mark.parametrize(
    "interrupt_audit,expire_output,fatal",
    [
        (False, False, False),
        (True, False, False),
        (False, True, False),
        (True, True, False),
        (False, False, True),
    ],
)
def test_river_discover_publish_audit_replay_and_skip(
    tmp_path, monkeypatch, interrupt_audit, expire_output, fatal
):
    catalog = SqlCatalog(
        "fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "warehouse").as_uri()
    )
    for namespace in ("meta", "bronze", "silver", "quarantine"):
        catalog.create_namespace(namespace)
    for oid in ("old", "repair"):
        _append(
            catalog,
            "bronze.river_reach_raw",
            [
                _row(
                    "bronze.river_reach_raw",
                    object_id=oid,
                    source_id="hydrorivers_v10",
                    source_feature_id="1",
                    crs="EPSG:4326",
                    source_fields_json='{"HYRIV_ID":1}',
                )
            ],
        )
    _append(
        catalog,
        "meta.source_objects",
        [
            _row(
                "meta.source_objects",
                object_id=oid,
                source_id="hydrorivers_v10",
                status="available",
                retrieved_at=NOW + timedelta(hours=i),
            )
            for i, oid in enumerate(("old", "repair", "not-parsed"))
        ],
    )
    _append(
        catalog,
        "meta.source_objects",
        [
            _row(
                "meta.source_objects",
                object_id="dem-1",
                asset_id="dem-tile",
                source_id="cop_dem_glo30_2024_1",
                status="available",
                checksum="a" * 64,
                object_uri="s3://raw/dem.DEM",
                retrieved_at=NOW,
                first_seen_at=NOW,
            )
        ],
    )
    _append(
        catalog,
        "bronze.raster_coverage",
        [
            _row(
                "bronze.raster_coverage",
                object_id="dem-1",
                band_or_layer="band-1",
                property="elevation",
                quality_status="passed",
                object_uri="s3://raw/dem.DEM",
                checksum="a" * 64,
                bbox_wgs84=[104, 20, 106, 22],
            )
        ],
    )
    _append(
        catalog,
        "silver.dim_basin",
        [
            _row(
                "silver.dim_basin",
                basin_id="101",
                basin_version="basin-1111111111111111",
                geometry_wkb=box(104, 20, 106, 22).wkb,
            )
        ],
    )
    _append(
        catalog,
        "meta.pipeline_runs",
        [
            _row(
                "meta.pipeline_runs",
                pipeline_run_id="basin-proof",
                job_name="silver_basin_topology",
                status="succeeded",
                metrics_json='{"build_signature":"1111111111111111aa"}',
                published_at=NOW,
            )
        ],
    )
    _append(
        catalog,
        "meta.table_snapshot_ref",
        [
            _row(
                "meta.table_snapshot_ref",
                pipeline_run_id="basin-proof",
                table_name="silver.dim_basin",
                role="output",
                iceberg_snapshot_id=catalog.load_table(("silver", "dim_basin"))
                .current_snapshot()
                .snapshot_id,
            )
        ],
    )
    config = load_river_config(ROOT / "config/pipelines/silver/river_network.yaml")
    policy_path = ROOT / config.quality_policy_path
    policy = load_quality_policy(policy_path)
    config_hash = hashlib.sha256(
        json.dumps(config.model_dump(mode="json"), sort_keys=True, separators=(",", ":")).encode()
        + policy_path.read_bytes()
    ).hexdigest()
    manifests = {}
    submissions = []

    class Store:
        def read(self, key):
            return manifests[key]

        def exists(self, key):
            return key in manifests

    class Gateway:
        def submit(self, request):
            from flashflood_data.pipelines.silver_river.spark_job import (
                manifest_payload,
                parse_job_arguments,
                river_data_version,
            )
            from flashflood_data.shared.spark.manifest import manifest_key

            submissions.append(request)
            args = parse_job_arguments(request)
            assert "source_object_id=repair" in request.arguments
            version = river_data_version(
                args.source_object_id, config, basin_version=args.basin_version
            )
            rows = {
                RIVER_OUTPUTS[0]: _row(
                    RIVER_OUTPUTS[0],
                    river_reach_id="hydrorivers_v10:1",
                    river_version=version,
                    source_object_id="repair",
                ),
                RIVER_OUTPUTS[1]: _row(
                    RIVER_OUTPUTS[1],
                    upstream_reach_id="hydrorivers_v10:1",
                    river_version=version,
                    quality_status="passed",
                ),
                RIVER_OUTPUTS[2]: _row(
                    RIVER_OUTPUTS[2],
                    river_reach_id="hydrorivers_v10:1",
                    river_version=version,
                    basin_id="101",
                    basin_version="basin-1111111111111111",
                    length_inside_km=1.0,
                    intersection_ratio=1.0,
                    spatial_relation="within",
                    quality_status="passed",
                ),
            }
            if fatal:
                name = "quarantine.rejected_rows"
                rejected = _row(
                    name,
                    layer="silver",
                    pipeline_run_id=request.pipeline_run_id,
                    source_record_key="bad-record",
                    rule_ids=["river_identity"],
                    input_table="bronze.river_reach_raw",
                    input_snapshot_id=plan.snapshots[0].snapshot_id,
                    record_json="{}",
                    reason_codes_json='["river_identity"]',
                )
                outputs = (PublishedSnapshot(name, _append(catalog, name, [rejected]), 1, 1),)
            else:
                outputs = tuple(
                    PublishedSnapshot(name, _append(catalog, name, [rows[name]]), 1, 1)
                    for name in args.outputs
                )
            findings = (
                QualityFinding(
                    rule_id="river_topology_acyclic",
                    rule_version="v1",
                    status="failed" if fatal else "passed",
                    severity="fatal",
                    scope_key=RIVER_OUTPUTS[1],
                    observed_value={"failed_row_count": int(fatal)},
                    failed_row_count=int(fatal),
                ),
            )
            quality = quality_rows(
                findings,
                pipeline_run_id=request.pipeline_run_id,
                dataset_id=RIVER_OUTPUTS[1],
                checked_at=NOW,
            )
            manifests[manifest_key(request.output_manifest_uri)] = manifest_payload(
                request,
                algorithm_version=config.algorithm_version,
                config_hash=config_hash,
                outputs=outputs,
                quality_rows=quality,
                status="failed" if fatal else "succeeded",
                osm_object_id=args.osm_object_id,
            ).encode()
            return SparkApplicationResult(
                request.application_id,
                "failed" if fatal else "succeeded",
                request.output_manifest_uri,
                outputs,
                error_code="river_quality_blocked" if fatal else None,
            )

    runtime = RiverSilverRuntime(
        catalog=catalog,
        object_store=Store(),
        submitter=Gateway(),
        config=config,
        policy=policy,
        config_hash=config_hash,
    )
    plan = runtime.plan()
    assert plan.source_object_id == "repair"
    assert plan.basin_version == "basin-1111111111111111"
    assert plan.action == "build"
    if fatal:
        with pytest.raises(RuntimeError, match="river_quality_blocked"):
            runtime.execute(plan, orchestrator_run_id="manual__blocked")
        tables = IcebergTableStore(catalog)
        run = tables.get_meta_row(
            ("meta", "pipeline_runs"), {"pipeline_run_id": plan.pipeline_run_id}
        )
        assert run["status"] == "failed"
        for name in RIVER_OUTPUTS:
            assert catalog.load_table(tuple(name.split("."))).current_snapshot() is None
        assert len(catalog.load_table(("quarantine", "rejected_rows")).scan().to_arrow()) == 1
        quality = tables.get_keyed_rows(
            ("meta", "quality_results"), {"pipeline_run_id": plan.pipeline_run_id}
        )
        assert quality[0]["severity"] == "fatal" and quality[0]["status"] == "failed"
        refs = tables.get_keyed_rows(
            ("meta", "table_snapshot_ref"), {"pipeline_run_id": plan.pipeline_run_id}
        )
        assert len(refs) == 1 and refs[0]["table_name"] == "quarantine.rejected_rows"
        assert runtime.plan().action == "build"
        return
    if interrupt_audit:

        def fail(_self, _rows):
            raise RuntimeError("temporary audit interruption")

        with monkeypatch.context() as m:
            m.setattr(MetaRecorder, "record_lineages", fail)
            with pytest.raises(RuntimeError, match="temporary audit"):
                runtime.execute(plan, orchestrator_run_id="manual__river")
        assert runtime.plan().action == "build"
    result = runtime.execute(plan, orchestrator_run_id="manual__river-retry")
    assert result["status"] == "succeeded"
    assert len(submissions) == 1
    if expire_output:
        catalog.drop_table(("silver", "dim_river_reach"))
        assert (
            runtime.execute(plan, orchestrator_run_id="manual__repair-stale-manifest")["status"]
            == "succeeded"
        )
        assert len(submissions) == 2
    repeated = runtime.plan()
    assert repeated.action == "skip"
    assert runtime.execute(repeated, orchestrator_run_id="manual__river-2")["status"] == "skipped"
    for name in RIVER_OUTPUTS:
        assert len(catalog.load_table(tuple(name.split("."))).scan().to_arrow()) == 1
    tables = IcebergTableStore(catalog)
    run = tables.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": plan.pipeline_run_id})
    assert run["status"] == "succeeded"
    published_reach = (
        catalog.load_table(("silver", "dim_river_reach"))
        .scan(selected_fields=("river_version",))
        .to_arrow()
        .to_pylist()[0]
    )
    assert json.loads(run["metrics_json"])["build_metadata"] == published_reach
    refs = tables.get_keyed_rows(
        ("meta", "table_snapshot_ref"), {"pipeline_run_id": plan.pipeline_run_id}
    )
    assert len([r for r in refs if r["role"] == "input"]) == 4
    assert len([r for r in refs if r["role"] == "output"]) == 3 + int(expire_output)
    lineage = tables.get_keyed_rows(
        ("meta", "lineage_edges"), {"pipeline_run_id": plan.pipeline_run_id}
    )
    assert len(lineage) == 18 + 6 * int(expire_output)  # Keep old and repaired output lineage.
    if not interrupt_audit and not expire_output:
        _append(
            catalog,
            "bronze.osm_feature_raw",
            [_row("bronze.osm_feature_raw", object_id="osm-1", osm_type="way", osm_id="1")],
        )
        _append(
            catalog,
            "meta.source_objects",
            [
                _row(
                    "meta.source_objects",
                    object_id="osm-1",
                    source_id="geofabrik_vietnam_snapshot",
                    status="available",
                    retrieved_at=NOW,
                    first_seen_at=NOW,
                )
            ],
        )
        staged = runtime.plan_dag()
        new_core = RiverBuildPlan.from_document(staged["core"])
        assert new_core.stage == "core"
        assert runtime.execute(new_core, orchestrator_run_id="staged")["status"] == "succeeded"
        core_audit = tables.get_meta_row(
            ("meta", "pipeline_runs"), {"pipeline_run_id": new_core.pipeline_run_id}
        )
        assert json.loads(core_audit["metrics_json"])["build_metadata"] == published_reach
        for stage, output in (("osm", RIVER_OUTPUTS[0]), ("hydraulics", RIVER_OUTPUTS[1])):
            assert (
                runtime.execute_enrichment(staged, stage, orchestrator_run_id="staged")["status"]
                == "succeeded"
            )
            req = submissions[-1]
            enrichment_audit = tables.get_meta_row(
                ("meta", "pipeline_runs"), {"pipeline_run_id": req.pipeline_run_id}
            )
            assert "build_metadata" not in json.loads(enrichment_audit["metrics_json"])
            assert f"stage={stage}" in req.arguments
            assert f"outputs={output}" in req.arguments
            assert "bronze.river_reach_raw" not in {pin.table for pin in req.snapshots}
            if stage == "osm":
                assert "osm_object_id=osm-1" in req.arguments
        assert len(submissions) == 4

        # A new OSM snapshot only refreshes OSM. The shared Meta snapshot
        # also moves, but does not invalidate core or the DEM result.
        _append(
            catalog,
            "bronze.osm_feature_raw",
            [_row("bronze.osm_feature_raw", object_id="osm-2", osm_type="way", osm_id="2")],
        )
        _append(
            catalog,
            "meta.source_objects",
            [
                _row(
                    "meta.source_objects",
                    object_id="osm-2",
                    source_id="geofabrik_vietnam_snapshot",
                    status="available",
                    retrieved_at=NOW + timedelta(hours=1),
                    first_seen_at=NOW,
                )
            ],
        )
        updated = runtime.plan_dag()
        assert updated["core"]["action"] == "skip"
        assert (
            runtime.execute_enrichment(updated, "hydraulics", orchestrator_run_id="updated")[
                "status"
            ]
            == "skipped"
        )
        assert (
            runtime.execute_enrichment(updated, "osm", orchestrator_run_id="updated")["status"]
            == "succeeded"
        )
        assert len(submissions) == 5
        assert "osm_object_id=osm-2" in submissions[-1].arguments

        _append(
            catalog,
            "meta.source_objects",
            [
                _row(
                    "meta.source_objects",
                    object_id="dem-2",
                    asset_id="dem-tile",
                    source_id="cop_dem_glo30_2024_1",
                    status="available",
                    checksum="b" * 64,
                    object_uri="s3://raw/dem-2.DEM",
                    retrieved_at=NOW + timedelta(hours=2),
                )
            ],
        )
        _append(
            catalog,
            "bronze.raster_coverage",
            [
                _row(
                    "bronze.raster_coverage",
                    object_id="dem-2",
                    band_or_layer="band-1",
                    property="elevation",
                    quality_status="passed",
                    checksum="b" * 64,
                    object_uri="s3://raw/dem-2.DEM",
                    bbox_wgs84=[104, 20, 106, 22],
                )
            ],
        )
        updated = runtime.plan_dag()
        assert updated["core"]["action"] == "skip"
        assert (
            runtime.execute_enrichment(updated, "osm", orchestrator_run_id="new-dem")["status"]
            == "skipped"
        )
        assert (
            runtime.execute_enrichment(updated, "hydraulics", orchestrator_run_id="new-dem")[
                "status"
            ]
            == "succeeded"
        )
        assert len(submissions) == 6
        assert "dem_object_ids=dem-2" in submissions[-1].arguments
