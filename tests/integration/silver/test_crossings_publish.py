"""Recover the Crossing audit from a committed receipt using a local Iceberg catalog."""

import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from shapely.geometry import Point

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.models import (
    INPUTS,
    OSM_INPUT,
    OUTPUT,
    CrossingInputBundle,
)
from flashflood_data.pipelines.silver_crossings.pipeline import CONFIG_PATH, plan_crossings_build
from flashflood_data.pipelines.silver_crossings.runtime import CrossingsRuntime
from flashflood_data.pipelines.silver_crossings.staging import QUARANTINE, receipt_uri
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).parents[3]


def test_retry_finishes_metadata_from_committed_publish_receipt(tmp_path, monkeypatch):
    catalog = SqlCatalog(
        "fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "warehouse").as_uri()
    )
    for namespace in ("meta", "silver", "quarantine"):
        catalog.create_namespace(namespace)
    tables = IcebergTableStore(catalog)
    tables.ensure_table(("meta", "pipeline_runs"))
    table = tables.ensure_table(tuple(OUTPUT.split(".")))
    now = datetime.now(UTC)
    config = load_crossings_config(ROOT / CONFIG_PATH)
    policy = load_quality_policy(ROOT / config.quality_policy_path)
    plan = plan_crossings_build(
        CrossingInputBundle(
            snapshots=tuple(
                PinnedSnapshot(name, index) for index, name in enumerate((*INPUTS, OSM_INPUT), 1)
            ),
            road_version="road-input",
            river_version="river-input",
            basin_version="basin-input",
            road_run_id="road-run",
            river_run_id="river-run",
        ),
        config,
        policy.policy_id,
        "a" * 64,
    )
    table.append(
        pa.Table.from_pylist(
            [
                {
                    "crossing_id": "crossing-1",
                    "road_edge_id": "edge-1",
                    "road_version": "road-input",
                    "river_reach_id": None,
                    "river_version": "river-input",
                    "crossing_type": "bridge",
                    "geometry_wkb": Point(105, 21).wkb,
                    "crs": "EPSG:4326",
                    "deck_height_m": None,
                    "geometry_processing_version": plan.geometry_processing_version,
                    "quality_status": "passed",
                    "waterway_osm_id": "123",
                    "waterway_object_id": "osm-fixture",
                }
            ],
            schema=table_schema(tuple(OUTPUT.split("."))),
        )
    )
    committed = table.current_snapshot().snapshot_id
    uri = receipt_uri(plan, "publish")
    evidence = quality_rows(
        (
            QualityFinding(
                rule_id="crossing_point_geometry",
                rule_version="v1",
                severity="reject",
                status="passed",
                scope_key=OUTPUT,
                observed_value=0,
            ),
        ),
        pipeline_run_id=plan.pipeline_run_id,
        dataset_id=OUTPUT,
        checked_at=now,
    )
    receipt = {
        "application_id": uri.split("/")[-2],
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "input_snapshots": [asdict(pin) for pin in plan.bundle.snapshots],
        "stage": "publish",
        "status": "succeeded",
        "outcome": "published",
        "datasets": {},
        "outputs": [asdict(PublishedSnapshot(OUTPUT, committed, 1, 1))],
        "quality_rows": [{**row, "checked_at": now.isoformat()} for row in evidence],
        "metrics": {"crossing_rows": 1, "rejected_rows": 0},
    }
    objects = {manifest_key(uri): json.dumps(receipt)}
    store = Mock(exists=objects.__contains__, read=objects.__getitem__)
    gateway = Mock()
    registry = tuple(
        row
        for row in load_dataset_registry(
            ROOT / "config/shared/metadata.yaml", catalog_name="fixture"
        )
        if row["dataset_id"] in {f"fixture.{OUTPUT}", f"fixture.{QUARANTINE}"}
    )
    crossing_registry = next(row for row in registry if row["dataset_id"] == f"fixture.{OUTPUT}")
    legacy_registry = {
        **crossing_registry,
        "contract_version": "v1",
        "description": "Point intersections of versioned road edges and river reaches with crossing evidence",
        "quality_policy_id": "silver_river_crossings-v1",
    }
    MetaRecorder(tables).register_dataset(legacy_registry)
    runtime = CrossingsRuntime(
        catalog, store, gateway, config, policy, plan.config_hash, registry, tmp_path
    )
    # Validation staging can be removed after commit, even if the audit still needs repair.
    dependency = {"stage": "validate", "uri": receipt_uri(plan, "validate"), "checksum": "b" * 64}
    with monkeypatch.context() as injected:
        injected.setattr(
            SparkAudit, "finalize_success", Mock(side_effect=OSError("audit unavailable"))
        )
        with pytest.raises(OSError, match="audit unavailable"):
            runtime.execute(plan, "publish", (dependency,), orchestrator_run_id="manual__failed")

    result = runtime.execute(plan, "publish", (dependency,), orchestrator_run_id="manual__retry")
    assert result["outcome"] == "published"
    assert runtime.execute(plan, "publish", (dependency,))["status"] == "skipped"
    gateway.submit.assert_not_called()
    assert table.refresh().current_snapshot().snapshot_id == committed
    assert len(table.scan().to_arrow()) == 1
    [run] = catalog.load_table(("meta", "pipeline_runs")).scan().to_arrow().to_pylist()
    assert (run["status"], run["orchestrator_run_id"], run["output_row_count"]) == (
        "succeeded",
        "manual__retry",
        1,
    )
    assert len(catalog.load_table(("meta", "lineage_edges")).scan().to_arrow()) == len(INPUTS) + 1
    for version, expected in (("v1", legacy_registry), ("v2", crossing_registry)):
        assert tables.get_meta_row(
            ("meta", "dataset_registry"),
            {"dataset_id": f"fixture.{OUTPUT}", "contract_version": version},
        ) == expected
