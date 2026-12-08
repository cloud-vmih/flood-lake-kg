"""Validate partial commits and sparse releases against a local Iceberg catalog."""

from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.pipelines.gold_impact.publish import ImpactPublisher
from flashflood_data.shared.gold_impact_tables import (
    BASIN_IMPACT,
    IMPACT_TABLES,
    RELEASE,
    ROAD_IMPACT,
)
from flashflood_data.shared.quality import load_quality_policy
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).resolve().parents[3]
TARGET = "2026-12-07T00:00:00+00:00"


class MemoryObjectStore:
    def __init__(self):
        self.objects = {}

    def upload(self, local_path, key, metadata):
        self.objects[key] = local_path.read_bytes()

    def size(self, key):
        return len(self.objects[key])

    def sha256(self, key):
        return sha256(self.objects[key]).hexdigest()

    def exists(self, key):
        return key in self.objects

    def copy(self, source, destination):
        self.objects[destination] = self.objects[source]

    def delete(self, key):
        del self.objects[key]

    def read(self, key):
        return self.objects[key]


def _inputs(tmp_path):
    catalog = SqlCatalog("impact", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri())
    name = ("gold", "basin_flood_assessment")
    table = IcebergTableStore(catalog).ensure_table(name)
    table.append(pa.Table.from_pylist([], schema=table.schema().as_arrow()))
    snapshot_id = table.current_snapshot().snapshot_id
    inputs = {
        "release_id": "risk-release-" + "a" * 64,
        "fact_digest": "a" * 64,
        "scope_id": "scope-a", "run_mode": "retrospective", "product_view": "CURRENT",
        "target_times": [TARGET], "as_of_time": TARGET, "road_status_time": TARGET,
        "freshness_deadline": "2026-12-08T00:00:00+00:00",
        "assessment_set_ids": ["set-a"],
        "basin_version": "basin-v1", "graph_version": "graph-v1", "road_version": "road-v1",
        "routing_aoi_version": "aoi-v1", "routing_profile_version": "profile-v1",
        "access_build_version": "access-v1", "routing_policy_id": "policy-v1",
        "input_snapshot_refs": [
            {"table_name": ".".join(name), "iceberg_snapshot_id": snapshot_id, "role": "assessment"},
        ],
        "expected_basin_keys": [[TARGET, "1", "basin-v1"]],
    }
    object_store = MemoryObjectStore()
    policy = load_quality_policy(ROOT / "config/quality/gold_impact.yaml")
    publisher = ImpactPublisher(catalog, object_store, policy)
    return catalog, publisher, object_store, inputs


def _outputs():
    rows = {".".join(table): [] for table in IMPACT_TABLES}
    rows[".".join(BASIN_IMPACT)].append({
        "target_time": TARGET, "basin_id": "1", "basin_version": "basin-v1",
        "assessment_id": "assessment-a", "impact_status": "NOT_FLAGGED", "facility_count": 0,
        "coverage_summary": {}, "method_version": "v1", "reason_codes": [],
        "evidence_refs": {"schema_version": "impact-evidence-v1", "refs": []},
    })
    return rows


def _coverage():
    key = [TARGET, "road-a", "forward", "car"]
    return {"covered_keys": [key], "graph_keys": [key], "coverage_summary": {}}


def test_partial_publish_retries_and_returns_same_manifest(tmp_path, monkeypatch):
    catalog, publisher, object_store, inputs = _inputs(tmp_path)
    commit_table = publisher._commit_output

    def fail_second_table(table_id, *args, **kwargs):
        if table_id == ROAD_IMPACT:
            raise RuntimeError("simulated output failure")
        return commit_table(table_id, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(publisher, "_commit_output", fail_second_table)
        with pytest.raises(RuntimeError, match="output failure"):
            publisher.commit_impacts(inputs, _outputs(), _coverage())

    assert publisher.get_release(inputs["release_id"]) is None
    first_snapshot = catalog.load_table(BASIN_IMPACT).current_snapshot().snapshot_id
    receipt = publisher.commit_impacts(inputs, _outputs(), _coverage())
    assert publisher.get_release(inputs["release_id"]) is None
    assert catalog.load_table(BASIN_IMPACT).current_snapshot().snapshot_id == first_snapshot
    manifest = publisher.publish_release(inputs, receipt)
    assert manifest["status"] == "PUBLISHED"
    assert manifest["generation"] == 1
    assert [ref["row_count"] for ref in manifest["output_snapshot_refs"]] == [1, 0, 0]
    coverage_key = manifest["coverage_ref"].removeprefix("s3://")
    assert sha256(object_store.read(coverage_key)).hexdigest() == manifest["coverage_sha256"]
    assert publisher.publish_release(inputs, receipt) == manifest
    assert catalog.load_table(RELEASE).scan().count() == 1
    assert catalog.load_table(BASIN_IMPACT).scan().count() == 1


def test_release_rejects_incomplete_road_coverage_partition(tmp_path):
    _, publisher, _, inputs = _inputs(tmp_path)
    coverage = {**_coverage(), "covered_keys": []}

    with pytest.raises(ValueError, match="coverage"):
        publisher.commit_impacts(inputs, _outputs(), coverage)
    assert publisher.get_release(inputs["release_id"]) is None


def test_retry_after_successful_audit_recovers_manifest_and_generation(tmp_path, monkeypatch):
    catalog, publisher, _, inputs = _inputs(tmp_path)
    receipt = publisher.commit_impacts(inputs, _outputs(), _coverage())

    def fail_manifest(*args):
        raise RuntimeError("simulated manifest failure")

    with monkeypatch.context() as patch:
        patch.setattr(publisher, "_append_manifest", fail_manifest)
        with pytest.raises(RuntimeError, match="manifest failure"):
            publisher.publish_release(inputs, receipt)

    assert publisher.get_release(inputs["release_id"]) is None
    audit_table = catalog.load_table(("meta", "pipeline_runs"))
    prior_audit = audit_table.current_snapshot().snapshot_id
    assert publisher.publish_release(inputs, receipt)["generation"] == 1
    audit_table.refresh()
    assert audit_table.current_snapshot().snapshot_id == prior_audit
    later = {**inputs, "release_id": "risk-release-" + "b" * 64, "fact_digest": "b" * 64}
    other = publisher.commit_impacts(later, _outputs(), _coverage())
    assert publisher.publish_release(later, other)["generation"] == 2


def test_release_checks_coverage_artifact_before_publication(tmp_path):
    _, publisher, store, inputs = _inputs(tmp_path)
    receipt = publisher.commit_impacts(inputs, _outputs(), _coverage())
    key = receipt["coverage_ref"].removeprefix("s3://")
    store.objects[key] = b'{"covered_keys":[]}'

    with pytest.raises(ValueError, match="coverage checksum"):
        publisher.publish_release(inputs, receipt)
    assert publisher.get_release(inputs["release_id"]) is None
