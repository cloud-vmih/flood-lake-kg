"""Exercise audited input selection and publication with a local Iceberg catalog."""

from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from shutil import copytree

import pyarrow as pa
import pytest
import yaml
from pyiceberg.catalog.sql import SqlCatalog
from shapely.geometry import LineString, Point, box

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.road_status_ingest.runtime import RoadStatusRuntime
from flashflood_data.pipelines.silver_road_access_points.reader import latest_audited_build
from flashflood_data.pipelines.silver_road_access_points.runtime import (
    AccessRuntime,
    quality_record,
)
from flashflood_data.pipelines.study_area.routing import write_routing_aoi
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).parents[3]
NOW = datetime(2026, 12, 3, 12, tzinfo=UTC)


class _Objects:
    def __init__(self) -> None:
        self.data = {}

    def exists(self, key):
        return key in self.data

    def size(self, key):
        return len(self.read(key))

    def sha256(self, key):
        return sha256(self.read(key)).hexdigest()

    def read(self, key):
        return self.data[key]

    def upload(self, local_path, key, metadata):
        self.data[key] = local_path.read_bytes()

    def copy(self, source, destination):
        self.data[destination] = self.data[source]

    def delete(self, key):
        self.data.pop(key, None)


def _append(tables, table_name, rows):
    name = tuple(table_name.split("."))
    table = tables.ensure_table(name)
    table.append(pa.Table.from_pylist(rows, schema=table_schema(name)))
    table.refresh()
    return table.current_snapshot().snapshot_id


def _audit(tables, job, osm_snap, outputs, metadata):
    audit = SparkAudit(MetaRecorder(tables))
    request = SparkAuditRequest(
        pipeline_run_id=f"{job}-fixture", orchestrator_run_id="fixture", job_name=job,
        build_signature="fixture", config_hash="fixture", policy_id="fixture", algorithm_version="fixture",
        input_snapshots=(PinnedSnapshot("bronze.osm_feature_raw", osm_snap),),
        required_outputs=tuple(outputs), started_at=NOW, input_object_ids=("osm",),
        build_metadata=metadata,
    )
    audit.finalize_success(
        request, tuple(PublishedSnapshot(name, snap, 1, 1) for name, snap in outputs.items()),
        quality_rows=(quality_record(
            catalog=tables.catalog.name, run_id=request.pipeline_run_id, table_name=next(iter(outputs)),
            rule_id="fixture", observed=True, failed=0, now=NOW, snapshot_id=next(iter(outputs.values())),
        ),),
    )


@pytest.fixture
def lakehouse(tmp_path):
    catalog = SqlCatalog(
        "routing_fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "warehouse").as_uri(),
    )
    tables = IcebergTableStore(catalog)
    paths = ProjectPaths.discover(tmp_path)
    copytree(ROOT / "config", tmp_path / "config")
    access_config_path = tmp_path / "config/pipelines/silver/road_access_points.yaml"
    access_config = yaml.safe_load(access_config_path.read_text())
    access_config["supplemental_points_path"] = None
    access_config_path.write_text(yaml.safe_dump(access_config))
    scope_version = write_routing_aoi(paths.harmonized / "aoi", box(103.98, 20.97, 104.02, 21.03))
    road_line = LineString([(104, 21), (104.01, 21)])
    osm_rows = [
        {
            "object_id": "osm", "osm_type": "way", "osm_id": "20", "geometry_wkb": road_line.wkb,
            "crs": "EPSG:4326", "tags_json": '{"highway":"residential","ref":"R1"}',
            "ingest_run_id": "osm-fixture", "parser_version": "osm-v3", "quality_status": "passed",
        },
        {
            "object_id": "osm", "osm_type": "node", "osm_id": "21",
            "geometry_wkb": Point(104.003, 21.0001).wkb, "crs": "EPSG:4326",
            "tags_json": '{"place":"village","name":"Village"}',
            "ingest_run_id": "osm-fixture", "parser_version": "osm-v3", "quality_status": "passed",
        },
    ]
    osm_snap = _append(tables, "bronze.osm_feature_raw", osm_rows)
    edges = _append(tables, "silver.dim_road_edge", [{
        "road_edge_id": "road-edge", "road_version": "road-v1",
        "from_node_id": "road-node", "to_node_id": "road-destination", "osm_way_id": 20,
        "geometry_wkb": road_line.wkb, "crs": "EPSG:4326", "length_m": 1040.0, "oneway": True,
        "highway_class": "residential", "source_object_id": "osm",
    }])
    nodes = _append(tables, "silver.dim_road_node", [{
        "road_node_id": "road-node", "road_version": "road-v1", "geometry_wkb": Point(104, 21).wkb,
        "crs": "EPSG:4326", "node_type": "endpoint", "source_object_id": "osm",
    }])
    _audit(
        tables, "silver_road_network", osm_snap, {"silver.dim_road_edge": edges, "silver.dim_road_node": nodes},
        {"road_version": "road-v1", "routing_aoi_version": scope_version, "basin_version": "basin-v1"},
    )
    facilities = _append(tables, "silver.dim_facility", [{
        "facility_id": "shelter", "facility_version": "facility-v1", "facility_type": "shelter",
        "name": "Shelter", "geometry_wkb": Point(104.009, 21.0001).wkb, "crs": "EPSG:4326",
        "source_object_id": "osm", "valid_from": NOW, "is_current": True,
    }])
    _audit(tables, "silver_facilities", osm_snap, {"silver.dim_facility": facilities}, {})
    return paths, catalog, _Objects()


def test_access_publish_reuses_success_and_preserves_source_provenance(lakehouse):
    paths, catalog, objects = lakehouse
    runtime = AccessRuntime(paths, catalog, objects)
    plan = runtime.plan()
    stage = runtime.snap(plan)
    first = runtime.publish(plan, stage, orchestrator_run_id="access-1")
    second = runtime.publish(plan, runtime.snap(plan), orchestrator_run_id="access-2")
    output = catalog.load_table(("silver", "road_access_point")).scan(
        snapshot_id=first["snapshot_id"],
    ).to_arrow().to_pylist()

    assert second["status"] == "skipped"
    assert first["coverage"]["settlement"]["snap_rate"] == 1
    assert {row["name"] for row in output} == {"Village", "Shelter"}
    assert {row["road_edge_id"] for row in output} == {"road-edge"}
    assert all(not row["is_verified_evacuation_site"] for row in output)


def test_road_status_retries_keep_first_receipt_and_publish_directional_evidence(lakehouse):
    paths, catalog, objects = lakehouse
    payload = (
        b"report_id,road_ref,status,direction,valid_from\n"
        b"notice-1,R1,CLOSED,forward,2026-12-03T00:00:00Z\n"
    )
    objects.data["staging/road-status/inbox/notice.csv"] = payload
    runtime = RoadStatusRuntime(paths, catalog, objects, "raw")
    landed = runtime.land("run-1", uri="s3://staging/road-status/inbox/notice.csv", checksum=sha256(payload).hexdigest())
    bronze = runtime.parse(landed)
    _, _, bronze_pins = latest_audited_build(catalog, "road_status_bronze", {("bronze.road_status_raw", "output")})
    assert bronze_pins[("bronze.road_status_raw", "output")].snapshot_id == bronze["raw_snapshot_id"]
    first = runtime.publish(bronze, run_id="run-1", road_version=None)
    objects.data["staging/road-status/inbox/resend.csv"] = payload
    repeated = runtime.land(
        "run-2", uri="s3://staging/road-status/inbox/resend.csv", checksum=sha256(payload).hexdigest(),
    )
    second = runtime.publish(runtime.parse(repeated), run_id="run-2", road_version=None)
    raw, = catalog.load_table(("bronze", "road_status_raw")).scan().to_arrow().to_pylist()
    row, = catalog.load_table(("silver", "road_status_evidence")).scan().to_arrow().to_pylist()

    assert repeated["object_id"] == landed["object_id"]
    assert second["emit"] is False
    assert row["available_at"] == raw["available_at"]
    assert row["direction"] == "forward"
    assert row["road_edge_id"] == "road-edge"
    assert row["review_status"] == "matched"
    assert first["emit"] is True
    assert objects.data[row["source_object_uri"].removeprefix("s3://")] == payload


def test_dashboard_outbox_lands_once_and_matches_pinned_edge(lakehouse, monkeypatch):
    paths, catalog, objects = lakehouse
    outbox = paths.root / "dashboard-operations" / "road-outbox"
    outbox.mkdir(parents=True)
    monkeypatch.setenv("DASHBOARD_OPERATIONS_DIR", str(outbox.parent))
    report_id = "a" * 64
    payload = (
        b"report_id,road_edge_id,road_version,status,direction,valid_from,valid_to,verified_by\n"
        + f"{report_id},road-edge,road-v1,CLOSED,forward,2026-12-03T00:00:00Z,2026-12-04T00:00:00Z,reviewer\n".encode()
    )
    (outbox / (report_id + ".csv")).write_bytes(payload)
    checksum = sha256(payload).hexdigest()
    runtime = RoadStatusRuntime(paths, catalog, objects, "raw")
    with pytest.raises(ValueError, match="checksum mismatch"):
        runtime.land_dashboard("bad", report_id=report_id, checksum="0" * 64, road_version="road-v1")
    with pytest.raises(ValueError, match="approved report"):
        runtime.land_dashboard("bad", report_id=report_id, checksum=checksum, road_version="other")
    landed = runtime.land_dashboard("dashboard-1", report_id=report_id, checksum=checksum, road_version="road-v1")
    first = runtime.publish(runtime.parse(landed), run_id="dashboard-1", road_version="road-v1")
    repeated = runtime.land_dashboard("dashboard-2", report_id=report_id, checksum=checksum, road_version="road-v1")
    second = runtime.publish(runtime.parse(repeated), run_id="dashboard-2", road_version="road-v1")

    assert repeated["object_id"] == landed["object_id"]
    assert first["emit"] is True and second["emit"] is False
    row, = catalog.load_table(("silver", "road_status_evidence")).scan().to_arrow().to_pylist()
    assert (row["road_edge_id"], row["road_version"], row["review_status"], row["direction"]) == (
        "road-edge", "road-v1", "matched", "forward",
    )
    assert objects.data[row["source_object_uri"].removeprefix("s3://")] == payload
