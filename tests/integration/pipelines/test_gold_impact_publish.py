"""Validate partial commits and sparse releases against a local Iceberg catalog."""

import json
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from shutil import copyfile

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitStateUnknownException
from pyiceberg.expressions import And, EqualTo
from pyiceberg.table import Table
from shapely.geometry import box

from flashflood_data.pipelines.gold_impact.publish import ImpactPublisher
from flashflood_data.pipelines.study_area.routing import load_routing_aoi, write_routing_aoi
from flashflood_data.shared.gold_impact_tables import (
    BASIN_IMPACT,
    IMPACT_TABLES,
    RELEASE,
    ROAD_IMPACT,
)
from flashflood_data.shared.quality import load_quality_policy
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

ROOT = Path(__file__).resolve().parents[3]
TARGET = "2026-12-07T00:00:00+00:00"


@pytest.fixture
def routing_aoi_version(tmp_path, monkeypatch):
    config = Path("config/pipelines/silver/road_access_points.yaml")
    (tmp_path / config).parent.mkdir(parents=True)
    copyfile(ROOT / config, tmp_path / config)
    monkeypatch.setenv("FLASHFLOOD_PROJECT_ROOT", str(tmp_path))
    return write_routing_aoi(tmp_path / "dataset/harmonized/aoi", box(103.9, 20.9, 104.1, 21.1))


def test_routing_aoi_rejects_invalid_version(tmp_path):
    with pytest.raises(ValueError, match="invalid routing AOI version"):
        load_routing_aoi(tmp_path, version="aoi-v1")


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


def test_manifest_evolves_and_reconciles_the_written_window_refs(tmp_path, monkeypatch):
    catalog, publisher, _, inputs = _inputs(tmp_path)
    inputs["assessment_window_refs"] = [
        {"target_time": TARGET, "window_hours": hours, "assessment_set_id": set_id}
        for hours, set_id in ((1, "set-hourly"), (3, inputs["assessment_set_ids"][0]))
    ]
    legacy_schema = pa.schema([field for field in table_schema(RELEASE) if field.name != "assessment_window_refs"])
    catalog.create_namespace_if_not_exists(("meta",))
    table = catalog.create_table(RELEASE, schema=legacy_schema)
    prior_ids = {field.name: field.field_id for field in table.schema().fields}
    receipt = publisher.commit_impacts(inputs, _outputs(), _coverage())
    append = Table.append

    def lose_response_after_append(table, rows, *args, **kwargs):
        append(table, rows, *args, **kwargs)
        if table.name()[-1] == RELEASE[-1]:
            raise CommitStateUnknownException("lost commit response")

    monkeypatch.setattr(Table, "append", lose_response_after_append)
    manifest = publisher.publish_release(inputs, receipt)
    assert manifest["assessment_window_refs"] == inputs["assessment_window_refs"]
    assert manifest["assessment_set_ids"] == inputs["assessment_set_ids"]
    assert publisher.publish_release(inputs, receipt) == manifest
    table.refresh()
    [row] = table.scan().to_arrow().to_pylist()
    assert json.loads(row["assessment_window_refs"]) == inputs["assessment_window_refs"]
    assert {field.name: field.field_id for field in table.schema().fields if field.name in prior_ids} == prior_ids


@pytest.mark.parametrize(
    ("archived_factor", "main_grade"),
    [(None, 10), (2.0, 10), (0.5, 10), (2.0, 2)],
    ids=["legacy", "archived", "invalid", "detour-without-steepness"],
)
def test_serving_reconstructs_published_road_directions_from_sparse_state(
    tmp_path, archived_factor, main_grade, routing_aoi_version,
):
    from shapely import LineString, to_wkb

    from flashflood_data.serving.routing.release import ReleaseRoadService

    catalog, publisher, store, inputs = _inputs(tmp_path)
    inputs["routing_aoi_version"] = routing_aoi_version
    target = datetime.fromisoformat(TARGET)
    road = ("silver", "dim_road_edge")
    profile = ("silver", "road_edge_travel_profile")
    terrain = ("silver", "road_edge_terrain")
    access = ("silver", "road_access_point")
    evidence = ("silver", "road_status_evidence")
    evidence_name = ".".join(evidence)
    graph_names = ("closed", "clean", "risk", "unknown", "open")
    for name, additions in [
        (road, [{"road_edge_id": edge, "oneway": True, "from_node_id": "a", "to_node_id": "b",
                 "length_m": 1800.0} for edge in graph_names]),
        (profile, [{"road_edge_id": edge, "direction": "forward", "vehicle_profile_id": "car",
                    "routing_profile_version": inputs["routing_profile_version"],
                    "terrain_version": "terrain-v1", "access_status": "allowed",
                    "base_travel_time_s": {"clean": 50, "open": 205 if archived_factor else 410}.get(edge, 100)}
                   for edge in graph_names]),
        (terrain, [{"road_edge_id": edge, "terrain_version": "terrain-v1",
                    "forward_uphill_grade_p95_pct": main_grade if edge == "clean" else 2,
                    "dem_coverage_fraction": 1.0} for edge in graph_names]),
        (access, [
            {"access_point_id": point, "access_build_version": inputs["access_build_version"],
             "point_type": kind, "road_edge_id": "clean", "snap_status": "snapped",
             "edge_fraction": fraction, "is_verified_evacuation_site": kind == "facility"}
            for point, kind, fraction in (("village", "settlement", 0), ("shelter", "facility", 1))
        ]),
        (evidence, [
            {"evidence_id": "archived-report", "road_edge_id": "open", "direction": "forward",
             "status": status, "review_status": "matched", "match_version": match_version,
             "available_at": target - timedelta(minutes=age)}
            for match_version, age, status in (
                ("match-v1", 10, "RESTRICTED"), ("match-v2", 0, "OPEN"),
            )
        ]),
    ]:
        table = IcebergTableStore(catalog).ensure_table(name)
        schema = table_schema(name)
        defaults = {}
        for field in schema:
            if not field.nullable:
                if pa.types.is_timestamp(field.type):
                    defaults[field.name] = target
                elif pa.types.is_list(field.type):
                    defaults[field.name] = []
                elif pa.types.is_binary(field.type):
                    defaults[field.name] = to_wkb(LineString([(104.0, 21.0), (104.01, 21.0)]))
                elif pa.types.is_string(field.type):
                    defaults[field.name] = "fixture"
                elif pa.types.is_boolean(field.type):
                    defaults[field.name] = False
                elif pa.types.is_floating(field.type) or pa.types.is_integer(field.type):
                    defaults[field.name] = 1
        table.append(pa.Table.from_pylist([
            {**defaults, "road_version": inputs["road_version"], **row} for row in additions
        ], schema=schema))
        inputs["input_snapshot_refs"].append({
            "table_name": ".".join(name), "iceberg_snapshot_id": table.current_snapshot().snapshot_id,
            "role": "input",
        })
    outputs = _outputs()
    archived_report = {
        "kind": "iceberg_row", "role": "ROAD_FIELD_STATUS", "table_name": evidence_name,
        "iceberg_snapshot_id": inputs["input_snapshot_refs"][-1]["iceberg_snapshot_id"],
        "entity_id": "archived-report",
    }
    if archived_factor is not None:
        archived_report.update(match_version="match-v1", travel_time_multiplier=archived_factor)
    outputs[".".join(ROAD_IMPACT)] = [{
        "target_time": TARGET, "road_edge_id": edge, "road_version": inputs["road_version"],
        "direction": "forward", "vehicle_profile_id": "car", "field_status": field_status,
        "hazard_flags": flags, "contributing_basin_ids": [],
        "closure_evidence_ids": ["closure-1"] if field_status == "CONFIRMED_CLOSED" else [],
        "reason_codes": [], "evidence_refs": {"refs": [archived_report] if edge == "open" else []},
        "routing_policy_id": "policy-v1",
    } for edge, field_status, flags in [
        ("closed", "CONFIRMED_CLOSED", ["AVOID_BY_POLICY", "UNKNOWN"]),
        ("risk", None, ["AVOID_BY_POLICY"]),
        ("unknown", None, ["UNKNOWN"]),
        ("open", "RESTRICTED", []),
    ]]
    receipt = publisher.commit_impacts(inputs, outputs, {
        "graph_keys": [[TARGET, edge, "forward", "car"] for edge in graph_names],
        "covered_keys": [[TARGET, edge, "forward", "car"] for edge in ("clean", "open", "risk")],
        "coverage_summary": {},
    })

    def read_exceptions(snapshot, release, road_version, instant, vehicle):
        return catalog.load_table(ROAD_IMPACT).scan(snapshot_id=snapshot, row_filter=And(
            EqualTo("release_id", release), EqualTo("road_version", road_version),
            EqualTo("target_time", instant), EqualTo("vehicle_profile_id", vehicle),
        )).to_arrow().to_pylist()

    service = ReleaseRoadService(catalog, store, read_exceptions)
    query = {"release_id": inputs["release_id"], "target_time": TARGET, "vehicle_profile_id": "car"}
    with pytest.raises(ValueError, match="published"):
        service.states(query)
    publisher.publish_release(inputs, receipt)
    # A later snapshot changes the current table. Serving still reads the pinned release.
    catalog.load_table(ROAD_IMPACT).delete(EqualTo("release_id", inputs["release_id"]))
    pages = [service.states({**query, "limit": 2, "offset": offset}) for offset in (0, 2, 4)]
    assert [page["next_offset"] for page in pages] == [2, 4, None]
    assert all(page["total"] == 5 for page in pages)
    assert {
        (row["road_edge_id"], row["direction"]): (row["routing_status"], row["is_routing_excluded"])
        for page in pages for row in page["rows"]
    } == {
        ("clean", "forward"): ("ELIGIBLE", False),
        ("closed", "forward"): ("EXCLUDED_CONFIRMED_CLOSURE", True),
        ("open", "forward"): ("ELIGIBLE", False),
        ("risk", "forward"): ("EXCLUDED_RISK", True),
        ("unknown", "forward"): ("EXCLUDED_UNKNOWN", True),
    }
    # A later terrain snapshot lacks all reviewed grades. Use the release pin.
    catalog.load_table(terrain).delete(EqualTo("terrain_version", "terrain-v1"))
    assert [(row["access_point_id"], row["point_type"]) for row in service.points(query)] == [
        ("shelter", "facility"), ("village", "settlement"),
    ]
    comparison = {**query, "origin": "village", "destination": "shelter"}
    if archived_factor == 0.5:
        with pytest.raises(ValueError, match="travel-time multiplier"):
            service.compare(comparison)
        return
    routes = service.compare(comparison)
    assert routes["risk_aware"]["edge_ids"] == ["clean"]
    if main_grade < 8:
        assert routes["alternative"] is None
        assert routes["alternative_reason"] == "NO_MEASURABLE_IMPROVEMENT"
        backup = routes["detour"]
    else:
        assert routes["detour"] is None
        backup = routes["alternative"]
        assert backup["delta_travel_time_s"] == 360
    assert backup["edge_ids"] == ["open"]
    assert backup["travel_time_s"] == 410
    assert backup["terrain"]["steep_length_m"] == 0
    assert backup["reported_segments"][0]["state"] == "RESTRICTED"
    store.objects[receipt["coverage_ref"].removeprefix("s3://")] = b"corrupt"
    with pytest.raises(RuntimeError, match="coverage"):
        ReleaseRoadService(catalog, store, read_exceptions).states(query)
