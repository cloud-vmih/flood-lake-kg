"""Select Impact inputs against snapshot history, independent of scheduler time."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.pipelines.gold_basin_flood_assessment.models import assessment_scope_id
from flashflood_data.pipelines.gold_impact.inputs import ImpactInputs
from flashflood_data.pipelines.gold_impact.models import ImpactConfig, ImpactRequest
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

TARGET = datetime(2026, 7, 26, 17, tzinfo=UTC)
PUBLISHED = TARGET + timedelta(minutes=20)


def _append(store, name, rows):
    schema = table_schema(tuple(name.split(".")))
    defaults = {}
    for field in schema:
        if field.nullable:
            continue
        if pa.types.is_boolean(field.type):
            defaults[field.name] = True
        elif pa.types.is_timestamp(field.type):
            defaults[field.name] = TARGET
        elif pa.types.is_string(field.type):
            defaults[field.name] = "fixture"
        elif pa.types.is_binary(field.type):
            defaults[field.name] = b"geometry"
        elif pa.types.is_list(field.type):
            defaults[field.name] = []
        else:
            defaults[field.name] = 1
    table = store.ensure_table(tuple(name.split(".")))
    table.append(pa.Table.from_pylist([{**defaults, **row} for row in rows], schema=schema))
    return table.current_snapshot().snapshot_id


def _audit(store, job, run_id, outputs=(), when=PUBLISHED, **metadata):
    recorder = MetaRecorder(store)
    recorder.record_run({
        "pipeline_run_id": run_id, "job_name": job, "config_hash": "fixture",
        "started_at": when, "finished_at": when, "published_at": when,
        "status": "succeeded", "retry_count": 0,
        "metrics_json": json.dumps({"output_snapshots": dict(outputs), **metadata}),
    })
    if outputs:
        recorder.record_snapshot_refs([
            {"pipeline_run_id": run_id, "table_name": name, "iceberg_snapshot_id": snapshot,
             "role": "output", "created_at": when, "quality_status": "passed"}
            for name, snapshot in outputs
        ])


def _request(**overrides):
    return ImpactRequest.model_validate({
        "as_of_time": PUBLISHED + timedelta(minutes=1), **overrides,
    })


@pytest.fixture
def planner(tmp_path):
    catalog = SqlCatalog("test_impact_inputs", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    store = IcebergTableStore(catalog)
    scope = assessment_scope_id("b-v1", ["a", "b"])
    assessment_table = "gold.basin_flood_assessment"
    for set_id, target, full, published, mode in (
        ("latest", TARGET, True, PUBLISHED, "operational"),
        ("late-older-hour", TARGET - timedelta(hours=1), True,
         PUBLISHED + timedelta(seconds=5), "operational"),
        ("partial", TARGET, False, PUBLISHED + timedelta(seconds=15), "operational"),
        ("historical", TARGET - timedelta(days=1), True, PUBLISHED, "retrospective"),
    ):
        snapshot = _append(store, assessment_table, [
            {"assessment_set_id": set_id, "basin_id": basin, "basin_version": "b-v1",
             "target_time": target, "assessment_type": "CURRENT", "window_hours": 3,
             "run_mode": mode, "spatial_scope_id": scope, "as_of_time": target}
            for basin in (["a", "b"] if full else ["a"])
        ])
        _audit(store, "gold_basin_flood_assessment", set_id, [(assessment_table, snapshot)], published,
               build_metadata={"assessment_set_id": set_id, "is_full_scope": full,
                               "target_time": target.isoformat(), "run_mode": mode,
                               "scope_id": scope})

    pins = {"silver.dim_basin": _append(store, "silver.dim_basin", [
        {"basin_id": basin, "basin_version": "b-v1", "hydrobasins_level": 12} for basin in ["a", "b"]
    ])}
    for table in ("dim_road_edge", "road_basin", "river_crossing",
                  "road_edge_travel_profile", "road_access_point"):
        name = f"silver.{table}"
        pins[name] = _append(store, name, [{}])
    graph = {"scope_id": scope, "basin_version": "b-v1", "graph_version": "kg-v1",
             "road_version": "road-v1", "routing_aoi_version": "aoi-v1", "river_version": "river-v1",
             "access_build_version": "access-v1", "routing_profile_version": "profile-v1",
             "status": "READY", "published_at": PUBLISHED.isoformat(),
             "input_snapshot_refs": json.dumps(pins)}
    _audit(store, "kg_graph_sync", "kg-v1", graph_version="kg-v1", input_snapshots=pins)
    road_table = "silver.road_status_evidence"
    snapshot = _append(store, road_table, [{
        "evidence_id": "closure", "road_edge_id": "road-1", "road_version": "road-v1",
        "match_version": "match-v1", "available_at": PUBLISHED, "direction": "forward",
        "valid_from": TARGET, "valid_to": PUBLISHED + timedelta(minutes=7),
        "review_status": "matched", "status": "CLOSED",
    }])
    _audit(store, "road_status_ingest", "road-audit", [(road_table, snapshot)],
           build_metadata={"road_version": "road-v1", "match_version": "match-v1"})
    repository = SimpleNamespace(get=lambda version, ready: graph if version == "kg-v1" else None)
    config = ImpactConfig(freshness_minutes=60)
    return ImpactInputs(catalog, repository, config)


def test_reconcile_chooses_latest_full_target_even_when_older_hours_publish_later(planner):
    first = planner.plan(_request())
    unchanged = planner.plan(_request(as_of_time=PUBLISHED + timedelta(minutes=2)))
    expired = planner.plan(_request(as_of_time=PUBLISHED + timedelta(minutes=7)))

    assert first["assessment_set_ids"] == ["latest"]
    assert first["expected_basin_keys"] == [[TARGET.isoformat(), "a", "b-v1"],
                                             [TARGET.isoformat(), "b", "b-v1"]]
    assert first["evidence_ids"] == ["closure"]
    assert first["freshness_deadline"] == (PUBLISHED + timedelta(minutes=7)).isoformat()
    assert first["release_id"] == unchanged["release_id"]
    assert expired["evidence_ids"] == []
    assert expired["release_id"] != first["release_id"]


def test_explicit_subset_or_future_graph_cannot_publish_full_scope(planner):
    with pytest.raises(ValueError, match="audited.*assessment"):
        planner.plan(_request(assessment_set_id="partial"))
    assert planner.plan(_request(as_of_time=PUBLISHED - timedelta(seconds=1))) is None
    with pytest.raises(ValueError, match="READY.*graph"):
        planner.plan(_request(assessment_set_id="latest", graph_version="unknown"))


def test_retrospective_uses_road_status_time_of_the_historical_slot(planner):
    result = planner.plan(_request(assessment_set_id="historical"))

    assert result["run_mode"] == "retrospective"
    assert result["road_status_time"] == (TARGET - timedelta(days=1)).isoformat()
    assert result["evidence_ids"] == []


def test_impact_pins_audited_windows_from_the_selected_assessment_group(planner):
    store = IcebergTableStore(planner.catalog)
    name = "gold.basin_flood_assessment"
    scope = assessment_scope_id("b-v1", ["a", "b"])
    sets = {"1": "group-hourly", "3": "group-impact", "6": "group-six"}
    snapshot = _append(store, name, [
        {"assessment_set_id": set_id, "basin_id": basin, "basin_version": "b-v1",
         "target_time": TARGET, "assessment_type": "CURRENT", "window_hours": int(hours),
         "run_mode": "operational", "spatial_scope_id": scope, "as_of_time": TARGET,
         "configuration_id": "config"}
        for hours, set_id in (*sets.items(), ("6", "unrelated-six")) for basin in ("a", "b")
    ])
    for hours, set_id in (*sets.items(), ("6", "unrelated-six")):
        _audit(store, "gold_basin_flood_assessment", set_id, [(name, snapshot)],
               PUBLISHED + timedelta(minutes=2 if hours == "6" and set_id == sets["6"] else 0),
               build_metadata={
                   "assessment_set_id": set_id, "is_full_scope": True, "window_hours": int(hours),
                   "target_time": TARGET.isoformat(), "run_mode": "operational", "scope_id": scope,
                   "configuration_id": "config",
                   "assessment_group": {"id": "g", "sets": sets} if set_id in sets.values() else None,
               })

    before = planner.plan(_request(assessment_set_id=sets["3"]))
    after = planner.plan(_request(assessment_set_id=sets["3"], as_of_time=PUBLISHED + timedelta(minutes=3)))
    assert [item["assessment_set_id"] for item in before["assessment_window_refs"]] == [
        sets["1"], sets["3"],
    ]
    assert after["assessment_set_ids"] == before["assessment_set_ids"] == [sets["3"]]
    assert after["pins"][name] == snapshot
    assert [(item["window_hours"], item["assessment_set_id"]) for item in after["assessment_window_refs"]] == [
        (int(hours), set_id) for hours, set_id in sets.items()
    ]
    assert before["release_id"] != after["release_id"]
    cutoff = PUBLISHED + timedelta(minutes=3)
    with_flag_off = ImpactInputs(
        planner.catalog, planner.repository, planner.config.model_copy(update={"publish_assessment_windows": False})
    ).plan(_request(assessment_set_id=sets["3"], as_of_time=cutoff))
    assert "assessment_window_refs" not in with_flag_off
    assert with_flag_off["assessment_set_ids"] == [sets["3"]]


@pytest.mark.parametrize("mode", ["simulation", "operational"])
def test_explicit_regular_request_cannot_use_simulation_assessment_even_with_mixed_tags(planner, mode):
    store = IcebergTableStore(planner.catalog)
    name = "gold.basin_flood_assessment"
    scope = assessment_scope_id("b-v1", ["a", "b"])
    pin = _append(store, name, [
        {"assessment_set_id": "sim-set", "basin_id": basin, "basin_version": "b-v1", "target_time": TARGET,
             "assessment_type": "CURRENT", "window_hours": 3, "run_mode": mode, "simulation_id": "sim-a",
             "spatial_scope_id": scope, "as_of_time": TARGET} for basin in ["a", "b"]
    ])
    _audit(store, "gold_basin_flood_assessment", "sim-set", [(name, pin)], PUBLISHED,
           build_metadata={"assessment_set_id": "sim-set", "is_full_scope": True,
                               "target_time": TARGET.isoformat(), "run_mode": mode, "scope_id": scope})
    with pytest.raises(ValueError, match="audited.*assessment"):
        planner.plan(_request(assessment_set_id="sim-set"))
