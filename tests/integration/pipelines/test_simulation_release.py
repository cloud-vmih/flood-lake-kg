"""Check session-scoped Gold publication using a temporary Iceberg warehouse."""

from tests.integration.pipelines.test_gold_impact_publish import _coverage, _inputs, _outputs


def test_generation_and_retry_are_local_to_the_simulation(tmp_path):
    from flashflood_data.live.threshold_policy import read_reference

    _, publisher, _, inputs = _inputs(tmp_path)
    approved = read_reference()
    basins = sorted(approved["thresholds"])
    version = approved["basin_version"]
    inputs.update(scope_id=approved["scope_id"], basin_version=version,
                  expected_basin_keys=[[inputs["target_times"][0], basin, version] for basin in basins])
    outputs = _outputs()
    template, = outputs["gold.basin_impact"]
    outputs["gold.basin_impact"] = [dict(template, basin_id=basin, basin_version=version)
                                    for basin in basins]
    for token, session, generation in (("1", "a", 1), ("2", "b", 1), ("3", "a", 2)):
        simulation = "sim-" + session * 32
        plan = dict(inputs, simulation_id=simulation, run_mode="simulation",
                    revision=token*64, sequence=1, release_id="risk-release-"+token*64,
                    fact_digest=token*64, assessment_set_ids=["assessment-set-" + token*64])
        receipt = publisher.commit_impacts(plan, outputs, _coverage())
        manifest = publisher.publish_release(plan, receipt)
        assert manifest["generation"] == generation
        assert publisher.publish_release(plan, receipt) == manifest
        assert publisher.get_release(plan["release_id"]) is None
        assert publisher.get_release(plan["release_id"], simulation_id=simulation) == manifest


def test_dispatch_receipt_recovers_after_commit_and_binds_exact_frame(tmp_path, monkeypatch):
    import json
    from pathlib import Path
    from types import SimpleNamespace

    import pytest
    from pyiceberg.catalog.sql import SqlCatalog

    from flashflood_data.live import simulation
    from flashflood_data.live.simulation_dispatch import queue_impact
    from flashflood_data.live.simulation_worker import frame_event, process_frame
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import SimulationFrameRequest
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import publish_simulation
    from flashflood_data.pipelines.gold_impact.models import SimulationImpactRequest
    from flashflood_data.pipelines.gold_impact.simulation import verify_assessment
    from flashflood_data.shared.quality import load_quality_policy
    from tests.integration.pipelines.test_gold_impact_publish import MemoryObjectStore
    from tests.unit.live.test_simulation import pins, spec

    redis = pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)
    monkeypatch.setattr(simulation, "load_pins", lambda scenario: pins())
    catalog = SqlCatalog("demo", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    policy = load_quality_policy(Path("config/quality/gold_basin_flood_assessment.yaml"))
    runtime = SimpleNamespace(root=Path("."), catalog=catalog, store=MemoryObjectStore(), policy=policy)
    sessions = []
    for _ in range(2):
        sid = simulation.create_session(redis, spec())["simulation_id"]
        session = simulation.read_session(redis, sid)
        for seq in [1, 2]:
            frame = process_frame(session, frame_event(session, seq), redis)
        request = SimulationFrameRequest(run_mode="simulation", simulation_id=sid,
                                         sequence=2, revision=frame["revision"])
        with pytest.raises(ValueError, match="selected"):
            publish_simulation(runtime, redis, request, "unsolicited")
        queue_impact(redis, sid, 2)
        receipt = publish_simulation(runtime, redis, request, "first")
        key = request.receipt_key("assessment")
        redis.delete(key)
        assert publish_simulation(runtime, redis, request, "retry") == receipt
        assert json.loads(redis.get(key)) == receipt
        assert 0 < redis.ttl(key) <= 86400
        impact = SimulationImpactRequest(**request.model_dump(), **receipt)
        verify_assessment(redis, impact)
        with pytest.raises(ValueError):
            verify_assessment(redis, impact.model_copy(update={"graph_version": "other"}))
        sessions.append(receipt["assessment_set_id"])
    assert len(set(sessions)) == 2
    rows = catalog.load_table(("gold", "basin_flood_assessment")).scan().to_arrow().to_pylist()
    assert len(rows) == 358
    assert all(row["supersedes_id"] is None for row in rows)
    assert len(runtime.store.objects) == 2


def test_end_to_end_impact_through_audited_kg(tmp_path, monkeypatch):
    import json
    from datetime import datetime, timedelta
    from pathlib import Path
    from types import SimpleNamespace

    import pytest
    from pyiceberg.catalog.sql import SqlCatalog
    from shapely import box, to_wkb

    from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation
    from flashflood_data.pipelines.gold_impact.inputs import ImpactInputs
    from flashflood_data.pipelines.gold_impact.models import (
        SimulationImpactRequest,
        load_impact_config,
    )
    from flashflood_data.pipelines.gold_impact.publish import ImpactPublisher
    from flashflood_data.pipelines.gold_impact.runtime import ImpactRuntime
    from flashflood_data.shared.quality import load_quality_policy
    from flashflood_data.storage.iceberg_tables import IcebergTableStore
    from tests.integration.pipelines.test_gold_impact_inputs import _append, _audit
    from tests.integration.pipelines.test_gold_impact_publish import MemoryObjectStore
    from tests.unit.live.test_simulation import BASIN, DOWNSTREAM
    from tests.unit.pipelines.gold_basin_flood_assessment.test_simulation import demo_frame

    catalog = SqlCatalog("demo", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    tables = IcebergTableStore(catalog)
    frame = demo_frame()
    plan, rows = plan_simulation(frame)
    policy = load_quality_policy(Path("config/quality/gold_basin_flood_assessment.yaml"))
    result = AssessmentPublisher(catalog, policy).publish(plan, rows, orchestrator_run_id="assessment")
    request = SimulationImpactRequest(**plan["request"], assessment_set_id=result["sets"][0]["assessment_set_id"])
    instant = datetime.fromisoformat(frame["as_of_time"]) - timedelta(minutes=1)
    kg = frame["graph_version"]
    version = frame["basin_version"]
    pins = {
        "silver.dim_basin": _append(tables, "silver.dim_basin", [
            {"basin_id": basin, "basin_version": version, "hydrobasins_level": 12,
             "crs": "EPSG:4326", "geometry_wkb": to_wkb(box(0, 0, 1, 1))}
            for basin in frame["basin_ids"]
        ]),
        "silver.road_basin": _append(tables, "silver.road_basin", [{}]),
        "silver.river_crossing": _append(tables, "silver.river_crossing", [{}]),
        "silver.dim_road_edge": _append(tables, "silver.dim_road_edge", [{
            "road_version": "roads", "road_edge_id": "edge", "from_node_id": "a",
            "to_node_id": "b", "length_m": 50.0, "oneway": True,
        }]),
        "silver.road_edge_travel_profile": _append(tables, "silver.road_edge_travel_profile", [{
            "road_version": "roads", "road_edge_id": "edge", "routing_profile_version": "drive",
            "direction": "forward", "access_status": "allowed", "vehicle_profile_id": "car",
            "base_travel_time_s": 5.0,
        }]),
        "silver.road_access_point": _append(tables, "silver.road_access_point", [{
            "road_version": "roads", "access_build_version": "access", "access_point_id": point,
            "point_type": kind, "road_edge_id": "edge", "snap_status": "snapped",
            "edge_fraction": fraction, "destination_group": "healthcare",
        } for point, kind, fraction in [("A", "settlement", 0.0), ("B", "facility", 1.0)]]),
    }
    graph = {"scope_id": frame["scope_id"], "basin_version": version, "graph_version": kg,
             "road_version": "roads", "routing_aoi_version": "aoi", "river_version": "river",
             "access_build_version": "access", "routing_profile_version": "drive",
             "status": "READY", "published_at": instant.isoformat(), "coverage_summary": "{}",
             "input_snapshot_refs": json.dumps(pins)}
    _audit(tables, "kg_graph_sync", kg, when=instant, graph_version=kg, input_snapshots=pins)

    def downstream(graph_version, ids, hops):
        assert (graph_version, ids, hops) == (kg, [BASIN], 1)
        return [{"source_basin_id": BASIN, "basin_id": DOWNSTREAM, "entity": {"node_id": "B"},
                 "path": [{"predicate": "FLOWS_TO", "edge_id": "ab"}]}]

    repository = SimpleNamespace(
        get=lambda version, ready: graph if version == kg else None,
        related_entities=lambda version, ids: [], downstream_entities=downstream,
        road_context=lambda version, ids, road_version: [{
            "road": {"road_edge_id": "edge", "has_uncovered_length": False,
                     "measured_length_m": 50.0, "uncovered_length_m": 0.0},
            "basin_refs": [{"basin_id": BASIN, "edge_id": "A"}, {"basin_id": DOWNSTREAM, "edge_id": "B"}],
        }],
    )
    config = load_impact_config(Path("."))
    objects = MemoryObjectStore()
    objects.download = lambda key, path: path.write_bytes(objects.read(key))
    publisher = ImpactPublisher(catalog, objects, load_quality_policy(Path("config/quality/gold_impact.yaml")))
    runtime = ImpactRuntime(ImpactInputs(catalog, repository, config), publisher, objects, config)
    for change in [{"graph_version": "wrong"}, {"revision": "b"*64}, {"simulation_id": "sim-"+"b"*32}]:
        with pytest.raises(ValueError):
            runtime.plan(request.model_copy(update=change), skip_published=False)
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "true")
    monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "true")
    reference = runtime.plan(request, skip_published=False)
    with monkeypatch.context() as disabled:
        disabled.setenv("LIVE_SIMULATION_GOLD_ENABLED", "false")
        with pytest.raises(ValueError, match="disabled"):
            runtime.compute(reference)
    computed = runtime.compute(reference)
    committed = runtime.commit(computed, orchestrator_run_id="impact")
    manifest = runtime.publish(committed)
    assert manifest["simulation_id"] == request.simulation_id and manifest["generation"] == 1
    assert [ref["row_count"] for ref in manifest["output_snapshot_refs"]] == [179, 1, 3]
    assert runtime.publish(committed) == manifest
    rows = catalog.load_table(("gold", "basin_impact")).scan().to_arrow().to_pylist()
    statuses = {row["basin_id"]: row["impact_status"] for row in rows}
    assert statuses[BASIN] == "POTENTIAL_EXPOSURE"
    assert statuses[DOWNSTREAM] == "REVIEW_DOWNSTREAM"
    assert list(statuses.values()).count("NOT_FLAGGED") == 177
    road, = catalog.load_table(("gold", "road_segment_impact")).scan().to_arrow().to_pylist()
    assert "AVOID_BY_POLICY" in road["hazard_flags"]


def test_partial_scope_must_never_create_a_simulation_release(tmp_path):
    import pytest

    _, publisher, _, inputs = _inputs(tmp_path)
    plan = dict(inputs, run_mode="simulation", simulation_id="sim-" + "a" * 32,
                sequence=1, revision="f" * 64, assessment_set_ids=["assessment-set-" + "e" * 64])
    with pytest.raises(ValueError, match="full scope"):
        publisher.commit_impacts(plan, _outputs(), _coverage())
