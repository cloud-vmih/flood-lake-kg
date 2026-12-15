import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.gold_road_accessibility.runtime import (
    ACCESS,
    BASIN,
    PROFILE,
    REACHABILITY,
    ROAD,
    SCENARIO,
    TERRAIN,
    RoadScenarioRuntime,
    ScenarioRequest,
)
from flashflood_data.serving.routing.api import RoutingService
from flashflood_data.storage.iceberg_schemas import table_schema


def test_gold_published_scenario_and_read_only_api(tmp_path):
    catalog = SqlCatalog("routing_fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri())
    runtime = RoadScenarioRuntime(SimpleNamespace(project_root=Path.cwd()), catalog=catalog)
    now = datetime(2026, 12, 2, tzinfo=UTC)

    def append(name, *values):
        key = tuple(name.split("."))
        table = runtime.store.ensure_table(key)
        schema = table_schema(key)
        defaults = {}
        for field in schema:
            if field.nullable:
                continue
            if pa.types.is_string(field.type):
                defaults[field.name] = "fixture"
            elif pa.types.is_integer(field.type) or pa.types.is_floating(field.type):
                defaults[field.name] = 1
            elif pa.types.is_boolean(field.type):
                defaults[field.name] = False
            elif pa.types.is_timestamp(field.type):
                defaults[field.name] = now
            elif pa.types.is_binary(field.type):
                from shapely import LineString, to_wkb

                defaults[field.name] = to_wkb(LineString([(104.0, 21.0), (104.01, 21.0)]))
            elif pa.types.is_list(field.type):
                defaults[field.name] = []
        table.append(pa.Table.from_pylist([{**defaults, **row} for row in values], schema=schema))
        return table.current_snapshot().snapshot_id

    def audit(name, outputs, **metadata):
        runtime.meta.record_run({
            "pipeline_run_id": f"fixture-{name}", "job_name": name,
            "started_at": now, "finished_at": now, "published_at": now,
            "status": "succeeded", "retry_count": 0, "config_hash": "fixture",
            "metrics_json": json.dumps({"output_snapshots": outputs, "build_metadata": metadata}),
        })

    road = {"road_version": "rv"}
    edges = [
        {**road, "road_edge_id": "main", "from_node_id": "a", "to_node_id": "b", "length_m": 2000},
        {**road, "road_edge_id": "side", "from_node_id": "a", "to_node_id": "b", "length_m": 2400},
    ]
    audit("silver_road_network", {ROAD: append(ROAD, *edges), BASIN: append(BASIN, road)}, **road)
    terrain = {**road, "terrain_version": "tv"}
    audit("silver_road_edge_terrain", {TERRAIN: append(TERRAIN, *[
        {**terrain, "road_edge_id": e["road_edge_id"], "road_length_m": e["length_m"],
         "forward_uphill_grade_p95_pct": 9 if e["road_edge_id"] == "main" else 2,
         "dem_coverage_fraction": 1, "profile_samples_json": "[[0,310],[1,325]]"} for e in edges
    ])}, **terrain)
    profile = {**terrain, "routing_profile_version": "pv"}
    audit("silver_road_routing_profile", {PROFILE: append(PROFILE, *[
        {**profile, "road_edge_id": e["road_edge_id"], "direction": "forward", "vehicle_profile_id": "car",
         "access_status": "allowed", "base_travel_time_s": 20 if e["road_edge_id"] == "main" else 380}
        for e in edges
    ])}, **profile)
    access = {**road, "access_build_version": "av", "road_edge_id": "main", "snap_status": "snapped"}
    audit("silver_road_access_points", {ACCESS: append(ACCESS,
        {**access, "access_point_id": "origin", "point_type": "settlement", "edge_fraction": 0},
        {**access, "access_point_id": "clinic", "point_type": "facility", "edge_fraction": 1,
         "destination_group": "healthcare"},
    )}, road_version="rv", access_build_version="av")

    plan = runtime.plan(ScenarioRequest(as_of=now, close_edge_ids=("main",)))
    result = runtime.execute(plan, orchestrator_run_id="fixture-run")
    assert result["scenario_id"] == plan["scenario_id"]
    assert SCENARIO in result["snapshots"]
    assert REACHABILITY in result["snapshots"]
    assert runtime.execute(plan, orchestrator_run_id="retry")["status"] == "skipped"
    assert catalog.load_table(("gold", "road_scenario")).scan(
        row_filter=EqualTo("scenario_id", plan["scenario_id"]),
    ).count() == 1
    served = RoutingService(runtime).compare({
        "scenario_id": plan["scenario_id"], "origin": "origin", "destination": "clinic",
    })
    assert served["shortest"]["edge_ids"] == ["main"]
    assert served["shortest"]["comparison_context"] == "baseline"
    assert served["shortest"]["closed_segments"][0]["state"] == "closed_hypothetical"
    assert served["risk_aware"]["edge_ids"] == ["side"]
    assert served["risk_aware"]["terrain"]["profile_samples"] == [[0.0, 310], [2400.0, 325]]
    assert {row["destination_group"]: row["access_status"] for row in served["accessibility"]} == {
        "healthcare": "detour", "shelter": "unknown", "evacuation_verified": "unknown",
    }
    assert served["alternative"] is None
    assert served["alternative_reason"] == "NO_MEASURABLE_IMPROVEMENT"

    open_plan = runtime.plan(ScenarioRequest(as_of=now, risk_factor=0))
    runtime.execute(open_plan, orchestrator_run_id="fixture-open")
    open_routes = RoutingService(runtime).compare({
        "scenario_id": open_plan["scenario_id"], "origin": "origin", "destination": "clinic",
    })
    main, alternative = open_routes["risk_aware"], open_routes["alternative"]
    assert main["terrain"]["steep_length_m"] == 2000
    assert alternative["edge_ids"] == ["side"]
    assert alternative["travel_time_s"] == 380
    assert alternative["delta_travel_time_s"] == 360
    assert alternative["terrain"]["steep_length_m"] == 0
    assert alternative["terrain"]["mountain_fraction_of_covered"] is None
    assert alternative["terrain"]["mountain_unclassified_fraction"] == 1
