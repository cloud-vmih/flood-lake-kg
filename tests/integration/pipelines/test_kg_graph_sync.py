import os
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from shapely.geometry import LineString, box

from flashflood_data.pipelines.knowledge_graph.projection import project
from flashflood_data.pipelines.knowledge_graph.repository import GraphRepository


@pytest.fixture
def repository():
    uri = os.getenv("KG_TEST_NEO4J_URI")
    if not uri:
        pytest.skip("set KG_TEST_NEO4J_URI to run Neo4j integration tests")
    driver = pytest.importorskip("neo4j")
    with driver.GraphDatabase.driver(uri, auth=("neo4j", os.environ["NEO4J_PASSWORD"])) as connection:
        repo = GraphRepository(connection, batch_size=2)
        repo.ensure_schema()
        yield repo


def test_ready_versions_are_isolated_idempotent_and_queryable(repository):
    prefix = "kg-test-" + uuid4().hex
    created = datetime.now(UTC)
    rows = {
        "dim_basin": [
            {"basin_id": key, "basin_version": "basins", "geometry_wkb": geom.wkb, "crs": "EPSG:32648"}
            for key, geom in [("1", box(0, 0, 10, 10)), ("2", box(10, 0, 20, 10))]
        ],
        "basin_edge": [{"basin_edge_id": "flow", "upstream_basin_id": "1",
                        "downstream_basin_id": "2", "edge_status": "internal"}],
        "dim_road_edge": [{"road_edge_id": "road", "road_version": "roads", "crs": "EPSG:32648",
                           "geometry_wkb": LineString([(12, 5), (18, 5)]).wkb}],
        "road_basin": [{"road_edge_id": "road", "basin_id": "2", "length_inside_m": 6.0}],
    }
    pins = {f"silver.{name}": index for index, name in enumerate(rows, 1)}
    manifest_a = {"graph_version": prefix + "-a", "pipeline_run_id": prefix + "-a"}
    manifest_b = {"graph_version": prefix + "-b", "pipeline_run_id": prefix + "-b"}
    manifest_bad = {"graph_version": prefix + "-bad", "pipeline_run_id": prefix + "-bad"}
    try:
        first = project(rows, pins, created)
        repository.stage(manifest_a, first)
        assert not repository.related_entities(manifest_a["graph_version"], ["2"])
        assert repository.validate(manifest_a["graph_version"]) == first.coverage
        repository.publish(manifest_a["graph_version"], created)
        repository.stage(manifest_a, first)
        direct = repository.related_entities(manifest_a["graph_version"], ["2"])
        assert direct[0]["entity"]["road_edge_id"] == "road"
        assert repository.road_context(manifest_a["graph_version"], ["road"])[0]["basin_refs"][0]["basin_id"] == "2"
        (downstream,) = repository.downstream_entities(manifest_a["graph_version"], ["1"], 2)
        assert downstream["source_basin_id"] == "1"
        assert [step["predicate"] for step in downstream["path"]] == ["FLOWS_TO", "INTERSECTS"]
        refs = repository.evidence_for_edges(manifest_a["graph_version"], [step["edge_id"] for step in downstream["path"]])
        assert len(refs) == 2

        changed = project(rows, {**pins, "silver.road_basin": 99}, created)
        repository.stage(manifest_b, changed)
        repository.validate(manifest_b["graph_version"])
        repository.publish(manifest_b["graph_version"], created)
        previous = repository.evidence_for_edges(manifest_a["graph_version"], [direct[0]["path"][0]["edge_id"]])
        assert previous[0]["evidence"]["iceberg_snapshot_id"] == pins["silver.road_basin"]

        corrupt = project(rows, pins, created)
        next(iter(corrupt.edges.values()))["to_node_id"] = "missing-graph-endpoint"
        with pytest.raises(ValueError, match="unresolved endpoints"):
            repository.stage(manifest_bad, corrupt)
        assert repository.get(manifest_bad["graph_version"])["status"] == "FAILED"
    finally:
        repository._run("MATCH (n) WHERE n.graph_version STARTS WITH $prefix DETACH DELETE n",
                        prefix=prefix, write=True)
