from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("fastapi")
neo4j = pytest.importorskip("neo4j")

from flashflood_data.serving.impact.explain import graph_links, graph_neighbours


@pytest.mark.parametrize(
    ("kind", "relation"),
    [("BasinNode", "FLOWS_TO"), ("RoadEdgeNode", "ON_ROAD"), ("CrossingNode", "CROSSES"),
     ("RiverReachNode", "RIVER_FLOWS_TO"), ("FacilityNode", "HAS_ACCESS_POINT")],
)
def test_expansion_reads_one_version_and_indicates_truncation(kind, relation):
    driver = Mock()
    records = [Mock(**{"data.return_value": {"id": i}}) for i in range(81)]
    flow = {"basin_id": "123", "upstream_count": 2, "downstream_count": 1}
    driver.execute_query.side_effect = [(records, None, None), ([Mock(**{"data.return_value": flow})], None, None)]
    result = graph_links(driver, SimpleNamespace(graph_version="pinned"), kind, "shared-node", offset=80)
    args, params = driver.execute_query.call_args_list[0]
    cypher = str(args[0])
    assert params["version"] == "pinned" and params["node"] == "shared-node"
    assert "SKIP $offset LIMIT 81" in cypher and params["offset"] == 80
    assert relation in cypher and f"root:{kind}" in cypher
    assert all(f"{item}.graph_version=$version" in cypher for item in ("root", "n", "r"))
    assert result["graph_version"] == "pinned" and result["truncated"]
    assert result["rows"] == [{"id": i} for i in range(80)]
    if kind == "BasinNode":
        assert result["flow"] == flow
        query, params = driver.execute_query.call_args
        assert params["version"] == "pinned"
        assert "MATCH (root)<-[:FLOWS_TO" in str(query[0])
        assert "MATCH (root)-[:FLOWS_TO {graph_version:$version}]->(outgoing" in str(query[0])


@pytest.mark.parametrize(("ready", "status"), [(True, "OK"), (False, "UNAVAILABLE")])
def test_empty_links_distinguish_available_graph(ready, status):
    driver = Mock()
    driver.execute_query.side_effect = [([], None, None), (["pinned"] if ready else [], None, None)]
    result = graph_links(driver, SimpleNamespace(graph_version="pinned"), "RoadEdgeNode", "shared-node")
    assert result == {"status": status, "graph_version": "pinned", "rows": [], "truncated": False}
    assert driver.execute_query.call_args.kwargs["version"] == "pinned"


def test_driver_failure_is_unavailable():
    driver = Mock()
    driver.execute_query.side_effect = neo4j.exceptions.ServiceUnavailable("offline")
    result = graph_links(driver, SimpleNamespace(graph_version="pinned"), "CrossingNode", "shared-node")
    assert result["status"] == "UNAVAILABLE"
    assert result["rows"] == []


def test_zero_visible_rows_can_still_explain_why_flow_leaves_aoi():
    driver = Mock()
    flow = {
        "node_id": "n1", "basin_id": "123", "upstream_count": 14, "downstream_count": 0,
        "source_downstream_id": "456", "edge_status": "exits_AOI", "terminal_type": "non_terminal",
    }
    driver.execute_query.side_effect = [([], None, None), ([Mock(**{"data.return_value": flow})], None, None)]
    result = graph_neighbours(driver, SimpleNamespace(graph_version="pinned"), "123", "downstream", 1)
    assert result["status"] == "OK" and result["rows"] == [] and result["flow"] == flow
    assert all(call.kwargs["version"] == "pinned" for call in driver.execute_query.call_args_list)
