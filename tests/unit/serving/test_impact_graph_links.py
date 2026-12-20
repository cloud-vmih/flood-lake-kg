from types import SimpleNamespace
from unittest.mock import Mock

import pytest

pytest.importorskip("fastapi")
neo4j = pytest.importorskip("neo4j")

from flashflood_data.serving.impact.explain import graph_links


@pytest.mark.parametrize(
    ("kind", "relation", "child"),
    [("RoadEdgeNode", "ON_ROAD", "CrossingNode"), ("CrossingNode", "CROSSES", "RiverReachNode")],
)
def test_expansion_reads_one_version_and_indicates_truncation(kind, relation, child):
    driver = Mock()
    records = [Mock(**{"data.return_value": {"id": i}}) for i in range(81)]
    driver.execute_query.return_value = (records, None, None)
    result = graph_links(driver, SimpleNamespace(graph_version="pinned"), kind, "shared-node")
    args, params = driver.execute_query.call_args
    cypher = str(args[0])
    assert params["version"] == "pinned" and params["node"] == "shared-node"
    assert "LIMIT 81" in cypher
    assert relation in cypher and child in cypher
    assert all(f"{item}.graph_version=$version" in cypher for item in ("root", "n", "r"))
    assert result["graph_version"] == "pinned" and result["truncated"]
    assert result["rows"] == [{"id": i} for i in range(80)]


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
