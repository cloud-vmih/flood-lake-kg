"""Write a graph in batches and query relationships on an audited graph version."""

import json
from datetime import UTC, datetime
from itertools import islice

from flashflood_data.pipelines.knowledge_graph.projection import canonical, identifier

_NODE_IDENTITY = {"node_id", "node_type", "business_key", "business_version",
                  "display_name", "geometry_ref", "valid_from", "valid_to", "source_table",
                  "source_snapshot_id"}
_WRITE_GUARD = "MATCH (:KG_GRAPH_VERSION {graph_version: $version, status: 'BUILDING'})"
_READY_GUARD = "MATCH (:KG_GRAPH_VERSION {graph_version: $version, status: 'READY'})"
_STORE_EVIDENCE = (
    _WRITE_GUARD + " UNWIND $rows AS row "
    "MERGE (e:KG_EVIDENCE {graph_version: $version, evidence_id: row.evidence_id}) "
    "SET e += row RETURN count(*) AS processed"
)
_STORE_EDGES = (
    _WRITE_GUARD + " UNWIND $rows AS row "
    "MATCH (a:KG_NODE {graph_version: $version, node_id: row.from_node_id}) "
    "MATCH (b:KG_NODE {graph_version: $version, node_id: row.to_node_id}) "
    "MATCH (:KG_EVIDENCE {graph_version: $version, evidence_id: row.evidence_id}) "
    "MERGE (a)-[r:$(row.predicate) {graph_version: $version, edge_id: row.edge_id}]->(b) "
    "SET r += row RETURN count(*) AS processed"
)
_SCHEMA = (
    ("CREATE CONSTRAINT kg_graph_version IF NOT EXISTS FOR (g:KG_GRAPH_VERSION) "
     "REQUIRE g.graph_version IS UNIQUE"),
    ("CREATE CONSTRAINT kg_node_identity IF NOT EXISTS FOR (n:KG_NODE) "
     "REQUIRE (n.graph_version, n.node_id) IS UNIQUE"),
    ("CREATE CONSTRAINT kg_evidence_identity IF NOT EXISTS FOR (e:KG_EVIDENCE) "
     "REQUIRE (e.graph_version, e.evidence_id) IS UNIQUE"),
    "CREATE INDEX kg_basin_key IF NOT EXISTS FOR (b:BasinNode) ON (b.graph_version, b.basin_id)",
)
_PATHS = (
    "(b)<-[:INTERSECTS|LOCATED_IN]-(entity:KG_NODE)",
    "(b)<-[:INTERSECTS]-(:KG_NODE)<-[:ON_ROAD|CROSSES]-(entity:CrossingNode)",
    "(b)<-[:INTERSECTS]-(:RoadEdgeNode)<-[:SNAPPED_TO]-(entity:AccessPointNode)",
    ("(b)<-[:INTERSECTS]-(:RoadEdgeNode)<-[:SNAPPED_TO]-(:AccessPointNode)"
     "<-[:HAS_ACCESS_POINT]-(entity:KG_NODE)"),
    "(b)<-[:LOCATED_IN]-(:FacilityNode)-[:HAS_ACCESS_POINT]->(entity:AccessPointNode)",
)


class GraphRepository:
    def __init__(self, driver, *, database="neo4j", batch_size=1000):
        if batch_size < 1:
            raise ValueError("KG batch size must be positive")
        self.driver = driver
        self.database = database
        self.batch_size = batch_size

    def _run(self, cypher, *, write=False, **parameters):
        def execute(transaction):
            return transaction.run(cypher, **parameters).data()

        with self.driver.session(database=self.database) as session:
            return (session.execute_write if write else session.execute_read)(execute)

    def ensure_schema(self):
        for statement in _SCHEMA:
            self._run(statement, write=True)

    def get(self, version, *, ready=False):
        rows = self._run(
            "MATCH (g:KG_GRAPH_VERSION {graph_version: $version}) "
            "WHERE NOT $ready OR g.status = 'READY' RETURN properties(g) AS document",
            version=version, ready=ready,
        )
        return rows[0]["document"] if rows else None

    def begin(self, manifest):
        version = manifest["graph_version"]
        self._run(
            "MERGE (g:KG_GRAPH_VERSION {graph_version: $version}) "
            "ON CREATE SET g += $manifest, g.status = 'BUILDING' "
            "WITH g WHERE g.status = 'FAILED' SET g.status = 'BUILDING'",
            version=version, manifest=manifest, write=True,
        )
        document = self.get(version)
        if any(document.get(key) != expected for key, expected in manifest.items()):
            raise ValueError("graph version identity conflicts with its stored manifest")
        return document

    def _batch(self, statement, version, records):
        rows = iter(records)
        while batch := list(islice(rows, self.batch_size)):
            result = self._run(statement, version=version, rows=batch, write=True)
            if result != [{"processed": len(batch)}]:
                raise ValueError("KG batch has unresolved endpoints or graph is not BUILDING")

    def stage(self, manifest, projection):
        version = manifest["graph_version"]
        if self.begin(manifest)["status"] == "READY":
            return
        try:
            self._batch(
                _WRITE_GUARD + " UNWIND $rows AS row "
                "MERGE (n:KG_NODE {graph_version: $version, node_id: row.node_id}) "
                "SET n += row SET n:$(row.node_type) RETURN count(*) AS processed",
                version,
                ({**row, "properties_json": canonical({
                    k: v for k, v in row.items() if k not in _NODE_IDENTITY
                })} for row in projection.iter_nodes()),
            )
            self._batch(_STORE_EVIDENCE, version, projection.evidence.values())
            self._batch(_STORE_EDGES, version, projection.edges.values())
            if projection.road_relationships is not None:
                pairs = projection.road_relationships
                while batch := list(islice(pairs, self.batch_size)):
                    self._batch(_STORE_EVIDENCE, version, (evidence for _, evidence in batch))
                    self._batch(_STORE_EDGES, version, (edge for edge, _ in batch))
            self._run(
                "MATCH (g:KG_GRAPH_VERSION {graph_version: $version, status: 'BUILDING'}) "
                "SET g.coverage_summary = $coverage",
                version=version, coverage=canonical(projection.coverage), write=True,
            )
        except Exception:
            self.fail(version)
            raise

    def fail(self, version):
        self._run(
            "MATCH (g:KG_GRAPH_VERSION {graph_version: $version, status: 'BUILDING'}) "
            "SET g.status = 'FAILED' REMOVE g.validated_at",
            version=version, write=True,
        )

    def validate(self, version):
        document = self.get(version)
        if document is None or document["status"] not in {"BUILDING", "READY"}:
            raise ValueError("KG projection is not staged")
        expected = json.loads(document["coverage_summary"])
        nodes = self._run("MATCH (n:KG_NODE {graph_version: $version}) RETURN count(n) AS n", version=version)[0]["n"]
        evidence = self._run("MATCH (e:KG_EVIDENCE {graph_version: $version}) RETURN count(e) AS n", version=version)[0]["n"]
        edges = self._run(
            "MATCH (a:KG_NODE {graph_version: $version})-[r]->(b:KG_NODE) "
            "OPTIONAL MATCH (e:KG_EVIDENCE {graph_version: $version, evidence_id: r.evidence_id}) "
            "RETURN count(r) AS n, count(DISTINCT r.edge_id) AS unique_ids, "
            "sum(CASE WHEN coalesce(r.graph_version = $version AND b.graph_version = $version "
            "AND a.node_id = r.from_node_id AND b.node_id = r.to_node_id "
            "AND type(r) = r.predicate AND e IS NOT NULL, false) THEN 0 ELSE 1 END) AS invalid",
            version=version,
        )[0]
        if (nodes, evidence, edges["n"]) != (expected["nodes"], expected["evidence"], expected["edges"]) or (
            edges["invalid"] or edges["unique_ids"] != edges["n"]
        ):
            self.fail(version)
            raise ValueError("stored KG counts, endpoints or evidence differ from the projection")
        bad_flow = self._run(
            "MATCH (n:BasinNode {graph_version: $version})-[r:FLOWS_TO]->(b:BasinNode) "
            "WITH n, count(r) AS outlets WHERE outlets > 1 RETURN count(n) AS invalid",
            version=version,
        )[0]["invalid"]
        if bad_flow:
            self.fail(version)
            raise ValueError("basin topology has multiple downstream relationships")
        self._run(
            _WRITE_GUARD + " WITH 1 AS present MATCH (g:KG_GRAPH_VERSION {graph_version: $version}) "
            "SET g.validated_at = $now",
            version=version, now=datetime.now(UTC).isoformat(), write=True,
        )
        return expected

    def publish(self, version, published_at):
        self._run(
            "MATCH (g:KG_GRAPH_VERSION {graph_version: $version, status: 'BUILDING'}) "
            "WHERE g.validated_at IS NOT NULL SET g.status = 'READY', g.published_at = $published_at",
            version=version, published_at=published_at.isoformat(), write=True,
        )
        result = self.get(version, ready=True)
        if result is None:
            raise ValueError("KG must be validated before publication")
        return result

    def related_entities(self, graph_version, basin_keys):
        return self._related(graph_version, basin_keys, None)

    def downstream_entities(self, graph_version, basin_keys, max_hops):
        if type(max_hops) is not int or not 1 <= max_hops <= 32:
            raise ValueError("1 to 32 downstream hops are supported")
        return self._related(graph_version, basin_keys, max_hops)

    def _related(self, version, basin_keys, max_hops):
        start = (
            _READY_GUARD + " UNWIND $basins AS id MATCH (src:BasinNode "
            "{graph_version: $version, basin_id: id}) "
        )
        if max_hops is None:
            start += "WITH src, src AS b, [] AS flow "
        else:
            start += (
                f"MATCH p=(src)-[:FLOWS_TO*1..{max_hops}]->(b:BasinNode) "
                "WHERE all(n IN nodes(p) WHERE n.graph_version = $version) "
                "AND all(r IN relationships(p) WHERE r.graph_version = $version) "
                "WITH src, b, relationships(p) AS flow "
            )
        branches = " UNION ALL ".join(
            "MATCH p=" + path + " RETURN p, entity" for path in _PATHS
        )
        results = self._run(
            start + "CALL (b) {" + branches + "} "
            "WITH src, b, entity, flow, p WHERE all(n IN nodes(p) WHERE n.graph_version = $version) "
            "AND all(r IN relationships(p) WHERE r.graph_version = $version) "
            "RETURN src.basin_id AS source_basin_id, b.basin_id AS basin_id, "
            "properties(entity) AS entity, "
            "[r IN flow + relationships(p) | properties(r)] AS path "
            "ORDER BY source_basin_id, basin_id, entity.node_id, size(path), [r IN path | r.edge_id]",
            version=version, basins=list(dict.fromkeys(basin_keys)),
        )
        paths = {}
        for result in results:
            key = (result["source_basin_id"], result["basin_id"], result["entity"]["node_id"])
            paths.setdefault(key, {**result, "relation": "downstream" if max_hops else "direct"})
        return list(paths.values())

    def evidence_for_edges(self, graph_version, edge_ids):
        return self._run(
            _READY_GUARD + " UNWIND $edge_ids AS id "
            "MATCH (a:KG_NODE {graph_version: $version})-[r {graph_version: $version, edge_id: id}]->"
            "(b:KG_NODE {graph_version: $version}) "
            "MATCH (e:KG_EVIDENCE {graph_version: $version, evidence_id: r.evidence_id}) "
            "RETURN a.node_id AS from_node_id, b.node_id AS to_node_id, "
            "properties(r) AS relationship, properties(e) AS evidence ORDER BY r.edge_id",
            version=graph_version, edge_ids=list(dict.fromkeys(edge_ids)),
        )

    def road_context(self, graph_version, road_edge_ids, *, road_version=None):
        """Read every mapped basin and the coverage evidence of the requested road edges."""
        ids = list(dict.fromkeys(road_edge_ids))
        match = "MATCH (road:RoadEdgeNode {graph_version: $version, road_edge_id: id}) "
        road_fields = "properties(road)"
        if road_version is not None:
            ids = [identifier("RoadEdgeNode", str(key), road_version) for key in ids]
            match = "MATCH (road:KG_NODE {graph_version: $version, node_id: id}) "
            road_fields = ("road {.road_edge_id, .measured_length_m, .uncovered_length_m, "
                           ".has_uncovered_length, .unmapped_basin_ids}")
        return self._run(
            _READY_GUARD + " UNWIND $road_ids AS id " + match +
            "OPTIONAL MATCH (road)-[r:INTERSECTS {graph_version: $version}]->"
            "(basin:BasinNode {graph_version: $version}) "
            "WITH road, r, basin ORDER BY road.road_edge_id, basin.basin_id, r.edge_id "
            f"RETURN {road_fields} AS road, "
            "collect(CASE WHEN r IS NULL THEN null ELSE {basin_id: basin.basin_id, "
            "edge_id: r.edge_id, evidence_id: r.evidence_id} END) AS basin_refs ORDER BY road.road_edge_id",
            version=graph_version, road_ids=ids,
        )
