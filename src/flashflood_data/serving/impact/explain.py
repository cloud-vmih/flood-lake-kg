"""Bounded, release-pinned graph explanation and exposure map overlays."""

import json
from typing import Annotated, Literal

from fastapi import APIRouter, Query, Request
from neo4j import Query as Cypher
from neo4j import RoutingControl
from neo4j.exceptions import DriverError, Neo4jError
from pydantic import AwareDatetime

from flashflood_data.serving.impact.api import BasinId, Identifier, Repository
from flashflood_data.serving.simulation_scope import identity
from flashflood_data.serving.trino import ServingUnavailable, sql_text
from flashflood_data.shared.graph_identity import identifier

router = APIRouter(prefix="/api/v1/impact")
_ROAD = "gold.road_segment_impact"
_EDGE = "silver.dim_road_edge"
_HOPS = Annotated[int, Query(ge=1, le=2)]
GraphMode = Literal["upstream", "downstream", "nearby"]

_ROOT = """
MATCH (g:KG_GRAPH_VERSION {graph_version:$version,status:'READY'})
MATCH (root:BasinNode {graph_version:$version,basin_id:$basin})
"""
_NEARBY = """
MATCH p=(root)-[r:LOCATED_IN|INTERSECTS|AFFECTS|EVENT_LOCATION_REF]-(n:KG_NODE)
WHERE n.graph_version=$version AND r.graph_version=$version
  AND ($roads IS NULL OR (n:RoadEdgeNode AND n.road_edge_id IN $roads AND type(r) = 'INTERSECTS'))
"""
_RELATION_RESULT = """
RETURN { id: root.node_id, key: root.business_key, kind: root.node_type } AS root,
       { id: n.node_id, key: n.business_key, kind: n.node_type,
         label: coalesce(n.display_name,n.business_key), version: n.business_version } AS node,
       [{id: r.edge_id, evidence_id: r.evidence_id, label: type(r),
         source: startNode(r).node_id, target: endNode(r).node_id}] AS edges,
       1 AS depth, g.river_version AS river_version
ORDER BY node.kind, node.key LIMIT 80
"""


def graph_neighbours(driver, release, basin_id, mode, hops, roads=None):
    if driver is None:
        return {"status": "UNAVAILABLE", "graph_version": release.graph_version, "rows": []}
    traversal = {
        "upstream": f"(root)<-[:FLOWS_TO*1..{hops}]-(n:BasinNode)",
        "downstream": f"(root)-[:FLOWS_TO*1..{hops}]->(n:BasinNode)",
    }
    nearby = _NEARBY + _RELATION_RESULT
    if roads is None:
        # Keep roads that expose a complete crossing relationship visible on the first page.
        nearby = _NEARBY + """
        WITH g, root, r, n, EXISTS {
          MATCH (n)<-[road:ON_ROAD]-(crossing:CrossingNode)-[cross:CROSSES]->(river:RiverReachNode)
          WHERE road.graph_version=$version AND crossing.graph_version=$version
            AND cross.graph_version=$version AND river.graph_version=$version
        } AS has_crossing
        """ + _RELATION_RESULT.replace("ORDER BY node.kind", "ORDER BY has_crossing DESC, node.kind")
    query = nearby if mode == "nearby" else f"""
        MATCH p={traversal[mode]}
        WHERE all(x IN nodes(p) WHERE x.graph_version=$version)
          AND all(r IN relationships(p) WHERE r.graph_version=$version)
        RETURN {{id: root.node_id, key: root.business_key, kind: root.node_type}} AS root,
               {{id: n.node_id, key: n.business_key, kind: n.node_type, label: n.business_key,
                 version: n.business_version}} AS node,
               [r IN relationships(p) | {{id: r.edge_id, evidence_id: r.evidence_id, label: type(r),
                 source: startNode(r).node_id, target: endNode(r).node_id}}] AS edges,
               length(p) AS depth, g.river_version AS river_version
        ORDER BY depth, node.key LIMIT 80
    """
    try:
        rows, _, _ = driver.execute_query(
            Cypher(_ROOT + query, timeout=6), version=release.graph_version, basin=basin_id, roads=roads,
            routing_=RoutingControl.READ,
        )
        if not rows:
            present, _, _ = driver.execute_query(
                Cypher(_ROOT + " RETURN root.node_id AS id LIMIT 1", timeout=4),
                version=release.graph_version, basin=basin_id, routing_=RoutingControl.READ,
            )
            if not present:
                return {"status": "UNAVAILABLE", "graph_version": release.graph_version, "rows": []}
    except (DriverError, Neo4jError):
        return {"status": "UNAVAILABLE", "graph_version": release.graph_version, "rows": []}
    return {"status": "OK", "graph_version": release.graph_version, "rows": [row.data() for row in rows]}


_LINK_STEPS = {
    "RoadEdgeNode": "(root:RoadEdgeNode)<-[r:ON_ROAD]-(n:CrossingNode)",
    "CrossingNode": "(root:CrossingNode)-[r:CROSSES]->(n:RiverReachNode)",
}


def graph_links(driver, release, node_kind, node_id):
    version = release.graph_version
    result = {"status": "UNAVAILABLE", "graph_version": version, "rows": [], "truncated": False}
    if driver is None:
        return result
    step = _LINK_STEPS[node_kind]
    query = """
        MATCH (g:KG_GRAPH_VERSION {graph_version:$version,status:'READY'})
        MATCH """ + step + """
        WHERE root.node_id=$node AND root.graph_version=$version
          AND n.graph_version=$version AND r.graph_version=$version
        """ + _RELATION_RESULT.replace("LIMIT 80", "LIMIT 81")
    try:
        rows, _, _ = driver.execute_query(
            Cypher(query, timeout=6), version=version, node=node_id, routing_=RoutingControl.READ,
        )
        if not rows:
            ready, _, _ = driver.execute_query(
                Cypher("MATCH (g:KG_GRAPH_VERSION {graph_version:$version,status:'READY'}) "
                       "RETURN g.graph_version LIMIT 1", timeout=4),
                version=version, routing_=RoutingControl.READ,
            )
            if not ready:
                return result
    except (DriverError, Neo4jError):
        return result
    return {**result, "status": "OK", "rows": [row.data() for row in rows[:80]], "truncated": len(rows) > 80}


@router.get("/graph/links")
def expand_graph(request: Request, repository: Repository, release_id: Identifier,
                 target_time: AwareDatetime, node_kind: Literal["RoadEdgeNode", "CrossingNode"],
                 node_id: Identifier):
    release = repository.get(release_id)
    target = release.target(target_time)
    driver = getattr(request.app.state, "kg_driver", None)
    return {
        **identity(release.simulation_id), "release_id": release.release_id,
        "target_time": target.isoformat(), "graph": graph_links(driver, release, node_kind, node_id),
    }


@router.get("/route-graph")
def route_sample_graph(request: Request, repository: Repository, release_id: Identifier,
                       target_time: AwareDatetime,
                       road_edge_ids: Annotated[list[Identifier], Query(min_length=1, max_length=12)]):
    release = repository.get(release_id)
    target = release.target(target_time)
    driver = getattr(request.app.state, "kg_driver", None)
    graph = sample_graph(driver, release, road_edge_ids)
    return {**identity(getattr(release, "simulation_id", None)), "release_id": release.release_id, "target_time": target.isoformat(), "graph": graph}


def sample_graph(driver, release, road_edge_ids):
    graph = {"status": "UNAVAILABLE", "graph_version": release.graph_version, "rows": []}
    if driver is not None:
        try:
            node_ids = [identifier("RoadEdgeNode", edge, release.road_version) for edge in road_edge_ids]
            rows, _, _ = driver.execute_query(Cypher("""
                MATCH (g:KG_GRAPH_VERSION {graph_version:$version,status:'READY'})
                UNWIND $roads AS id
                MATCH (n:KG_NODE {graph_version:$version,node_id:id})
                MATCH (n)-[r:INTERSECTS {graph_version:$version}]-(root:BasinNode {graph_version:$version})
            """ + _RELATION_RESULT, timeout=6), version=release.graph_version,
                roads=node_ids, routing_=RoutingControl.READ)
            graph.update(status="OK", rows=[row.data() for row in rows])
        except (DriverError, Neo4jError):
            pass
    return graph


@router.get("/basins/{basin_id}/route-graph")
def route_graph(request: Request, repository: Repository, basin_id: BasinId, release_id: Identifier,
                target_time: AwareDatetime, road_edge_ids: Annotated[list[Identifier], Query(min_length=1, max_length=12)]):
    release = repository.get(release_id)
    target = release.target(target_time)
    graph = graph_neighbours(getattr(request.app.state, "kg_driver", None), release, basin_id,
                             "nearby", 1, road_edge_ids)
    return {**identity(getattr(release, "simulation_id", None)), "release_id": release.release_id, "target_time": target.isoformat(), "graph": graph}


def road_overlay(repository, release, target, basin_id):
    rows = repository.trino.query(f"""
        SELECT i.road_edge_id, i.direction, i.field_status, i.hazard_flags, i.reason_codes,
               i.coverage_ratio, e.highway_class,
               to_geojson_geometry(ST_GeomFromBinary(e.geometry_wkb)) AS geometry_json
        FROM lakehouse.{_ROAD} FOR VERSION AS OF {release.snapshot(_ROAD, output=True)} i
        JOIN lakehouse.{_EDGE} FOR VERSION AS OF {release.snapshot(_EDGE)} e
          ON i.road_edge_id=e.road_edge_id AND i.road_version=e.road_version
        WHERE i.release_id={sql_text(release.release_id)} AND i.road_version={sql_text(release.road_version)}
          AND i.target_time=from_iso8601_timestamp({sql_text(target.isoformat())})
          AND contains(i.contributing_basin_ids,{sql_text(basin_id)}) AND e.crs='EPSG:4326'
        ORDER BY CASE WHEN i.field_status='CONFIRMED_CLOSED' THEN 0 ELSE 1 END, i.road_edge_id, i.direction
        LIMIT 120
    """, max_rows=120)
    return rows


def related_overlay(repository, release, graph):
    rows = graph["rows"]
    links = {
        (row["node"]["kind"], row["node"]["key"], row["node"]["version"])
        for row in rows if row["node"]["kind"] in ("RiverReachNode", "FacilityNode")
    }
    features = []
    for kind, table, id_column, version_column, label in (
        ("RiverReachNode", "silver.dim_river_reach", "river_reach_id", "river_version", "river_name"),
        ("FacilityNode", "silver.dim_facility", "facility_id", "facility_version", "name"),
    ):
        values = ", ".join(
            f"({sql_text(key)},{sql_text(version)})" for node_type, key, version in sorted(links)
            if node_type == kind
        )
        if not values:
            continue
        records = repository.trino.query(f"""
            SELECT t.{id_column} AS id, t.{label} AS label,
                   to_geojson_geometry(ST_GeomFromBinary(t.geometry_wkb)) AS geometry_json
            FROM lakehouse.{table} FOR VERSION AS OF {release.snapshot(table)} t
            JOIN (VALUES {values}) k(id,version) ON t.{id_column}=k.id AND t.{version_column}=k.version
            WHERE t.crs='EPSG:4326' AND t.geometry_wkb IS NOT NULL
            ORDER BY t.{id_column} LIMIT 80
        """, max_rows=80)
        features.extend(_features(records, "river" if kind == "RiverReachNode" else "facility"))
    return features


def _features(rows, kind):
    return [
        {
            "type": "Feature", "geometry": json.loads(row["geometry_json"]),
            "properties": {**{key: value for key, value in row.items() if key != "geometry_json"}, "kind": kind},
        }
        for row in rows if row["geometry_json"]
    ]


def published_facilities(repository, release, ids):
    """Use all exposure IDs, independently of graph traversal mode and its display limit."""
    labels = {key: key for key in ids}
    features = []
    keys = sorted(labels)
    for start in range(0, len(keys), 250):
        values = ", ".join(sql_text(key) for key in keys[start:start + 250])
        records = repository.trino.query(f"""
            SELECT facility_id AS id, name AS label,
                   to_geojson_geometry(ST_GeomFromBinary(geometry_wkb)) AS geometry_json
            FROM lakehouse.silver.dim_facility FOR VERSION AS OF {release.snapshot("silver.dim_facility")}
            WHERE is_current AND crs='EPSG:4326' AND facility_id IN ({values})
        """, max_rows=250)
        for record in records:
            labels[record["id"]] = record["label"] or record["id"]
        features.extend(_features(records, "facility"))
    return [{"id": key, "label": labels[key]} for key in keys], features


@router.get("/basins/{basin_id}/explain")
def explain(
    request: Request, repository: Repository, basin_id: BasinId, release_id: Identifier,
    target_time: AwareDatetime, mode: GraphMode = "nearby", hops: _HOPS = 1,
):
    release = repository.get(release_id)
    target = release.target(target_time)
    impact = repository.basin_detail(release, target, basin_id)["impact"]
    graph = graph_neighbours(getattr(request.app.state, "kg_driver", None), release, basin_id, mode, hops)
    warnings = []
    roads = []
    features = []
    try:
        roads = road_overlay(repository, release, target, basin_id)
        features = _features(roads, "road")
    except ServingUnavailable:
        warnings.append("ROAD_LAYER_UNAVAILABLE")
    try:
        features.extend(related_overlay(repository, release, graph))
    except ServingUnavailable:
        warnings.append("RELATED_GEOMETRY_UNAVAILABLE")
    ids = impact.get("facility_ids") or []
    try:
        facilities, locations = published_facilities(repository, release, ids)
        shown = {f["properties"].get("id") for f in features if f["properties"]["kind"] == "facility"}
        features.extend(f for f in locations if f["properties"]["id"] not in shown)
    except ServingUnavailable:
        facilities = [{"id": key, "label": key} for key in ids]
        warnings.append("FACILITY_GEOMETRY_UNAVAILABLE")
    return {
        "facilities": facilities,
        **identity(getattr(release, "simulation_id", None)), "release_id": release.release_id, "target_time": target.isoformat(), "basin_id": basin_id,
        "impact": impact, "graph": graph, "warnings": warnings,
        "roads": [{key: value for key, value in row.items() if key != "geometry_json"} for row in roads],
        "overlay": {"type": "FeatureCollection", "features": features},
    }
