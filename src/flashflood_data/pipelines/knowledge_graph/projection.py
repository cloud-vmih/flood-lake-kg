"""Project audited Silver rows to versioned Neo4j nodes, relationships and evidence."""

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from functools import cache
from hashlib import sha256

from pyproj import Transformer
from shapely import STRtree, from_wkb, union_all
from shapely.ops import transform

MAPPING_VERSION = "sonla-kg-v3"
_METRIC_CRS = "EPSG:32648"
_COVERAGE_TOLERANCE_M = 0.001
RELATION_TYPES = {
    "FLOWS_TO": {("BasinNode", "BasinNode")},
    "RIVER_FLOWS_TO": {("RiverReachNode", "RiverReachNode")},
    "INTERSECTS": {("RoadEdgeNode", "BasinNode"), ("RiverReachNode", "BasinNode")},
    "LOCATED_IN": {("FacilityNode", "BasinNode"), ("SettlementNode", "BasinNode")},
    "ON_ROAD": {("CrossingNode", "RoadEdgeNode")},
    "CROSSES": {("CrossingNode", "RiverReachNode")},
    "HAS_ACCESS_POINT": {("FacilityNode", "AccessPointNode"), ("SettlementNode", "AccessPointNode")},
    "SNAPPED_TO": {("AccessPointNode", "RoadEdgeNode")},
    "AFFECTS": {("FloodEventNode", "BasinNode")},
    "EVENT_LOCATION_REF": {("FloodEventNode", "BasinNode")},
    "MENTIONS": {("SourceDocumentNode", "FloodEventNode")},
}


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False)


def identifier(*parts):
    return sha256(canonical(parts).encode()).hexdigest()


def _properties(row, fields):
    return {
        key: value.isoformat() if isinstance(value, datetime) else value
        for key in fields.split()
        if (value := row.get(key)) is not None
    }


_NODES = {
    "dim_basin": ("BasinNode", "basin_id", "basin_version", "basin_area_km2 upstream_area_km2"),
    "dim_river_reach": ("RiverReachNode", "river_reach_id", "river_version", "river_name stream_order length_km osm_way_id"),
    "dim_road_edge": ("RoadEdgeNode", "road_edge_id", "road_version", "length_m from_node_id to_node_id osm_way_id highway_class oneway bridge tunnel ford osm_layer"),
    "dim_facility": ("FacilityNode", "facility_id", "facility_version", "facility_type name capacity criticality_level"),
    "dim_settlement": ("SettlementNode", "settlement_id", "settlement_version", "settlement_type commune_code name"),
    "river_crossing": ("CrossingNode", "crossing_id", "geometry_processing_version", "crossing_type road_version river_version waterway_osm_id"),
    "road_access_point": ("AccessPointNode", "access_point_id", "access_build_version", "road_version point_type name destination_group snap_status edge_fraction is_verified_evacuation_site source_feature_id source_version"),
    "observed_flood_event": ("FloodEventNode", "flood_event_id", "event_revision", "event_type start_time end_time time_precision geometry_kind footprint_verified review_status quality_status"),
}


@dataclass
class Projection:
    pins: dict[str, int]
    created_at: str
    nodes: dict = field(default_factory=dict)
    edges: dict = field(default_factory=dict)
    evidence: dict = field(default_factory=dict)
    gaps: Counter = field(default_factory=Counter)
    road_nodes: object = None
    road_node_count: int = 0
    referenced_road_nodes: set = field(default_factory=set)
    road_relationships: object = None
    road_relationship_count: int = 0

    def iter_nodes(self):
        yield from self.nodes.values()
        if self.road_nodes is not None:
            for node in self.road_nodes:
                self.road_node_count += 1
                yield node

    @property
    def coverage(self):
        types = Counter(node["node_type"] for node in self.nodes.values())
        if self.road_node_count:
            types["RoadEdgeNode"] += self.road_node_count
        predicates = Counter(edge["predicate"] for edge in self.edges.values())
        if self.road_relationship_count:
            predicates["INTERSECTS"] += self.road_relationship_count
        return {
            "nodes": len(self.nodes) + self.road_node_count,
            "edges": len(self.edges) + self.road_relationship_count,
            "evidence": len(self.evidence) + self.road_relationship_count,
            "node_types": dict(types),
            "predicates": dict(predicates),
            "coverage_gaps": dict(self.gaps),
        }

    def node_document(self, table, kind, key, version, row, properties):
        if key is None or version is None:
            raise ValueError(f"missing business identity in silver.{table}")
        key, version = str(key), str(version)
        node_id = identifier(kind, key, version)
        name = f"silver.{table}"
        snap = self.pins[name]
        return {
            "node_id": node_id, "node_type": kind, "business_key": key,
            "business_version": version, "source_table": name, "source_snapshot_id": snap,
            "display_name": row.get("name") or row.get("river_name") or row.get("title"),
            "geometry_ref": (
                f"{name}@{snap}/{key}/{version}"
                if row.get("geometry_wkb") or table == "dim_river_reach" else None
            ),
            "valid_from": _stamp(row.get("valid_from"), self.created_at),
            "valid_to": _stamp(row.get("valid_to")), **properties,
        }

    def add_node(self, table, kind, key, version, row, properties):
        document = self.node_document(table, kind, key, version, row, properties)
        node_id = document["node_id"]
        self.nodes[node_id] = document
        return node_id

    def relationship(self, predicate, start, end, table, keys, row, properties, *, streamed_road=False):
        if not start or not end:
            self.gaps[f"missing_endpoint_{predicate.lower()}"] += 1
            return
        endpoint_types = (
            "RoadEdgeNode" if streamed_road or start in self.referenced_road_nodes else self.nodes[start]["node_type"],
            "RoadEdgeNode" if end in self.referenced_road_nodes else self.nodes[end]["node_type"],
        )
        if endpoint_types not in RELATION_TYPES[predicate]:
            raise ValueError(f"invalid KG endpoints for {predicate}: {endpoint_types}")
        name = f"silver.{table}"
        snapshot = self.pins[name]
        source_key = _properties(row, keys)
        evidence_type = "text" if table == "event_evidence" else "derived"
        evidence_id = identifier(name, snapshot, source_key)
        edge_id = identifier(predicate, start, end, evidence_id)
        evidence = {
            "evidence_id": evidence_id, "evidence_type": evidence_type,
            "source_table": name, "iceberg_snapshot_id": snapshot,
            "raw_object_id": row.get("source_object_id") or row.get("waterway_object_id"),
            "source_key_json": canonical(source_key), "created_at": self.created_at,
            "rule_or_extraction_version": MAPPING_VERSION,
        }
        edge = {
            "edge_id": edge_id, "from_node_id": start, "to_node_id": end,
            "predicate": predicate, "evidence_id": evidence_id, "edge_status": "active",
            "valid_from": self.created_at, "rule_or_extraction_version": MAPPING_VERSION,
            "properties_json": canonical(properties), **properties,
        }
        return edge, evidence

    def link(self, *args):
        if records := self.relationship(*args):
            edge, evidence = records
            self.edges[edge["edge_id"]] = edge
            self.evidence[evidence["evidence_id"]] = evidence


def _stamp(value, default=None):
    return value.isoformat() if isinstance(value, datetime) else value or default


@cache
def _transformer(crs):
    return Transformer.from_crs(crs, _METRIC_CRS, always_xy=True)


def _geometry(row):
    geometry = from_wkb(row["geometry_wkb"])
    if row["crs"] != _METRIC_CRS:
        geometry = transform(_transformer(row["crs"]).transform, geometry)
    return geometry


def _covered_road_nodes(graph, basin_rows, roads, mapped, *, existing):
    """Measure mapped line coverage without retaining the full routing network on the driver."""
    basin_ids = [row["basin_id"] for row in basin_rows]
    basins = [_geometry(row) for row in basin_rows]
    tree = STRtree(basins)
    table = "dim_road_edge"
    kind, key, version, fields = _NODES[table]
    for row in roads:
        road_id = row["road_edge_id"]
        node = existing.get(road_id)
        if node is None:
            node = graph.node_document(table, kind, road_id, row[version], row,
                                       _properties(row, f"{key} {version} {fields}"))
        mapped_basins = mapped.get(road_id, set())
        if not row.get("geometry_wkb"):
            uncovered, footprint, missing = None, None, []
        elif not mapped_basins and row.get("length_m"):
            uncovered, footprint, missing = row["length_m"], None, []
        else:
            line = _geometry(row)
            if line.is_empty or line.length <= 0:
                raise ValueError(f"invalid road geometry for {road_id}")
            intersects = {
                basin_ids[index]: section
                for index in tree.query(line, predicate="intersects")
                if (section := line.intersection(basins[index])).length > _COVERAGE_TOLERANCE_M
            }
            missing = sorted(intersects.keys() - mapped_basins)
            covered = union_all([section for key, section in intersects.items() if key in mapped_basins])
            uncovered = max(0.0, line.length - covered.length)
            footprint = line.length
        has_gap = uncovered is None or uncovered > _COVERAGE_TOLERANCE_M or bool(missing)
        node.update(
            has_uncovered_length=has_gap, uncovered_length_m=uncovered,
            measured_length_m=footprint, unmapped_basin_ids=missing,
        )
        if has_gap:
            graph.gaps["road_uncovered"] += 1
        if missing:
            graph.gaps["road_missing_basin_mapping"] += 1
        yield node


def project(rows, pins, created_at, *, topology_version=None, road_rows=None,
            road_mappings=None, road_version=None) -> Projection:
    graph = Projection(pins, _stamp(created_at))
    lookup = defaultdict(dict)
    for table, (kind, key_field, version_field, fields) in _NODES.items():
        for row in rows.get(table, ()):
            key = row[key_field]
            if key in lookup[table]:
                raise ValueError(f"duplicate Silver identity in {table}: {key}")
            props = _properties(row, f"{key_field} {version_field} {fields}")
            if table == "dim_basin":
                props["topology_version"] = topology_version
            lookup[table][key] = graph.add_node(table, kind, key, row[version_field], row, props)

    basin, river = lookup["dim_basin"], lookup["dim_river_reach"]
    road, facility = lookup["dim_road_edge"], lookup["dim_facility"]
    crossings, access = lookup["river_crossing"], lookup["road_access_point"]
    settlements = lookup["dim_settlement"]
    for row in rows.get("dim_settlement", ()):
        if row.get("basin_id"):
            graph.link("LOCATED_IN", settlements[row["settlement_id"]], basin.get(row["basin_id"]),
                       "dim_settlement", "settlement_id settlement_version", row, {})
    if road_rows is not None:
        if not road_version:
            raise ValueError("streamed KG roads require a pinned road version")
        for name in ("road_basin", "river_crossing", "road_access_point"):
            for row in rows.get(name, ()):
                if road_id := row.get("road_edge_id"):
                    road[road_id] = identifier("RoadEdgeNode", str(road_id), road_version)
        graph.referenced_road_nodes = set(road.values())
    for row in rows.get("basin_edge", ()):
        upstream = basin.get(row["upstream_basin_id"])
        if upstream is None:
            raise ValueError("basin topology references an unknown upstream basin")
        graph.nodes[upstream].update(_properties(row, "edge_status terminal_type source_downstream_id"))
        if row["edge_status"] == "internal":
            downstream = basin.get(row["downstream_basin_id"])
            if downstream is None:
                raise ValueError("internal basin topology edge has no downstream basin")
            graph.link("FLOWS_TO", upstream, downstream, "basin_edge",
                       "basin_edge_id topology_version", row, {})
    for row in rows.get("river_reach_edge", ()):
        if row.get("downstream_reach_id"):
            graph.link("RIVER_FLOWS_TO", river.get(row["upstream_reach_id"]),
                       river.get(row["downstream_reach_id"]), "river_reach_edge",
                       "upstream_reach_id downstream_reach_id river_version topology_version", row, {})

    mapped = defaultdict(set)
    if road_mappings is not None:
        for row in road_mappings():
            if row["basin_id"] in basin and row["length_inside_m"] > 0:
                mapped[row["road_edge_id"]].add(row["basin_id"])
        graph.road_relationships = _road_links(graph, basin, road_mappings(), road_version)
    for table, domain, field_name, edge_type, props in (
        ("road_basin", road, "road_edge_id", "INTERSECTS", "length_inside_m intersection_ratio"),
        ("river_basin", river, "river_reach_id", "INTERSECTS", "length_inside_km intersection_ratio spatial_relation"),
        ("facility_basin", facility, "facility_id", "LOCATED_IN", "spatial_relation"),
    ):
        for row in rows.get(table, ()):
            ref, basin_id = row[field_name], row["basin_id"]
            if table == "road_basin" and ref in road and basin_id in basin and row["length_inside_m"] > 0:
                mapped[ref].add(basin_id)
            graph.link(edge_type, domain.get(ref), basin.get(basin_id), table,
                       f"{field_name} basin_id geometry_processing_version", row, _properties(row, props))
    basins = rows.get("dim_basin", ())
    if road_rows is None:
        existing = {key: graph.nodes[node] for key, node in road.items()}
        for _ in _covered_road_nodes(graph, basins, rows.get("dim_road_edge", ()), mapped,
                                     existing=existing):
            pass
    else:
        graph.road_nodes = _covered_road_nodes(graph, basins, road_rows, mapped, existing={})

    for row in rows.get("river_crossing", ()):
        crossing = crossings[row["crossing_id"]]
        keys = "crossing_id geometry_processing_version"
        graph.link("ON_ROAD", crossing, road.get(row["road_edge_id"]), "river_crossing", keys, row, {})
        graph.link("CROSSES", crossing, river.get(row.get("river_reach_id")), "river_crossing", keys, row, {})

    for row in rows.get("road_access_point", ()):
        table, point_id = "road_access_point", row["access_point_id"]
        node, feature = access[point_id], row["source_feature_id"]
        keys = "access_point_id access_build_version"
        if row["point_type"] == "settlement":
            if "dim_settlement" in rows:
                settlement = settlements.get(row.get("settlement_id"))
                if settlement is None or graph.nodes[settlement]["settlement_version"] != row.get("settlement_version"):
                    raise ValueError("road access point references an incompatible settlement catalog")
            else:
                settlement = graph.add_node(table, "SettlementNode", feature, row["source_version"], row,
                                            _properties(row, "source_feature_id source_version name"))
            graph.link("HAS_ACCESS_POINT", settlement, node, table, keys, row, {})
        elif row["point_type"] == "facility":
            if "dim_settlement" in rows and row.get("facility_id"):
                target = facility.get(row["facility_id"])
                if target is None or graph.nodes[target]["facility_version"] != row["facility_version"]:
                    raise ValueError("road access point references an incompatible facility catalog")
                graph.link("HAS_ACCESS_POINT", target, node, table, keys, row, {})
            elif "dim_settlement" not in rows and (not str(feature).startswith("osm/") or feature in facility):
                graph.link("HAS_ACCESS_POINT", facility.get(feature), node, table, keys, row, {})
        if row["snap_status"] == "snapped" and row.get("edge_fraction") is not None:
            fraction = row["edge_fraction"]
            if not 0 <= fraction <= 1:
                raise ValueError(f"access point lies outside its road edge: {point_id}")
            graph.link("SNAPPED_TO", node, road.get(row["road_edge_id"]), table, keys, row,
                       {"edge_fraction": fraction})
        else:
            graph.gaps["access_unsnapped"] += 1

    _project_history(graph, rows, lookup, basin)
    return graph


def _road_links(graph, basin, rows, road_version):
    for row in rows:
        if row["length_inside_m"] <= 0:
            continue
        node = identifier("RoadEdgeNode", str(row["road_edge_id"]), road_version)
        pair = graph.relationship(
            "INTERSECTS", node, basin.get(row["basin_id"]), "road_basin",
            "road_edge_id basin_id geometry_processing_version", row,
            _properties(row, "length_inside_m intersection_ratio"), streamed_road=True,
        )
        if pair:
            graph.road_relationship_count += 1
            yield pair


def _project_history(graph, rows, lookup, basin):
    events = {row["flood_event_id"]: row["event_revision"] for row in rows.get("observed_flood_event", ())}
    event_nodes = lookup["observed_flood_event"]
    documents = {(row["document_id"], row["document_version"]): row for row in rows.get("source_document", ())}
    mentions = {row["mention_id"]: row for row in rows.get("flood_event_mention", ())}
    for row in rows.get("event_basin", ()):
        event_id = row["flood_event_id"]
        if events.get(event_id) != row["event_revision"]:
            continue
        verified = row["relation_type"] == "footprint_intersection" and row["footprint_verified"]
        graph.link("AFFECTS" if verified else "EVENT_LOCATION_REF", event_nodes[event_id],
                   basin.get(row["basin_id"]), "event_basin", "flood_event_id event_revision basin_id relation_type method_version",
                   row, _properties(row, "relation_type affected_area_km2 footprint_verified confidence"))
    for row in rows.get("event_evidence", ()):
        event_id = row["flood_event_id"]
        if events.get(event_id) != row["event_revision"]:
            continue
        mention = mentions.get(row["mention_id"])
        doc_key = (mention["document_id"], mention["document_version"]) if mention else None
        doc = documents.get(doc_key)
        if doc is None:
            graph.gaps["event_document_missing"] += 1
            continue
        document = graph.add_node("source_document", "SourceDocumentNode", *doc_key, doc,
                                  _properties(doc, "document_id document_version source_url title"))
        graph.link("MENTIONS", document, event_nodes[event_id], "event_evidence",
                   "flood_event_id event_revision mention_id evidence_role",
                   {**row, "source_object_id": doc.get("object_id")},
                   _properties(mention, "mention_id document_id document_version evidence_start evidence_end"))
