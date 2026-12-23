import type { Feature, FeatureCollection, Geometry, Position } from "geojson";
import { useMemo, useState } from "react";

import type { BasinExplanation, BasinGeometry } from "../../api/client";
import { basinPriority, levels } from "./priority";

export type GraphRows = BasinExplanation["graph"]["rows"];
type GraphEdge = GraphRows[number]["edges"][number];
export type GraphNode = GraphRows[number]["node"];
export type GraphLocations = FeatureCollection<Geometry, { node_id: string }>;
export type VisibleNetwork = { rows: GraphRows; locations?: GraphLocations; focus?: GraphNode };
export type GraphFilters = { kind: string; relation: string };

export const nodeKinds: Record<string, { label: string; color: string }> = {
  BasinNode: { label: "Lưu vực", color: "#63e0bb" },
  RoadEdgeNode: { label: "Đoạn đường", color: "#cea7ff" },
  RiverReachNode: { label: "Đoạn sông", color: "#7db8ff" },
  CrossingNode: { label: "Điểm giao đường – sông", color: "#ffad72" },
  FacilityNode: { label: "Công trình", color: "#f8d475" },
  SettlementNode: { label: "Khu dân cư", color: "#fcaacb" },
  AccessPointNode: { label: "Điểm tiếp cận", color: "#9bd5e4" },
  FloodEventNode: { label: "Sự kiện lũ", color: "#ff9191" },
  SourceDocumentNode: { label: "Nguồn ghi nhận", color: "#aebed2" },
};

export const predicates: Record<string, string> = {
  FLOWS_TO: "Chảy về",
  RIVER_FLOWS_TO: "Nối về hạ lưu",
  INTERSECTS: "Giao lưu vực",
  LOCATED_IN: "Nằm trong lưu vực",
  AFFECTS: "Liên quan phạm vi đã xác minh",
  ON_ROAD: "Nằm trên đường",
  CROSSES: "Giao với đoạn sông",
  HAS_ACCESS_POINT: "Có điểm tiếp cận",
  SNAPPED_TO: "Nối vào đường",
  EVENT_LOCATION_REF: "Địa điểm tham chiếu",
  MENTIONS: "Đề cập",
};

export function nodeTitle(node: GraphNode) {
  if (node.kind === "BasinNode") return "Lưu vực " + node.key;
  return node.label === node.key && node.key.length > 25
    ? (nodeKinds[node.kind]?.label ?? "Đối tượng") + " " + node.key.slice(-8)
    : node.label;
}

export function flowDirection(edge: GraphEdge, focusId?: string) {
  if (edge.label !== "FLOWS_TO" && edge.label !== "RIVER_FLOWS_TO") return undefined;
  if (edge.target === focusId) return "upstream";
  if (edge.source === focusId) return "downstream";
  return "flow";
}

export function relationshipLabel(edge: GraphEdge, focusId?: string) {
  const direction = flowDirection(edge, focusId);
  return direction === "upstream" ? "Từ thượng lưu"
    : direction === "downstream" ? "Về hạ lưu"
      : predicates[edge.label] ?? edge.label;
}

export function networkNodes(rows: GraphRows) {
  const nodes = new Map(rows.map(({ node }) => [node.id, node]));
  for (const { root } of rows) {
    if (!nodes.has(root.id)) nodes.set(root.id, { ...root, kind: root.kind ?? "BasinNode", label: root.key });
  }
  return nodes;
}

function anchor(geometry: Geometry): Position | undefined {
  if (geometry.type === "Point") return geometry.coordinates;
  if (geometry.type === "MultiPoint" || geometry.type === "LineString") {
    return geometry.coordinates[Math.floor(geometry.coordinates.length / 2)];
  }
  if (geometry.type === "MultiLineString") {
    return anchor({ type: "LineString", coordinates: geometry.coordinates[0] ?? [] });
  }
  const ring = geometry.type === "Polygon" ? geometry.coordinates[0]
    : geometry.type === "MultiPolygon" ? geometry.coordinates[0]?.[0] : undefined;
  if (!ring?.length) return undefined;
  const bounds = ring.reduce(([west, south, east, north], [x, y]) =>
    [Math.min(west, x), Math.min(south, y), Math.max(east, x), Math.max(north, y)],
  [Infinity, Infinity, -Infinity, -Infinity]);
  return [(bounds[0] + bounds[2]) / 2, (bounds[1] + bounds[3]) / 2];
}

export function useImpactMap(basins: BasinGeometry | null, network?: VisibleNetwork) {
  const [kind, setKind] = useState("");
  const map = useMemo(() => networkMap(basins, network, kind), [basins, network, kind]);
  return { map, setKind };
}

function networkMap(basins: BasinGeometry | null, network: VisibleNetwork | undefined, kind: string) {
  if (!network) return undefined;
  const nodes = networkNodes(network.rows);
  const focus = network.focus ?? nodes.get(network.rows[0]?.root.id ?? "");
  if (!focus) return undefined;
  nodes.set(focus.id, focus);
  const raw = new Map(network.locations?.features.map(feature => [feature.properties.node_id, feature.geometry]));
  const polygons = new Map(basins?.features.map(feature => [feature.properties.basin_id, feature]));
  const edges = new Map(network.rows.flatMap(row => row.edges.map(edge => [edge.id, edge] as const)));
  const points = new Map<string, { node: GraphNode; point: Position }>();
  const counts = new Map<string, number>();
  for (const [id, node] of nodes) {
    const basin = node.kind === "BasinNode" ? polygons.get(node.key) : undefined;
    const geometry = basin?.geometry ?? raw.get(id);
    if (!geometry) continue;
    const point = anchor(geometry);
    if (!point) continue;
    points.set(id, { node, point });
    if (id !== focus.id) counts.set(node.kind, (counts.get(node.kind) ?? 0) + 1);
  }
  if (kind && !counts.has(kind)) counts.set(kind, 0);
  const kinds = Array.from(counts, ([value, count]) => ({
    value, count, label: nodeKinds[value]?.label ?? value,
  })).sort((a, b) => a.label.localeCompare(b.label, "vi"));
  const anchors = new Map<string, Position>();
  const features: Feature[] = [];
  for (const [id, { node, point }] of points) {
    if (kind && id !== focus.id && node.kind !== kind) continue;
    anchors.set(id, point);
    const basin = node.kind === "BasinNode" ? polygons.get(node.key) : undefined;
    const level = basin && levels[basinPriority(basin.properties)];
    const properties = {
      node_id: id, name: nodeTitle(node), focused: id === focus.id,
      color: level?.color ?? nodeKinds[node.kind]?.color ?? "#aebed2",
      priority_label: level?.label,
    };
    features.push({ type: "Feature", geometry: { type: "Point", coordinates: point }, properties });
  }
  for (const edge of edges.values()) {
    const from = anchors.get(edge.source), to = anchors.get(edge.target);
    if (!from || !to) continue;
    const direction = flowDirection(edge, focus.id);
    const properties = {
      name: relationshipLabel(edge, focus.id), graph_link: true, flow: Boolean(direction), flow_direction: direction,
    };
    features.push({
      type: "Feature", geometry: { type: "LineString", coordinates: [from, to] },
      properties,
    });
    if (direction) {
      const dx = to[0] - from[0], dy = to[1] - from[1];
      const size = Math.min(0.12, 0.007 / (Math.hypot(dx, dy) || 1));
      const tip = [from[0] + 0.65 * dx, from[1] + 0.65 * dy];
      const left = [tip[0] - size * (dx + 0.55 * dy), tip[1] - size * (dy - 0.55 * dx)];
      const right = [tip[0] - size * (dx - 0.55 * dy), tip[1] - size * (dy + 0.55 * dx)];
      features.push({ type: "Feature", properties: { ...properties, arrow: true },
        geometry: { type: "LineString", coordinates: [left, tip, right] } });
    }
  }
  const data: FeatureCollection = { type: "FeatureCollection", features };
  return {
    data, focus: nodeTitle(focus), pointCount: anchors.size, total: points.size, kinds, activeKind: kind,
    hasMatchingNodes: !kind || Boolean(counts.get(kind)),
  };
}
