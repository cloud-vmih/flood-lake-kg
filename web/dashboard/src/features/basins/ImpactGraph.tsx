import cytoscape from "cytoscape";
import { Expand, Maximize2, Minus, Plus, X } from "lucide-react";
import { useContext, useEffect, useMemo, useRef, useState } from "react";

import { SimulationNotice } from "./useSimulation";
import { assertTarget, get, isPreview, readPreview, type BasinExplanation, type BasinGeometry, type ReleaseTarget } from "../../api/client";
import { basinPriority, levels } from "./priority";
import {
  networkNodes, nodeKinds, nodeTitle, predicates, type GraphRows as Rows,
  type GraphLocations, type GraphNode, type VisibleNetwork,
} from "./impactNetwork";
type LinkedGraph = BasinExplanation["graph"] & { truncated?: boolean };
type LinkResult = ReleaseTarget & { graph: LinkedGraph; locations?: GraphLocations };
type Branch = LinkedGraph & { locations?: GraphLocations; nextOffset: number };
const linkActions: Record<string, string> = {
  RoadEdgeNode: "Xem điểm giao", CrossingNode: "Xem đoạn sông",
  BasinNode: "Mở nhánh lưu vực", RiverReachNode: "Mở nhánh sông",
  FacilityNode: "Mở nhánh công trình", SettlementNode: "Mở nhánh dân cư",
  AccessPointNode: "Mở nhánh tiếp cận", FloodEventNode: "Mở nhánh sự kiện",
};

function GraphCanvas({ rows, priority, selected, choose }: {
  rows: Rows; priority: Map<string, keyof typeof levels>; selected?: string; choose: (id: string) => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const instance = useRef<cytoscape.Core | null>(null);
  const select = useRef(choose);
  select.current = choose;
  useEffect(() => {
    if (!root.current || !rows.length) return;
    const center = rows[0].root;
    const nodes = networkNodes(rows);
    const edges = new Map(rows.flatMap((row) => row.edges.map((edge) => [edge.id, edge] as const)));
    const graph = cytoscape({
      container: root.current,
      maxZoom: 3,
      minZoom: 0.05,
      elements: [
        ...Array.from(nodes.values(), (node) => {
          const level = node.kind === "BasinNode" ? priority.get(node.key) : undefined;
          return {
            data: { ...node, label: nodeTitle(node), color: nodeKinds[node.kind]?.color ?? "#8da6bf",
              priorityColor: level ? levels[level].color : "#eefaff" },
            classes: [node.id === center.id ? "focus" : "", level ? "has-priority" : ""].join(" "),
          };
        }),
        ...Array.from(edges.values())
          .filter((edge) => nodes.has(edge.source) && nodes.has(edge.target))
          .map((edge) => ({
            data: { ...edge, caption: predicates[edge.label] ?? edge.label },
            classes: edge.label === "FLOWS_TO" || edge.label === "RIVER_FLOWS_TO" ? "flow" : "",
          })),
      ],
      layout: {
        name: "concentric",
        animate: false,
        padding: 20,
        minNodeSpacing: 72,
        concentric: (node) =>
          node.id() === center.id ? 3 : 2 - (rows.find((r) => r.node.id === node.id())?.depth ?? 1),
        levelWidth: () => 1,
      },
      style: [
        {
          selector: "node",
          style: {
            label: "data(label)",
            width: 22,
            height: 22,
            "background-color": "data(color)",
            color: "#ecf6ff",
            "font-size": 13,
            "text-outline-color": "#0a1727",
            "text-outline-width": 2,
            "text-wrap": "ellipsis",
            "text-max-width": "135px",
            "text-margin-y": -7,
          },
        },
        { selector: "node.focus", style: { "border-width": 3, "border-color": "#eefaff", width: 34, height: 34 } },
        { selector: "node.has-priority", style: { "border-width": 4, "border-color": "data(priorityColor)" } },
        { selector: "node.active", style: { "underlay-color": "#f4fcff", "underlay-opacity": 0.4, "underlay-padding": 6 } },
        {
          selector: "edge",
          style: {
            width: 2.2,
            "line-color": "#718aa8",
            "target-arrow-color": "#a5bfd9",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
          },
        },
        { selector: "edge.flow", style: { width: 3, "line-color": "#60d9b7", "target-arrow-color": "#60d9b7" } },
        { selector: "edge.active, edge.flow", style: {
          label: "data(caption)", color: "#e6f4ff", "font-size": 11,
          "text-background-color": "#122338", "text-background-opacity": 0.95, "text-background-padding": "3px",
        } },
      ],
    });
    instance.current = graph;
    graph.on("tap", "node", (event) => select.current(event.target.id()));
    const observer = new ResizeObserver(() => graph.resize().fit(undefined, 22));
    observer.observe(root.current);
    return () => {
      instance.current = null;
      observer.disconnect();
      graph.destroy();
    };
  }, [rows, priority]);

  useEffect(() => {
    const graph = instance.current;
    if (!graph) return;
    graph.elements().removeClass("active");
    if (selected) {
      const node = graph.getElementById(selected);
      node.addClass("active");
      node.connectedEdges().addClass("active");
    }
  }, [rows, selected]);

  function zoom(factor: number) {
    const graph = instance.current;
    if (graph)
      graph.zoom({
        level: graph.zoom() * factor,
        renderedPosition: { x: graph.width() / 2, y: graph.height() / 2 },
      });
  }
  return (
    <div className="graph-frame">
      <div ref={root} className="impact-graph" aria-label="Đồ thị quan hệ đã ghim theo release" />
      <div className="graph-tools">
        <button aria-label="Phóng to đồ thị" onClick={() => zoom(1.4)}>
          <Plus size={15} />
        </button>
        <button aria-label="Thu nhỏ đồ thị" onClick={() => zoom(1 / 1.4)}>
          <Minus size={15} />
        </button>
        <button aria-label="Vừa khung" onClick={() => instance.current?.fit(undefined, 22)}>
          <Expand size={15} />
        </button>
      </div>
    </div>
  );
}

export default function ImpactGraph({
  rows: initialRows,
  target,
  graphVersion,
  onSelect,
  onFocus,
  locations: initialLocations,
  onNetwork,
  mapSelection,
  basinGeometry,
}: {
  rows: Rows;
  target?: ReleaseTarget;
  graphVersion: string;
  onSelect: (basin: string) => void;
  onFocus?: (key?: string) => void;
  locations?: GraphLocations;
  onNetwork?: (network: VisibleNetwork) => void;
  mapSelection?: { id: string };
  basinGeometry?: BasinGeometry | null;
}) {
  const notice = useContext(SimulationNotice);
  const dialog = useRef<HTMLDialogElement>(null);
  const [expanded, setExpanded] = useState(false);
  const [kind, setKind] = useState("");
  const [relation, setRelation] = useState("");
  const [selected, setSelected] = useState<string>();
  const [links, setLinks] = useState<Record<string, Branch>>({});
  const [loading, setLoading] = useState<ReadonlySet<string>>(() => new Set());
  const requests = useRef(new Map<string, AbortController>());
  useEffect(() => {
    const active = requests.current;
    return () => {
      for (const controller of active.values()) controller.abort();
    };
  }, []);
  const rows = useMemo(() => {
    const combined = [...initialRows];
    const depths = new Map(initialRows.flatMap(row => [[row.root.id, 0], [row.node.id, row.depth]] as const));
    const queue = [...depths.keys()];
    for (let index = 0; index < queue.length; index++) {
      const parent = queue[index];
      for (const row of links[parent]?.rows ?? []) {
        const depth = (depths.get(parent) ?? 0) + 1;
        combined.push({ ...row, depth });
        if (!depths.has(row.node.id)) {
          depths.set(row.node.id, depth);
          queue.push(row.node.id);
        }
      }
    }
    return combined;
  }, [initialRows, links]);
  async function openLinks(node: GraphNode, offset = 0) {
    if (!target || requests.current.has(node.id)) return;
    const controller = new AbortController();
    requests.current.set(node.id, controller);
    setLoading((current) => new Set([...current, node.id]));
    choose(node.id);
    try {
      const subject = { node_kind: node.kind, node_id: node.id };
      const result = isPreview(target)
        ? await readPreview<LinkResult>(target, { action: "graph-links", ...subject, offset }, controller.signal)
        : await get<LinkResult>("impact/graph/links", {
            release_id: target.release_id, target_time: target.target_time, ...subject, offset: String(offset),
          }, controller.signal, target.simulation_id);
      assertTarget(target, result);
      if (result.graph.graph_version !== graphVersion) throw new Error("Phiên bản đồ thị đã đổi.");
      if (!controller.signal.aborted) setLinks(current => {
        const prior = offset ? current[node.id] : undefined;
        return { ...current, [node.id]: {
          ...result.graph,
          rows: [...(prior?.rows ?? []), ...result.graph.rows],
          nextOffset: offset + result.graph.rows.length,
          locations: { type: "FeatureCollection",
            features: [...(prior?.locations?.features ?? []), ...(result.locations?.features ?? [])] },
        } };
      });
    } catch {
      if (!controller.signal.aborted) setLinks(current => ({
        ...current, [node.id]: { ...(current[node.id] ?? { graph_version: graphVersion, rows: [], nextOffset: 0 }),
          status: "UNAVAILABLE" },
      }));
    } finally {
      requests.current.delete(node.id);
      if (!controller.signal.aborted) {
        setLoading((current) => {
          const next = new Set(current);
          next.delete(node.id);
          return next;
        });
      }
    }
  }
  function closeLinks(id: string) {
    setLinks(current => {
      const next = { ...current };
      delete next[id];
      return next;
    });
  }

  const relationTypes = [...new Set(rows.flatMap(({ edges }) => edges.map(({ label }) => label)))].sort();
  const activeRelation = relationTypes.includes(relation) ? relation : "";
  const filtered = useMemo(() => {
    const byKind = kind ? rows.filter((row) => row.node.kind === kind) : rows;
    if (!activeRelation) return byKind;
    return byKind.flatMap(row => {
      const edges = row.edges.filter(edge => edge.label === activeRelation);
      return edges.length ? [{ ...row, edges }] : [];
    });
  }, [kind, activeRelation, rows]);
  const nodes = useMemo(() => networkNodes(rows), [rows]);
  const titleFor = (id: string) => {
    const node = nodes.get(id);
    return node ? nodeTitle(node) : id;
  };
  const priority = useMemo(() => new Map(basinGeometry?.features.map(({ properties }) =>
    [properties.basin_id, basinPriority(properties)])), [basinGeometry]);
  const locations = useMemo<GraphLocations>(() => ({
    type: "FeatureCollection",
    features: [...(initialLocations?.features ?? []),
      ...Object.values(links).flatMap(link => link.locations?.features ?? [])],
  }), [initialLocations, links]);
  useEffect(() => onNetwork?.({ rows: filtered, locations, focusId: selected ?? initialRows[0]?.root.id }),
    [onNetwork, filtered, locations, selected, initialRows]);

  const directory = new Map<string, Rows[number]>();
  for (const row of filtered) {
    const prior = directory.get(row.node.id);
    if (prior) {
      const edges = new Map([...prior.edges, ...row.edges].map(edge => [edge.id, edge]));
      directory.set(row.node.id, { ...prior, edges: [...edges.values()] });
    } else directory.set(row.node.id, row);
  }
  const root = initialRows[0]?.root;
  const origin = root && nodes.get(root.id);
  if (root && origin && !kind && !activeRelation && !directory.has(origin.id)) {
    directory.set(origin.id, { root, node: origin, depth: 0, edges: [] });
  }
  const edgeCount = new Set(filtered.flatMap(row => row.edges.map(edge => edge.id))).size;
  const visibleKinds = [...new Set([...networkNodes(filtered).values()].map(node => node.kind))];
  function choose(id?: string) {
    const node = id ? nodes.get(id) : undefined;
    setSelected(node?.id);
    onFocus?.(node?.key);
  }
  function browse(id: string) {
    choose(id);
    const node = nodes.get(id);
    if (node && Object.hasOwn(linkActions, node.kind) && links[id]?.status !== "OK") {
      setKind("");
      setRelation("");
      void openLinks(node);
    }
  }
  const browseNode = useRef(browse);
  browseNode.current = browse;
  useEffect(() => {
    if (mapSelection) browseNode.current(mapSelection.id);
  }, [mapSelection]);

  const graph = filtered.length > 0
    ? <GraphCanvas rows={filtered} priority={priority} selected={selected} choose={browse} />
    : <p role="status">Không có quan hệ khớp bộ lọc.</p>;
  const content = (
    <div className="graph-content">
      <div className="graph-toolbar">
        <select
          aria-label="Loại đối tượng"
          value={kind}
          onChange={(event) => {
            setKind(event.target.value);
            choose();
          }}
        >
          <option value="">Tất cả ({nodes.size})</option>
          {[...new Set([...nodes.values()].map(node => node.kind))].map((type) => (
            <option key={type} value={type}>
              {nodeKinds[type]?.label ?? type}
            </option>
          ))}
        </select>
        <select aria-label="Loại quan hệ" value={activeRelation} onChange={(event) => {
          setRelation(event.target.value);
          choose();
        }}>
          <option value="">Mọi quan hệ</option>
          {relationTypes.map(type => <option key={type} value={type}>{predicates[type] ?? type}</option>)}
        </select>
        {expanded ? (
          <button onClick={() => dialog.current?.close()}>
            <X size={15} /> Đóng
          </button>
        ) : (
          <button
            aria-label="Mở rộng đồ thị"
            onClick={() => {
              dialog.current?.showModal();
              setExpanded(true);
            }}
          >
            <Maximize2 size={14} /> Phóng to
          </button>
        )}
      </div>
      {graph}
      <div className="graph-directory">
        <p className="graph-summary"><strong>{networkNodes(filtered).size} nút · {edgeCount} quan hệ</strong>
          {origin && <> · Gốc {nodeTitle(origin)}</>}</p>
        <div className="graph-legend" aria-label="Loại nút trong đồ thị">
          {visibleKinds.map(type => <span key={type}>
            <i style={{ background: nodeKinds[type]?.color }} />{nodeKinds[type]?.label ?? type}
          </span>)}
        </div>
        <p>Bấm nút để nối thêm nhánh. Mũi tên xanh lá chỉ chiều dòng chảy. Viền lưu vực theo mức ưu tiên của mốc đang xem.</p>
        <ul className="graph-relations">
          {[...directory.values()].map(({ node, edges, depth }) => {
            const level = node.kind === "BasinNode" ? priority.get(node.key) : undefined;
            return (
            <li key={node.id}>
              <button aria-pressed={selected === node.id} onClick={() => choose(node.id)}>
                <span style={{ color: nodeKinds[node.kind]?.color }}>{nodeKinds[node.kind]?.label ?? node.kind}</span>
                <strong title={node.key}>{nodeTitle(node)}</strong>
                {level && <span>{levels[level].label}</span>}
                <span>
                  {[...new Set(edges.map((edge) => predicates[edge.label] ?? edge.label))].join(" · ")}
                  {depth > 1 && " · " + depth + " bước"}
                </span>
              </button>
              {target && Object.hasOwn(linkActions, node.kind) && (
                <>
                  {links[node.id]?.status === "OK"
                    ? <button className="graph-link-action" onClick={() => closeLinks(node.id)}>Thu gọn liên kết</button>
                    : <button className="graph-link-action" disabled={loading.has(node.id)}
                        onClick={() => { setKind(""); setRelation(""); void openLinks(node); }}>
                        {loading.has(node.id) ? "Đang tải liên kết…" : linkActions[node.kind]}
                      </button>}
                  {links[node.id]?.status === "UNAVAILABLE" && <small>Chưa đọc được liên kết. Có thể thử lại.</small>}
                  {links[node.id]?.status === "OK" && !links[node.id].rows.length && <small>Không có liên kết trong phiên bản này.</small>}
                  {links[node.id]?.truncated && <button className="graph-link-action" disabled={loading.has(node.id)}
                    onClick={() => void openLinks(node, links[node.id].nextOffset)}>Tải thêm quan hệ</button>}
                </>
              )}
              {selected === node.id && <>
                {node.kind === "BasinNode" && node.id !== origin?.id && <button className="graph-link-action"
                  onClick={() => { dialog.current?.close(); onSelect(node.key); }}>Đặt làm lưu vực gốc</button>}
                {edges.map(edge => <small key={edge.id}>
                  {titleFor(edge.source)} →{" "}
                  {predicates[edge.label] ?? edge.label} →{" "}
                  {titleFor(edge.target)}
                  {edge.evidence_id && <> · Bằng chứng {edge.evidence_id}</>}
                </small>)}
              </>}
            </li>
            );
          })}
        </ul>
      </div>
    </div>
  );
  return (
    <>
      {!expanded && content}
      <dialog className="graph-dialog" aria-label="Đồ thị quan hệ" ref={dialog} onClose={() => setExpanded(false)}>
        {expanded && notice && <strong className="sim-banner">{notice}</strong>}
        {expanded && content}
      </dialog>
    </>
  );
}
