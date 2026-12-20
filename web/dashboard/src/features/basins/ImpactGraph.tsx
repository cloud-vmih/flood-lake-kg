import cytoscape from "cytoscape";
import { Expand, Maximize2, Minus, Plus, X } from "lucide-react";
import { useContext, useEffect, useMemo, useRef, useState } from "react";

import { SimulationNotice } from "./useSimulation";
import { assertTarget, get, type BasinExplanation, type ReleaseTarget } from "../../api/client";

type Rows = BasinExplanation["graph"]["rows"];
const kinds: Record<string, string> = {
  BasinNode: "Lưu vực",
  RiverReachNode: "Đoạn sông",
  FacilityNode: "Công trình",
  RoadEdgeNode: "Đoạn đường",
  CrossingNode: "Điểm giao đường – sông",
  FloodEventNode: "Sự kiện lũ",
};
const colors: Record<string, string> = {
  BasinNode: "#47bffc",
  RiverReachNode: "#80a6ff",
  FacilityNode: "#ffcb77",
  RoadEdgeNode: "#cd9eff",
  CrossingNode: "#f4b888",
  FloodEventNode: "#ff9191",
};
const relations: Record<string, string> = {
  FLOWS_TO: "Chảy về",
  INTERSECTS: "Giao lưu vực",
  LOCATED_IN: "Nằm trong lưu vực",
  AFFECTS: "Liên quan phạm vi đã xác minh",
  ON_ROAD: "Nằm trên đường",
  CROSSES: "Giao với đoạn sông",
  EVENT_LOCATION_REF: "Địa điểm tham chiếu",
};

function GraphCanvas({ rows, selected, choose }: { rows: Rows; selected?: string; choose: (id: string) => void }) {
  const root = useRef<HTMLDivElement>(null);
  const instance = useRef<cytoscape.Core | null>(null);
  const select = useRef(choose);
  select.current = choose;
  useEffect(() => {
    if (!root.current || !rows.length) return;
    const center = rows[0].root;
    const nodes = new Map(rows.map(({ node }) => [node.id, node]));
    for (const { root: parent } of rows) {
      if (!nodes.has(parent.id)) nodes.set(parent.id, {
        ...parent, label: parent.key, kind: parent.kind ?? "BasinNode",
      });
    }
    const edges = new Map(rows.flatMap((row) => row.edges.map((edge) => [edge.id, edge] as const)));
    const graph = cytoscape({
      container: root.current,
      maxZoom: 3,
      minZoom: 0.05,
      elements: [
        ...Array.from(nodes.values(), (node) => ({
          data: { ...node, color: colors[node.kind] ?? "#8da6bf" },
          classes: node.id === center.id ? "focus" : "",
        })),
        ...Array.from(edges.values())
          .filter((edge) => nodes.has(edge.source) && nodes.has(edge.target))
          .map((data) => ({ data })),
      ],
      layout: {
        name: "concentric",
        animate: false,
        padding: 20,
        minNodeSpacing: 42,
        concentric: (node) =>
          node.id() === center.id ? 3 : 2 - (rows.find((r) => r.node.id === node.id())?.depth ?? 1),
        levelWidth: () => 1,
      },
      style: [
        {
          selector: "node",
          style: {
            label: "data(label)",
            width: 13,
            height: 13,
            "background-color": "data(color)",
            color: "#ecf6ff",
            "font-size": 10,
            "text-outline-color": "#0a1727",
            "text-outline-width": 2,
            "text-wrap": "ellipsis",
            "text-max-width": "76px",
            "text-margin-y": -4,
          },
        },
        { selector: "node.focus", style: { "background-color": "#65e3bf", width: 22, height: 22 } },
        { selector: "node.active", style: { "border-width": 3, "border-color": "#fff" } },
        {
          selector: "edge",
          style: {
            width: 1.3,
            "line-color": "#536e8a",
            "target-arrow-color": "#8ca7c4",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
          },
        },
        { selector: "edge.active", style: { width: 2.5, "line-color": "#42c6fc" } },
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
  }, [rows]);

  useEffect(() => {
    const graph = instance.current;
    if (!graph) return;
    graph.elements().removeClass("active");
    if (selected) {
      const node = graph.getElementById(selected);
      node.addClass("active");
      node.connectedEdges().addClass("active");
      graph.fit(node.closedNeighborhood(), 32);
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
}: {
  rows: Rows;
  target?: ReleaseTarget;
  graphVersion: string;
  onSelect: (basin: string) => void;
  onFocus?: (key?: string) => void;
}) {
  const notice = useContext(SimulationNotice);
  const dialog = useRef<HTMLDialogElement>(null);
  const [expanded, setExpanded] = useState(false);
  const [kind, setKind] = useState("");
  const [selected, setSelected] = useState<string>();
  const [links, setLinks] = useState<Record<string, BasinExplanation["graph"] & { truncated?: boolean }>>({});
  const [loading, setLoading] = useState<ReadonlySet<string>>(() => new Set());
  const requests = useRef(new Map<string, AbortController>());
  useEffect(() => {
    const active = requests.current;
    return () => {
      for (const controller of active.values()) controller.abort();
    };
  }, []);
  const rows = useMemo(() => {
    const combined = initialRows.flatMap((row) => {
      const children = links[row.node.id]?.rows ?? [];
      return [
        row,
        ...children.flatMap((child) => [
          { ...child, depth: row.depth + 1 },
          ...(links[child.node.id]?.rows ?? []).map((leaf) => ({ ...leaf, depth: row.depth + 2 })),
        ]),
      ];
    });
    const uniqueRows = new Map<string, Rows[number]>();
    for (const row of combined) {
      uniqueRows.set(JSON.stringify([row.node.id, row.edges.map((edge) => edge.id)]), row);
    }
    return [...uniqueRows.values()];
  }, [initialRows, links]);
  async function openLinks(node: Rows[number]["node"]) {
    if (!target || requests.current.has(node.id)) return;
    const controller = new AbortController();
    requests.current.set(node.id, controller);
    setLoading((current) => new Set([...current, node.id]));
    try {
      const result = await get<ReleaseTarget & { graph: BasinExplanation["graph"] & { truncated?: boolean } }>(
        "impact/graph/links", {
          release_id: target.release_id, target_time: target.target_time, node_kind: node.kind, node_id: node.id,
        }, controller.signal, target.simulation_id);
      assertTarget(target, result);
      if (result.graph.graph_version !== graphVersion) throw new Error("Phiên bản đồ thị đã đổi.");
      if (!controller.signal.aborted) setLinks(current => ({ ...current, [node.id]: result.graph }));
    } catch {
      if (!controller.signal.aborted) setLinks(current => ({
        ...current, [node.id]: { status: "UNAVAILABLE", graph_version: graphVersion, rows: [] },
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

  const filtered = useMemo(() => (kind ? rows.filter((row) => row.node.kind === kind) : rows), [kind, rows]);
  function choose(id?: string) {
    const node = rows.find((row) => row.node.id === id)?.node;
    setSelected(node?.id);
    onFocus?.(node?.key);
    if (node?.kind === "BasinNode") {
      dialog.current?.close();
      onSelect(node.key);
    }
  }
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
          <option value="">Tất cả ({rows.length})</option>
          {[...new Set(rows.map((row) => row.node.kind))].map((type) => (
            <option key={type} value={type}>
              {kinds[type] ?? type} ({rows.filter((row) => row.node.kind === type).length})
            </option>
          ))}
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
      <GraphCanvas rows={filtered} selected={selected} choose={choose} />
      <div className="graph-directory">
        <p>Chọn nút để xem bằng chứng. Mũi tên biểu thị chiều quan hệ.</p>
        <ul className="graph-relations">
          {filtered.map(({ node, edges, depth }) => (
            <li key={node.id + edges.map((edge) => edge.id).join()}>
              <button aria-pressed={selected === node.id} onClick={() => choose(node.id)}>
                <span style={{ color: colors[node.kind] }}>{kinds[node.kind] ?? node.kind}</span>
                <strong>{node.label}</strong>
                <span>
                  {edges.map((edge) => relations[edge.label] ?? edge.label).join(" → ")}
                  {depth > 1 && " · " + depth + " bước"}
                </span>
              </button>
              {selected === node.id && target && !target.release_id.startsWith("preview-")
                && (node.kind === "RoadEdgeNode" || node.kind === "CrossingNode") && (
                <>
                  {links[node.id]?.status === "OK"
                    ? <button onClick={() => closeLinks(node.id)}>Thu gọn liên kết</button>
                    : <button disabled={loading.has(node.id)} onClick={() => void openLinks(node)}>
                        {loading.has(node.id) ? "Đang tải liên kết…" : "Xem liên kết"}
                      </button>}
                  {links[node.id]?.status === "UNAVAILABLE" && <small>Chưa đọc được liên kết. Có thể thử lại.</small>}
                  {links[node.id]?.status === "OK" && !links[node.id].rows.length && <small>Không có liên kết trong phiên bản này.</small>}
                  {links[node.id]?.truncated && <small>Đang hiện tối đa 80 liên kết.</small>}
                </>
              )}
              {selected === node.id &&
                edges.map(
                  (edge) => edge.evidence_id && <small key={edge.id}>Bằng chứng {edge.evidence_id}</small>,
                )}
            </li>
          ))}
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
