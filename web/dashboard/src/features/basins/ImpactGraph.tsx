import cytoscape from "cytoscape";
import { useEffect, useRef } from "react";

import type { BasinExplanation } from "../../api/client";

export default function ImpactGraph({ rows, onSelect }: {
  rows: BasinExplanation["graph"]["rows"];
  onSelect: (basin: string) => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const select = useRef(onSelect);
  select.current = onSelect;
  useEffect(() => {
    if (!root.current || !rows.length) return;
    const byNode = new Map<string, { id: string; label: string; key: string; kind: string }>();
    const byEdge = new Map<string, { id: string; source: string; target: string }>();
    for (const row of rows) {
      byNode.set(row.root.id, { ...row.root, label: row.root.key, kind: "BasinNode" });
      byNode.set(row.node.id, row.node);
      for (const edge of row.edges) byEdge.set(edge.id, edge);
    }
    const graph = cytoscape({
      container: root.current, maxZoom: 2.2, minZoom: 0.3, wheelSensitivity: 0.55,
      elements: [
        ...Array.from(byNode.values(), (data) => ({ data, classes: data.id === rows[0].root.id ? "focus" : "" })),
        ...Array.from(byEdge.values()).filter((edge) => byNode.has(edge.source) && byNode.has(edge.target))
          .map((data) => ({ data })),
      ],
      layout: { name: "cose", animate: false, randomize: false, padding: 18 },
      style: [
        { selector: "node", style: { label: "data(label)", width: 13, height: 13,
          "background-color": "#64acc3", color: "#e9f1f3", "font-size": 9,
          "text-wrap": "ellipsis", "text-max-width": "76px", "text-margin-y": -3 } },
        { selector: 'node[kind="FacilityNode"]', style: { "background-color": "#e6ba73" } },
        { selector: "node.focus", style: { "background-color": "#85d9c4", width: 23, height: 23 } },
        { selector: "edge", style: { width: 1, "line-color": "#567280",
          "target-arrow-color": "#9fb7be", "target-arrow-shape": "triangle", "curve-style": "bezier" } },
      ],
    });
    graph.on("tap", "node", (event) => {
      if (event.target.data("kind") === "BasinNode") select.current(event.target.data("key"));
    });
    const observer = new ResizeObserver(() => graph.resize());
    observer.observe(root.current);
    return () => { observer.disconnect(); graph.destroy(); };
  }, [rows]);
  return <div ref={root} className="impact-graph" aria-label="Đồ thị quan hệ đã ghim theo release" />;
}
