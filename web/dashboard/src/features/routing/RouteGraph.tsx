import { lazy, Suspense, useEffect, useState } from "react";
import { assertTarget, isPreview, readPreview, simulationHeaders, type BasinExplanation, type RoutingResult } from "../../api/client";

const ImpactGraph = lazy(() => import("../basins/ImpactGraph"));

export function RouteGraph({ result }: { result: RoutingResult }) {
  const path = result.risk_aware ?? result.baseline;
  const entries = path?.basin_evidence ?? [];
  const [basin, setBasin] = useState("");
  const [open, setOpen] = useState(false);
  const selected = entries.find((entry) => entry.basin_id === basin) ?? entries[0];
  const [state, setState] = useState<{
    key: string; graph?: BasinExplanation["graph"]; error?: boolean;
  }>();
  const { release_id, target_time, graph_version, simulation_id, live_scope_id } = result;
  const targetBasin = selected?.basin_id;
  const routeEdges = (path?.ordered_edge_refs ?? []).map(({ edge_id }) => edge_id);
  const sampleSize = Math.min(12, routeEdges.length);
  const sample = Array.from({ length: sampleSize }, (_, index) => routeEdges[Math.floor(index * routeEdges.length / sampleSize)]);
  const roads = [...new Set(selected?.road_edge_ids ?? sample)].join(",");
  const key = [simulation_id, live_scope_id, release_id, target_time, graph_version, targetBasin, roads].join("/");
  useEffect(() => {
    if (!open || !roads) return;
    const controller = new AbortController();
    const query = new URLSearchParams({ release_id, target_time });
    roads.split(",").forEach((road) => query.append("road_edge_ids", road));
    const root = targetBasin ? "basins/" + encodeURIComponent(targetBasin) + "/" : "";
    const target = { release_id, target_time, graph_version, simulation_id, live_scope_id };
    const pending = isPreview(target) ? readPreview<BasinExplanation>(target, {
      action: "route-graph", basin_id: targetBasin, road_edge_ids: roads.split(","),
    }, controller.signal) : fetch("/api/v1/impact/" + root + "route-graph?" + query, { signal: controller.signal, headers: simulationHeaders(simulation_id) })
      .then((response) => {
        if (!response.ok) throw new Error("Không đọc được đồ thị theo tuyến");
        return response.json();
      });
    pending
      .then(data => {
        assertTarget(target, data);
        const { graph } = data;
        if (graph_version && graph.graph_version !== graph_version) throw new Error("Khác phiên bản đồ thị");
        if (!controller.signal.aborted) setState({ key, graph });
      })
      .catch(() => { if (!controller.signal.aborted) setState({ key, error: true }); });
    return () => controller.abort();
  }, [open, key, release_id, target_time, graph_version, targetBasin, roads]);
  if (!roads) return null;
  const entry = state?.key === key ? state : undefined;
  return <details className="route-evidence" onToggle={(event) => setOpen(event.currentTarget.open)}>
    <summary>Đồ thị {result.risk_aware ? "tuyến chính" : "tuyến đối chứng"} và lưu vực</summary>
    {selected ? <label>Lưu vực cảnh báo giao các cạnh trên tuyến
      <select value={selected.basin_id} onChange={(event) => setBasin(event.target.value)}>
        {entries.map((entry) => <option key={entry.basin_id} value={entry.basin_id}>
          {entry.basin_id} · {entry.priority === "PRIORITY_REVIEW" ? "Ưu tiên rà soát" : "Theo dõi"}
        </option>)}
      </select>
    </label> : <p className="muted">Hiển thị các quan hệ của một mẫu tối đa 12 cạnh trên tuyến.</p>}
    {open && (entry?.error || entry?.graph?.status === "UNAVAILABLE" ? <p>Chưa đọc được đồ thị của release này.</p>
      : !entry ? <p role="status">Đang đọc quan hệ đường và lưu vực…</p>
      : entry.graph?.rows.length ? <Suspense fallback={<p>Đang tải đồ thị…</p>}>
        <ImpactGraph rows={entry.graph.rows} graphVersion={entry.graph.graph_version}
          target={{ release_id, target_time, graph_version, simulation_id, live_scope_id }} onSelect={setBasin} />
      </Suspense> : <p>Chưa tìm thấy quan hệ giao lưu vực cho các cạnh đã chọn.</p>)}
  </details>;
}
