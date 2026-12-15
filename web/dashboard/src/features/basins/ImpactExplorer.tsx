import { lazy, Suspense, useEffect, useState } from "react";

import { explainBasin, type BasinExplanation, type GraphMode, type ReleaseTarget } from "../../api/client";

const ImpactGraph = lazy(() => import("./ImpactGraph"));
const kinds: Record<string, string> = {
  BasinNode: "Lưu vực", RiverReachNode: "Đoạn sông", FacilityNode: "Công trình",
  RoadEdgeNode: "Đoạn đường", FloodEventNode: "Sự kiện lũ",
};
const relations: Record<string, string> = {
  FLOWS_TO: "Chảy về", INTERSECTS: "Giao lưu vực", LOCATED_IN: "Nằm trong lưu vực",
  AFFECTS: "Liên quan footprint đã xác minh", EVENT_LOCATION_REF: "Địa điểm tham chiếu",
};

export function useExplanation(target: ReleaseTarget | null, basin: string, active: boolean) {
  const [mode, setMode] = useState<GraphMode>("nearby");
  const [hops, setHops] = useState(1);
  const id = target?.release_id;
  const time = target?.target_time;
  const [result, setResult] = useState<{ key: string; data?: BasinExplanation; error?: string } | null>(null);
  const key = JSON.stringify([id, time, basin, mode, hops]);
  useEffect(() => {
    if (!id || !time || !basin || !active) return;
    const controller = new AbortController();
    explainBasin({ release_id: id, target_time: time }, basin, mode, hops, controller.signal)
      .then((data) => { if (!controller.signal.aborted) setResult({ key, data }); })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) setResult({ key, error: error instanceof Error ? error.message : "Chưa đọc được đồ thị." });
      });
    return () => controller.abort();
  }, [active, basin, id, key, time, mode, hops]);
  const current = active && result?.key === key ? result : null;
  return { ...current, mode, setMode, hops, setHops, loading: active && !!target && !!basin && !current };
}

export function ImpactExplorer({ explanation, basin, target, onSelect }: {
  explanation: ReturnType<typeof useExplanation>;
  basin: string;
  target: ReleaseTarget | null;
  onSelect: (id: string) => void;
}) {
  const { data, mode, hops, setMode, setHops, loading, error } = explanation;
  const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
  return <aside className="basin-panel" aria-label="Tác động và đồ thị tri thức">
    <h2>Tác động và đồ thị</h2>
    {!target ? <p className="muted">Mốc này chưa có release tác động.</p>
      : !basin ? <p className="muted">Chọn một lưu vực để xem các quan hệ và đối tượng liên quan.</p> : <>
        <div className="window-tabs" role="group" aria-label="Quan hệ đồ thị">
          {([["nearby", "Liên quan"], ["upstream", "Thượng lưu"], ["downstream", "Hạ lưu"]] as const)
            .map(([value, label]) => <button key={value} type="button" aria-pressed={mode === value}
              onClick={() => setMode(value)}>{label}</button>)}
        </div>
        {mode !== "nearby" && <label className="timeline-label">Số bước
          <select value={hops} onChange={(e) => setHops(Number(e.target.value))}>
            <option value={1}>1</option><option value={2}>2</option>
          </select>
        </label>}
      </>}
    {loading && <p role="status">Đang đọc graph đã ghim…</p>}
    {error && <p role="alert" className="error">{error}</p>}
    {data && <>
      <dl className="measurements">
        <div><dt>Dân số phơi nhiễm ước tính</dt><dd>{data.impact.population_estimate == null ? "—" : number.format(data.impact.population_estimate)}</dd></div>
        <div><dt>Công trình</dt><dd>{data.impact.facility_count ?? "—"}</dd></div>
        <div><dt>Vị trí qua sông</dt><dd>{data.impact.crossing_count ?? "—"}</dd></div>
        <div><dt>Chiều dài đường</dt><dd>{data.impact.road_length_m == null ? "—" : number.format(data.impact.road_length_m / 1000) + " km"}</dd></div>
      </dl>
      <p className="muted">Tác động dùng cửa sổ đánh giá chính của release.</p>
      <p className="muted">Graph <code>{data.graph.graph_version.slice(-12)}</code> · Lưu vực {basin}</p>
      {data.graph.status === "OK" && data.graph.rows.length > 0 && <Suspense fallback={<p>Đang tải đồ thị…</p>}>
        <ImpactGraph rows={data.graph.rows} onSelect={onSelect} />
      </Suspense>}
      {data.graph.status !== "OK" ? <p role="status">Graph được ghim chưa đọc được. Số liệu phơi nhiễm đang hiển thị từ Gold.</p>
        : data.graph.rows.length === 0 ? <p className="muted">Không có quan hệ trong phạm vi truy vấn.</p>
        : <ul className="graph-relations">
          {data.graph.rows.map(({ node, edges, depth }) => <li key={node.id + edges.map((edge) => edge.id).join()}>
            <span>{edges.map((edge) => relations[edge.label] ?? edge.label).join(" → ")}{depth > 1 && " · " + depth + " bước"}</span>
            {node.kind === "BasinNode" ? <button type="button" onClick={() => onSelect(node.key)}>{node.label}</button>
              : <strong>{kinds[node.kind] ?? node.kind} · {node.label}</strong>}
            {edges[0]?.evidence_id && <small title={edges[0].evidence_id}>Bằng chứng {edges[0].evidence_id.slice(-10)}</small>}
          </li>)}
        </ul>}
      {data.roads.length > 0 && <details>
        <summary>Đoạn đường ghi nhận trong Gold ({data.roads.length})</summary>
        <ul>{data.roads.map((road) => <li key={road.road_edge_id + road.direction}>
          {road.highway_class ?? "Đường"} · {road.road_edge_id.slice(-8)} · {road.direction === "forward" ? "Chiều thuận" : "Chiều ngược"}
          {road.field_status === "CONFIRMED_CLOSED" ? " · Đã ghi nhận đóng" : " · Trạng thái mô hình"}
        </li>)}</ul>
      </details>}
      {data.warnings.length > 0 && <p className="muted">Một số lớp hình học đã ghim chưa đọc được.</p>}
    </>}
  </aside>;
}
