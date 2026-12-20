import "./impact.css";
import { lazy, Suspense, useEffect, useState } from "react";

import { explainBasin, isPreview, type BasinExplanation, type GraphMode, type ReleaseTarget } from "../../api/client";

const ImpactGraph = lazy(() => import("./ImpactGraph"));
export function useExplanation(target: ReleaseTarget | null, basin: string, active: boolean) {
  const [focus, setFocus] = useState<{ key: string; feature?: string }>();
  const [mode, setMode] = useState<GraphMode>("nearby");
  const [hops, setHops] = useState(1);
  const id = target?.release_id;
  const time = target?.target_time;
  const [result, setResult] = useState<{ key: string; data?: BasinExplanation; error?: string } | null>(null);
  const simulation_id = target?.simulation_id;
  const graph_version = target?.graph_version;
  const key = JSON.stringify([id, time, basin, mode, hops, simulation_id, graph_version]);
  useEffect(() => {
    if (!id || !time || !basin || !active) return;
    const controller = new AbortController();
    explainBasin({ release_id: id, target_time: time, simulation_id, graph_version }, basin, mode, hops, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) setResult({ key, data });
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted)
          setResult({ key, error: error instanceof Error ? error.message : "Chưa đọc được đồ thị." });
      });
    return () => controller.abort();
  }, [active, basin, id, key, time, mode, hops]);
  const current = active && result?.key === key ? result : null;
  const focusedFeature = current && focus?.key === key ? focus.feature : undefined;
  return {
    ...current,
    focusedFeature,
    onFocus: (feature?: string) => setFocus({ key, feature }),
    mode,
    setMode,
    hops,
    setHops,
    loading: active && !!target && !!basin && !current,
  };
}

export function ImpactExplorer({
  explanation,
  basin,
  target,
  onSelect,
}: {
  explanation: ReturnType<typeof useExplanation>;
  basin: string;
  target: ReleaseTarget | null;
  onSelect: (id: string) => void;
}) {
  const { data, mode, hops, setMode, setHops, loading, error } = explanation;
  const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
  return (
    <aside className="basin-panel impact-panel" aria-label="Tác động và đồ thị tri thức">
      <h2>Phơi nhiễm và đồ thị</h2>
      {basin && <p className="impact-basin">Lưu vực {basin}</p>}
      {!target ? (
        <p className="muted">Mốc này chưa có release tác động.</p>
      ) : !basin ? (
        <p className="muted">Chọn một lưu vực để xem các quan hệ và đối tượng liên quan.</p>
      ) : null}
      {target && basin && (
        <>
          <div className="window-tabs" role="group" aria-label="Quan hệ đồ thị">
            {(
              [
                ["nearby", "Liên quan"],
                ["upstream", "Thượng lưu"],
                ["downstream", "Hạ lưu"],
              ] as const
            ).map(([value, label]) => (
              <button key={value} type="button" aria-pressed={mode === value} onClick={() => setMode(value)}>
                {label}
              </button>
            ))}
          </div>
          {mode !== "nearby" && (
            <label className="timeline-label">
              Số bước
              <select value={hops} onChange={(e) => setHops(Number(e.target.value))}>
                <option value={1}>1</option>
                <option value={2}>2</option>
              </select>
            </label>
          )}
        </>
      )}
      {loading && <p role="status">Đang tải các quan hệ…</p>}
      {error && (
        <p role="alert" className="error">
          {error}
        </p>
      )}
      {data && (
        <>
          {!isPreview(target) && <><dl className="impact-values">
            <div>
              <dt>Dân số ước tính</dt>
              <dd>
                {data.impact.population_estimate == null ? "—" : number.format(data.impact.population_estimate)}
              </dd>
            </div>
            <div>
              <dt>Công trình</dt>
              <dd>{data.impact.facility_count ?? "—"}</dd>
            </div>
            <div>
              <dt>Vị trí qua sông</dt>
              <dd>{data.impact.crossing_count ?? "—"}</dd>
            </div>
            <div>
              <dt>Chiều dài đường</dt>
              <dd>
                {data.impact.road_length_m == null ? "—" : number.format(data.impact.road_length_m / 1000) + " km"}
              </dd>
            </div>
          </dl>
          <p className="muted">Ước tính phơi nhiễm theo cửa sổ chính. Chưa xác nhận thiệt hại.</p></>}
          <p className="muted">
            Phiên bản đồ thị <code title={data.graph.graph_version}>{data.graph.graph_version.slice(-12)}</code>
          </p>
          {data.graph.status === "OK" && data.graph.rows.length > 0 && (
            <Suspense fallback={<p>Đang tải đồ thị…</p>}>
              <ImpactGraph
                key={explanation.key}
                rows={data.graph.rows}
                graphVersion={data.graph.graph_version}
                target={target ?? undefined}
                onSelect={onSelect}
                onFocus={explanation.onFocus}
              />
            </Suspense>
          )}
          {data.graph.status !== "OK" ? (
            <p role="status">Chưa đọc được phiên bản đồ thị này. Vẫn có thể xem số liệu phơi nhiễm.</p>
          ) : data.graph.rows.length === 0 ? (
            <p className="muted">Không có quan hệ trong phạm vi truy vấn.</p>
          ) : null}
          {!!data.facilities?.length && <details>
            <summary>Danh sách công trình ({data.facilities.length})</summary>
            <ul>{data.facilities.map(item => <li key={item.id}>
              <button onClick={() => explanation.onFocus(item.id)}>{item.label}</button>
            </li>)}</ul>
          </details>}
          {data.roads.length > 0 && (
            <details>
              <summary>{isPreview(target) ? "Đoạn đường tạm tính" : "Đoạn đường ghi nhận trong Gold"} ({data.roads.length} chiều)</summary>
              {data.total_road_edges != null && data.road_sample_limit != null && data.total_road_edges > data.road_sample_limit &&
                <p className="muted">Hiển thị tối đa {data.road_sample_limit} trong {data.total_road_edges} đoạn giao lưu vực. Định tuyến xét toàn mạng.</p>}
              <ul>
                {data.roads.map((road) => (
                  <li key={road.road_edge_id + road.direction}>
                    <button title={road.road_edge_id} onClick={() => explanation.onFocus(road.road_edge_id)}>
                    {road.highway_class ?? "Đường"} · {road.road_edge_id.slice(-8)} ·{" "}
                    {road.direction === "forward" ? "Chiều thuận" : "Chiều ngược"}
                    {road.field_status === "CONFIRMED_CLOSED"
                      ? " · Đã ghi nhận đóng"
                      : road.hazard_flags.includes("UNKNOWN")
                        ? " · Thiếu dữ liệu"
                        : road.hazard_flags.includes("AVOID_BY_POLICY")
                          ? " · Cảnh báo theo mô hình"
                          : " · Chưa xác nhận thông đường"}
                    </button>
                  </li>
                ))}
              </ul>
            </details>
          )}
          {data.warnings.length > 0 && <p className="muted">Một số lớp hình học đã ghim chưa đọc được.</p>}
        </>
      )}
    </aside>
  );
}
