import "./impact.css";
import { lazy, Suspense, useCallback, useEffect, useState } from "react";

import { explainBasin, isPreview, type BasinExplanation, type BasinGeometry, type GraphMode, type ReleaseTarget } from "../../api/client";
import type { GraphFilters, useImpactMap, VisibleNetwork } from "./impactNetwork";
import { basinPriority, levels } from "./priority";
import { themeTextColor } from "../../state/theme";

const ImpactGraph = lazy(() => import("./ImpactGraph"));

type ImpactMap = ReturnType<typeof useImpactMap>["map"];

export function ImpactMapControl({ visible, toggle, map, setKind }: {
  visible: boolean;
  toggle: (visible: boolean) => void;
  map: ImpactMap;
  setKind: (kind: string) => void;
}) {
  return <div className="impact-map-control">
    <label><input type="checkbox" checked={visible} onChange={event => toggle(event.target.checked)} /> Liên kết KG</label>
    {visible && !!map?.kinds.length && <label>
      Loại nút liên quan
      <select value={map.activeKind} onChange={event => setKind(event.target.value)}>
        <option value="">Tất cả</option>
        {map.kinds.map(({ value, label, count }) => <option key={value} value={value}>{label} ({count})</option>)}
      </select>
    </label>}
    {visible && map && !map.hasMatchingNodes && <span>Không có nút cùng loại trong nhánh đang xem.</span>}
    {visible && <span>Bấm một điểm để mở nhánh liên quan.</span>}
  </div>;
}

export function ImpactMapSummary({ map }: { map: NonNullable<ImpactMap> }) {
  return <small>{map.focus} · {map.activeKind ? `${map.pointCount}/${map.total}` : map.pointCount} nút KG trên bản đồ</small>;
}

export function useExplanation(target: ReleaseTarget | null, basin: string, active: boolean) {
  const [focus, setFocus] = useState<{ key: string; feature?: string }>();
  const [mode, setMode] = useState<GraphMode>("nearby");
  const [hops, setHops] = useState(1);
  const [filters, setFilters] = useState<GraphFilters>({ kind: "", relation: "" });
  const id = target?.release_id;
  const time = target?.target_time;
  const [result, setResult] = useState<{ key: string; data?: BasinExplanation; error?: string } | null>(null);
  const simulation_id = target?.simulation_id;
  const graph_version = target?.graph_version;
  const live_scope_id = target?.live_scope_id;
  const key = JSON.stringify([id, time, basin, mode, hops, simulation_id, graph_version, live_scope_id]);
  const [network, storeNetwork] = useState<{ key: string; data: VisibleNetwork }>();
  const [mapSelection, setMapSelection] = useState<{ key: string; id: string }>();
  const onNetwork = useCallback((data: VisibleNetwork) => storeNetwork({ key, data }), [key]);
  useEffect(() => {
    if (!id || !time || !basin || !active) return;
    const controller = new AbortController();
    explainBasin({ release_id: id, target_time: time, simulation_id, graph_version, live_scope_id }, basin, mode, hops, controller.signal)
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
    network: current && network?.key === key ? network.data : undefined,
    mapSelection: current && mapSelection?.key === key ? mapSelection : undefined,
    onNetwork,
    selectMapNode: (nodeId: string) => setMapSelection({ key, id: nodeId }),
    focusedFeature,
    onFocus: (feature?: string) => setFocus({ key, feature }),
    mode,
    setMode,
    hops,
    setHops,
    filters,
    setFilters,
    loading: active && !!target && !!basin && !current,
  };
}

export function ImpactExplorer({
  explanation,
  basin,
  target,
  onSelect,
  basinGeometry,
  previewImpact,
}: {
  explanation: ReturnType<typeof useExplanation>;
  basin: string;
  target: ReleaseTarget | null;
  onSelect: (id: string) => void;
  basinGeometry?: BasinGeometry | null;
  previewImpact?: BasinExplanation["impact"];
}) {
  const { data, mode, hops, setMode, setHops, loading, error } = explanation;
  const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
  const properties = basinGeometry?.features.find(feature => feature.properties.basin_id === basin)?.properties;
  const level = properties && levels[basinPriority(properties)];
  const impact = previewImpact ?? (!isPreview(target) ? data?.impact : undefined);
  return (
    <aside className="basin-panel impact-panel" aria-label="Tác động và đồ thị tri thức">
      <h2>Phơi nhiễm tiềm năng và đồ thị tri thức</h2>
      {basin && <p className="impact-basin">Lưu vực {basin}
        {level && <span className="impact-priority" style={{ color: themeTextColor(level.color) }}>{level.label}</span>}
      </p>}
      {!target ? (
        <p className="muted">Mốc này chưa có bản công bố tác động.</p>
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
      {impact && <><dl className="impact-values">
        <div>
          <dt>Dân số có thể phơi nhiễm</dt>
          <dd>{impact.population_estimate == null ? "—" : number.format(impact.population_estimate)}</dd>
        </div>
        <div>
          <dt>Công trình có thể phơi nhiễm</dt>
          <dd>{impact.facility_count ?? "—"}</dd>
        </div>
        <div>
          <dt>Vị trí qua sông</dt>
          <dd>{impact.crossing_count ?? "—"}</dd>
        </div>
        <div>
          <dt>Chiều dài đường</dt>
          <dd>{impact.road_length_m == null ? "—" : number.format(impact.road_length_m / 1000) + " km"}</dd>
        </div>
      </dl>
      <p className="muted">{target?.live_scope_id ? "Tác động tạm" : "Nguồn Gold"} · Phơi nhiễm tiềm năng theo cửa sổ chính. Thiệt hại thực tế cần bằng chứng riêng.</p></>}
      {data && (
        <>
          {data.graph.status === "OK" && (data.graph.rows.length > 0 || data.graph.flow) && (
            <Suspense fallback={<p>Đang tải đồ thị…</p>}>
              <ImpactGraph
                key={explanation.key}
                rows={data.graph.rows}
                locations={data.locations}
                onNetwork={explanation.onNetwork}
                mapSelection={explanation.mapSelection}
                basinGeometry={basinGeometry}
                graphVersion={data.graph.graph_version}
                flow={data.graph.flow}
                filters={explanation.filters}
                onFilters={explanation.setFilters}
                target={target ?? undefined}
                onSelect={onSelect}
                onFocus={explanation.onFocus}
              />
            </Suspense>
          )}
          <p className="muted">Màu lưu vực thể hiện mức ưu tiên. Chọn một nút hoặc đối tượng để xem quan hệ của nó.</p>
          <p className="muted">
            Phiên bản đồ thị <code title={data.graph.graph_version}>{data.graph.graph_version.slice(-12)}</code>
          </p>
          {data.graph.status !== "OK" ? (
            <p role="status">Chưa đọc được phiên bản đồ thị này. Vẫn có thể xem số liệu phơi nhiễm.</p>
          ) : data.graph.rows.length === 0 && !data.graph.flow ? (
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
