import { lazy, Suspense, useMemo, useState } from "react";

import type { Priority, RunMode } from "./api/client";
import { BasinPanel } from "./features/basins/BasinPanel";
import { ImpactExplorer, useExplanation } from "./features/basins/ImpactExplorer";
import { mapMetrics, Overview, type Metric, type PriorityFilter } from "./features/basins/Overview";
import { basinPriority, levels } from "./features/basins/priority";
import { useLiveWeather } from "./features/basins/liveWeather";
import { useBasinBase } from "./features/basins/useBasinBase";
import { ReplayControls } from "./features/replay/ReplayControls";
import { Events } from "./features/replay/Events";
import { ReplaySeries } from "./features/replay/ReplaySeries";
import { useReplay } from "./features/replay/useReplay";
import { RoutingPanel } from "./features/routing/RoutingPanel";
import { useRouting } from "./features/routing/useRouting";
import { PointForecast } from "./features/tomorrow/PointForecast";
import { usePublishedView } from "./state/context";

const params = new URLSearchParams(window.location.search);
const BasinMap = lazy(() => import("./features/basins/BasinMap"));
const HOUR_MS = 3_600_000;
const defaultScope = import.meta.env.VITE_DASHBOARD_SCOPE_ID || "basins-2c75c47118ca1bb22cf92dbd";
const scope = params.get("scope") || defaultScope;
const initialMode: RunMode = params.get("mode") === "live" ? "operational" : "retrospective";
const [page, recordId] = window.location.pathname.split("/").filter(Boolean);
const timestamp = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", year: "numeric", month: "2-digit", day: "2-digit",
  hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

function localTime(value: string): string {
  return timestamp.format(new Date(value));
}

export default function App() {
  const [mode, setMode] = useState<RunMode>(initialMode);
  const [pinnedRelease, setPinnedRelease] = useState(params.get("release") || "");
  const [slot, setSlot] = useState(params.get("target") || "");
  const [selected, select] = useState(page === "basins" && /^\d+$/.test(recordId ?? "") ? recordId : "");
  const [hours, setHours] = useState(3);
  const [panel, setPanel] = useState<"basin" | "routing" | "impact">(
    page === "routing" ? "routing" : page === "impact" ? "impact" : "basin",
  );
  const [workspace, setWorkspace] = useState<"overview" | "map" | "events">(
    page === "events" ? "events" : page ? "map" : "overview",
  );
  const [metric, setMetric] = useState<Metric>("priority");
  const [filter, setFilter] = useState<PriorityFilter>("ALL");
  const [overlays, setOverlays] = useState<string[]>(["river", "facility", "road"]);
  const [product, setProduct] = useState<"CURRENT" | "PROJECTED">("CURRENT");
  const [horizon, setHorizon] = useState(1);
  const forecastEnd = Math.floor(Date.now() / HOUR_MS) * HOUR_MS + horizon * HOUR_MS;
  const [refresh, setRefresh] = useState(0);
  const [replayId, setReplayId] = useState(page === "replay" ? recordId ?? "" : params.get("replay") || "");
  const [eventId, setEventId] = useState(page === "events" ? recordId ?? "" : "");
  const [slotIndex, setSlotIndex] = useState<number | null>(null);
  const [playReset, setPlayReset] = useState(0);
  const replay = useReplay(scope, replayId, mode === "retrospective" && workspace !== "events"
    && (!params.has("release") || Boolean(replayId)));
  const timeline = replay.timeline;
  const index = slotIndex ?? Math.max(0, timeline?.slots.findIndex(
    (item) => item.release_refs.length > 0,
  ) ?? 0);
  const replaySlot = timeline?.slots[index];
  const replayRef = replaySlot?.release_refs.find((ref) => ref.product_view === "CURRENT");
  const showRelease = mode === "operational"
    || (!replay.loading && (params.has("release") || replayRef !== undefined) && !replay.error);
  const { view, phase, error } = usePublishedView(
    mode, scope, mode === "retrospective" ? (replayRef?.release_id || pinnedRelease) : "",
    mode === "retrospective" ? (replayRef?.target_time || slot) : "", refresh,
    showRelease && workspace !== "events", hours, mode === "operational" ? product : "CURRENT",
  );
  const layer = view?.layer ?? null;
  const replayReference = timeline?.slots.flatMap((item) => item.release_refs)
    .find((ref) => ref.product_view === "CURRENT")?.release_id ?? "";
  const base = useBasinBase(scope, replayReference,
    workspace !== "events" && !layer && ((mode === "operational" && phase !== "loading") || Boolean(replayReference)), refresh);
  const live = useLiveWeather(scope, selected, mode === "operational" && workspace !== "events",
    () => setRefresh((value) => value + 1));
  const geometry = layer ?? base;
  const basinOptions = geometry?.features.map(({ properties }) => properties.basin_id) ?? live?.basin_ids ?? [];
  const basin = basinOptions.includes(selected) || (!geometry && timeline) ? selected : "";
  const basinProperties = base?.features.find((feature) => feature.properties.basin_id === basin)?.properties;
  const target = layer && { release_id: layer.release_id, target_time: layer.target_time };
  const routePanelOpen = panel === "routing";
  const stale = view?.status === "STALE";
  const routing = useRouting(target, routePanelOpen && !stale);
  const explanation = useExplanation(target, basin, panel === "impact" && workspace !== "events");
  const clock = replaySlot?.slot_time || target?.target_time;
  const counts = useMemo(() => {
    const totals = { PRIORITY_REVIEW: 0, MONITOR: 0, NOT_FLAGGED: 0, UNKNOWN: 0 };
    for (const feature of layer?.features ?? []) totals[basinPriority(feature.properties)]++;
    return totals;
  }, [layer]);
  const metricMax = metric === "priority" ? 0
    : Math.max(0, ...(geometry?.features ?? []).map(({ properties }) => properties[metric] ?? 0));

  function openReplay(id: string) {
    setReplayId(id);
    setMode("retrospective");
    setSlotIndex(null);
    setWorkspace("map");
    setPanel("basin");
  }

  function changeMode(next: RunMode) {
    if (next === mode) return;
    if (mode === "retrospective" && view && !timeline) {
      setPinnedRelease(view.release.release_id);
      setSlot(view.layer.target_time);
    }
    if (next === "operational") setSlotIndex(null);
    setMode(next);
  }

  function retry() {
    if (mode === "retrospective" && view) setPinnedRelease(view.release.release_id);
    setRefresh((value) => value + 1);
  }

  return (
    <>
      <header className="topbar">
        <div className="brand">
          <span className="brand-mark" aria-hidden="true"><i /><i /><i /></span>
          <div><strong>FloodLakeKG</strong><span className="brand-place">SƠN LA</span></div>
        </div>
        <nav className="modes" aria-label="Chế độ xem">
          <button type="button" aria-pressed={mode === "operational"} onClick={() => changeMode("operational")}>
            Trực tiếp
          </button>
          <button type="button" aria-pressed={mode === "retrospective"} onClick={() => changeMode("retrospective")}>
            Phát lại lịch sử
          </button>
        </nav>
        <span className="timezone">UTC+7 · Giờ Việt Nam</span>
      </header>

      <main>
        <nav className="workspace-nav" aria-label="Màn hình dashboard">
          <button type="button" aria-pressed={workspace === "overview"} onClick={() => setWorkspace("overview")}>Tổng quan</button>
          <button type="button" aria-pressed={workspace === "map" && panel === "basin"} onClick={() => { setWorkspace("map"); setPanel("basin"); }}>Bản đồ và lưu vực</button>
          <button type="button" aria-pressed={workspace === "map" && panel === "impact"} onClick={() => { setWorkspace("map"); setPanel("impact"); }}>Phơi nhiễm và KG</button>
          <button type="button" aria-pressed={workspace === "map" && panel === "routing"} onClick={() => { setWorkspace("map"); setPanel("routing"); }}>So sánh tuyến</button>
          <button type="button" aria-pressed={workspace === "events"} onClick={() => setWorkspace("events")}>Sự kiện lịch sử</button>
        </nav>
        {workspace === "events" ? <Events scope={scope} initial={eventId} localTime={localTime}
          onReplay={openReplay} onChoose={setEventId} /> : <>
        <section className="workspace-header">
          <div>
            <p className="eyebrow">{mode === "retrospective" ? "DỮ LIỆU HỒI CỨU" : "THEO DÕI HIỆN TẠI"}</p>
            <h1>Đánh giá nguy cơ lũ quét</h1>
            <p className="muted">Tiểu lưu vực HydroBASINS cấp 12 tại Sơn La</p>
          </div>
          <div className="release-info">
            {mode === "operational" && <label className="timeline-label">Sản phẩm
              <select value={product} onChange={(e) => setProduct(e.target.value === "PROJECTED" ? "PROJECTED" : "CURRENT")}>
                <option value="CURRENT">Đánh giá hiện tại</option><option value="PROJECTED">Đánh giá dự phóng Gold</option>
              </select>
            </label>}
            <div className="release-time">
              <span>Giờ hiệu lực</span>
              <strong data-testid="target-time">{clock ? localTime(clock) : "—"}</strong>
            </div>
            <span className={"status-pill " + (view?.status === "STALE" ? "status-stale" : "")}>
              {replay.loading || phase === "loading" ? "Đang tải" : view?.status === "STALE" ? "Quá hạn"
                : view ? "Đã công bố" : phase === "empty" ? "Chưa có release" : "API gián đoạn"}
            </span>
          </div>
        </section>
        {timeline && <ReplayControls
          key={timeline.run.replay_run_id} timeline={timeline} runs={replay.runs} index={index}
          onIndex={setSlotIndex} onRun={(id) => { setReplayId(id); setSlotIndex(null); }}
          loading={phase === "loading"} localTime={localTime} playReset={playReset}
        />}

        {replay.error && <div className="notice" role="status">Timeline hồi cứu chưa sẵn sàng. {replay.error}</div>}
        {phase === "error" && <div className="notice" role="alert">
          <span>{error}{view ? " Đang giữ bản đã tải gần nhất." : ""}</span>
          <button type="button" onClick={retry}>Thử lại</button>
        </div>}
        {view?.status === "STALE" && <div className="notice" role="status">
          Release này đã qua hạn độ mới. Kiểm tra giờ hiệu lực trước khi đối chiếu.
        </div>}
        {mode === "operational" && <PointForecast basin={selected} onSelectBasin={select} />}
        {workspace === "overview" && <Overview geometry={geometry} selected={basin} select={select}
          filter={filter} onFilter={setFilter} hours={hours} published={!!layer} />}

        {mode === "operational" && live && live.sources.length > 0 &&
          <section className="notice" aria-label="Thời tiết theo lưu vực">
            <div>
              <strong>Thời tiết mới nhất{selected ? " · Lưu vực " + selected : ""}</strong>
              {!selected && <p>Chọn lưu vực để xem lượng mưa, runoff và độ phủ.</p>}
              {live.sources.some(({ source }) => source === "ifs_precip" || source === "gfs_surface")
                && <label className="timeline-label">Giờ kết thúc cửa sổ dự báo
                  <select value={horizon} onChange={(e) => setHorizon(Number(e.target.value))}>
                    {[1, 2, 3, 4, 5, 6].map((value) => <option key={value} value={value}>
                      {localTime(new Date(forecastEnd + (value - horizon) * HOUR_MS).toISOString())}
                    </option>)}
                  </select>
                </label>}
              {live.sources.map((source) => {
                const forecast = source.source === "gfs_surface" || source.source === "ifs_precip";
                const window = forecast
                  ? source.windows.find((item) => Date.parse(item.window_end) === forecastEnd)
                  : source.windows.at(-1);
                const label = source.source === "gfs_surface" ? "Runoff dự báo GFS" : source.source === "ifs_precip" ? "Mưa dự báo IFS"
                  : source.source === "gsmap_now" ? "Mưa GSMaP NOW" : "Mưa PDIR‑Now";
                if (!window) return <p key={source.source}>{label} · Thiếu mốc dự báo đã chọn</p>;
                return <p key={source.source}>
                  {label} · {localTime(window.window_start)} – {localTime(window.window_end)}
                  {selected && (window.value_mm === null
                    ? " · Thiếu dữ liệu"
                    : " · " + window.value_mm.toLocaleString("vi-VN", { maximumFractionDigits: 3 }) + " mm")}
                  {selected && window.coverage !== null && " · Phủ " + Math.round(window.coverage * 100) + "%"}
                  {forecast && source.model_run_time && " · Cycle " + localTime(source.model_run_time)}
                  {source.status === "PROVISIONAL" ? " · Tạm tính" : " · Silver"}
                </p>;
              })}
            </div>
          </section>}

        <section className="workspace">
          <div className="map-panel">
            <div className="panel-header">
              <div>
                <h2>Bản đồ lưu vực</h2>
                <p className="muted">{layer ? layer.features.length + " lưu vực · Đánh giá "
                  + (view?.release.product_view ?? "CURRENT") + " " + hours + " giờ"
                  : base ? base.features.length + " lưu vực · Ranh giới Silver" : "Phạm vi Sơn La"}</p>
              </div>
              <label className="basin-picker">
                <span className="visually-hidden">Chọn lưu vực</span>
                <select value={basin} disabled={!basinOptions.length} onChange={(event) => select(event.target.value)}>
                  <option value="">Chọn lưu vực</option>
                  {basinOptions.map((id) => (
                    <option key={id} value={id}>{id}</option>
                  ))}
                </select>
              </label>
            </div>
            {layer && <div className="map-tools">
              <label className="timeline-label">Lớp hiển thị
                <select value={metric} onChange={(event) => setMetric(event.target.value as Metric)}>
                  {Object.entries(mapMetrics).map(([name, item]) => <option key={name} value={name}>{item.label}</option>)}
                </select>
              </label>
              <label className="timeline-label">Cửa sổ
                <select value={hours} onChange={(event) => setHours(Number(event.target.value))}>
                  {[1, 3, 6].map((value) => <option key={value} value={value}>{value} giờ</option>)}
                </select>
              </label>
              {explanation.data && ([
                ["river", "Sông"], ["facility", "Công trình"], ["road", "Đường từ Gold"],
              ] as const).map(([key, name]) => <label className="timeline-label" key={key}>
                <input type="checkbox" checked={overlays.includes(key)} onChange={(e) => {
                  setOverlays((current) => e.target.checked ? [...current, key] : current.filter((item) => item !== key));
                }} />{name}
              </label>)}
            </div>}
            <div className="map-stage">
              <Suspense fallback={<div className="map-canvas" />}>
                <BasinMap layer={geometry} version={view?.release.basin_version ?? base?.basin_version} selected={basin} onSelect={select}
                  origin={routing.origin} destination={routing.destination} route={routing.result}
                  metric={metric} filter={filter} overlays={overlays} overlay={explanation.data?.overlay} />
              </Suspense>
              {!layer && <div className={base ? "map-context" : "map-message"} role="status">
                {replay.loading ? "Đang tải timeline hồi cứu…"
                  : replaySlot && !replayRef ? "Giờ này chưa có release hồi cứu."
                  : mode === "retrospective" && !timeline && !params.has("release") && !replay.loading
                    ? "Chưa có timeline hồi cứu dùng GSMaP Standard hoặc ERA5-Land."
                  : phase === "empty" ? mode === "operational"
                    ? product === "PROJECTED" ? "Chưa có release Gold dự phóng." : "Chưa có release Live cho Sơn La."
                  : "Chưa có release hồi cứu cho phạm vi này."
                  : phase === "error" ? "Chưa tải được bản đồ." : "Đang đọc ranh giới và đánh giá…"}
              </div>}
            </div>
            {metric === "priority" ? <div className="legend" aria-label="Chú giải mức ưu tiên">
              {(Object.keys(levels) as Priority[]).map((level) => (
                <div key={level}>
                  <i style={{ background: levels[level].color }} aria-hidden="true" />
                  <span>{levels[level].label}</span>
                  {layer && <strong>{counts[level]}</strong>}
                </div>
              ))}
            </div> : <div className="legend" aria-label="Chú giải lớp số liệu">
              <div><i className="metric-ramp" /><span>{mapMetrics[metric].label} · 0–{metricMax.toLocaleString("vi-VN", { maximumFractionDigits: 2 })} {mapMetrics[metric].unit}</span></div>
              <div><i style={{ background: levels.UNKNOWN.color }} /><span>Thiếu dữ liệu</span></div>
            </div>}
            <details className="legend-guide">
              <summary>Cách đọc mức ưu tiên</summary>
              <p>
                Với Policy A, mưa dư và runoff bề mặt được so với ngưỡng của từng lưu vực.
                Đạt hai ngưỡng thì ưu tiên rà soát, đạt một ngưỡng thì theo dõi.
                Mức không gắn cờ cần đủ dữ liệu và cả hai tín hiệu dưới ngưỡng.
              </p>
            </details>
          </div>
          <div className="workspace-sidebar">
            <nav className="window-tabs sidebar-tabs" aria-label="Nội dung bản đồ">
              <button type="button" aria-pressed={panel === "basin"} onClick={() => setPanel("basin")}>
                Lưu vực
              </button>
              <button type="button" aria-pressed={panel === "impact"} onClick={() => setPanel("impact")}>Giải thích KG</button>
              <button type="button" aria-pressed={routePanelOpen} onClick={() => setPanel("routing")}>
                Định tuyến
              </button>
            </nav>
            {routePanelOpen ? <RoutingPanel target={target} routing={routing} stale={stale} />
              : panel === "impact" ? <ImpactExplorer explanation={explanation} basin={basin} target={target} onSelect={select} />
              : <BasinPanel basin={basin} target={target} mode={mode}
                hours={hours} setHours={setHours} properties={basinProperties} />}
          </div>
        </section>

        {timeline && basin && !routePanelOpen && <ReplaySeries
          runId={timeline.run.replay_run_id} basin={basin} hours={hours} selected={index} localTime={localTime}
          onSelect={(next) => { setSlotIndex(next); setPlayReset((value) => value + 1); }}
        />}

        <footer className="release-footer">
          {mode === "retrospective" && view && !timeline && <label>
            <span>Giờ hồi cứu</span>
            <select value={view.release.target_times.find(
              (value) => Date.parse(value) === Date.parse(target?.target_time ?? ""),
            ) ?? ""} onChange={(event) => {
              setPinnedRelease(view.release.release_id);
              setSlot(event.target.value);
            }}>
              {view.release.target_times.map((value) => <option key={value} value={value}>{localTime(value)}</option>)}
            </select>
          </label>}
          {view && <div className="release-provenance">
            <span title={view.release.release_id}>Release {view.release.release_id.slice(-12)}</span>
            <span>Công bố lúc {localTime(view.release.published_at)}</span>
          </div>}
          <p className="muted">Kết quả sàng lọc phục vụ nghiên cứu.</p>
        </footer>
        </>}
      </main>
    </>
  );
}
