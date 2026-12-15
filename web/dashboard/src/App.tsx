import { lazy, Suspense, useMemo, useState } from "react";

import type { Priority, RunMode } from "./api/client";
import { BasinPanel } from "./features/basins/BasinPanel";
import { basinPriority, levels } from "./features/basins/priority";
import { ReplayControls } from "./features/replay/ReplayControls";
import { useReplay } from "./features/replay/useReplay";
import { RoutingPanel } from "./features/routing/RoutingPanel";
import { useRouting } from "./features/routing/useRouting";
import { usePublishedView } from "./state/context";

const params = new URLSearchParams(window.location.search);
const BasinMap = lazy(() => import("./features/basins/BasinMap"));
const defaultScope = import.meta.env.VITE_DASHBOARD_SCOPE_ID || "basins-2c75c47118ca1bb22cf92dbd";
const scope = params.get("scope") || defaultScope;
const initialMode: RunMode = params.get("mode") === "live" ? "operational" : "retrospective";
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
  const [selected, select] = useState("");
  const [panel, setPanel] = useState<"basin" | "routing">("basin");
  const [refresh, setRefresh] = useState(0);
  const [replayId, setReplayId] = useState(params.get("replay") || "");
  const [slotIndex, setSlotIndex] = useState<number | null>(null);
  const replay = useReplay(scope, replayId, mode === "retrospective" && !params.has("release"));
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
    mode === "retrospective" ? (replayRef?.target_time || slot) : "", refresh, showRelease,
  );
  const layer = view?.layer ?? null;
  const basin = layer?.features.some((feature) => feature.properties.basin_id === selected) ? selected : "";
  const target = layer && { release_id: layer.release_id, target_time: layer.target_time };
  const routePanelOpen = panel === "routing";
  const stale = view?.status === "STALE";
  const routing = useRouting(target, routePanelOpen && !stale);
  const clock = replaySlot?.slot_time || target?.target_time;
  const counts = useMemo(() => {
    const totals = { PRIORITY_REVIEW: 0, MONITOR: 0, NOT_FLAGGED: 0, UNKNOWN: 0 };
    for (const feature of layer?.features ?? []) totals[basinPriority(feature.properties)]++;
    return totals;
  }, [layer]);

  function changeMode(next: RunMode) {
    if (next === mode) return;
    if (mode === "retrospective" && view && !timeline) {
      setPinnedRelease(view.release.release_id);
      setSlot(view.layer.target_time);
    }
    select("");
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
        <section className="workspace-header">
          <div>
            <p className="eyebrow">{mode === "retrospective" ? "DỮ LIỆU HỒI CỨU" : "THEO DÕI HIỆN TẠI"}</p>
            <h1>Đánh giá nguy cơ lũ quét</h1>
            <p className="muted">Tiểu lưu vực HydroBASINS cấp 12 tại Sơn La</p>
          </div>
          <div className="release-info">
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
          loading={phase === "loading"} localTime={localTime}
        />}

        {replay.error && <div className="notice" role="status">Timeline hồi cứu chưa sẵn sàng. {replay.error}</div>}
        {phase === "error" && <div className="notice" role="alert">
          <span>{error}{view ? " Đang giữ bản đã tải gần nhất." : ""}</span>
          <button type="button" onClick={retry}>Thử lại</button>
        </div>}
        {view?.status === "STALE" && <div className="notice" role="status">
          Release này đã qua hạn độ mới. Kiểm tra giờ hiệu lực trước khi đối chiếu.
        </div>}

        <section className="workspace">
          <div className="map-panel">
            <div className="panel-header">
              <div>
                <h2>Bản đồ lưu vực</h2>
                <p className="muted">{layer ? layer.features.length + " lưu vực · Đánh giá CURRENT 3 giờ" : "Phạm vi Sơn La"}</p>
              </div>
              <label className="basin-picker">
                <span className="visually-hidden">Chọn lưu vực</span>
                <select value={basin} disabled={!layer} onChange={(event) => select(event.target.value)}>
                  <option value="">Chọn lưu vực</option>
                  {(layer?.features ?? []).map(({ properties }) => (
                    <option key={properties.basin_id} value={properties.basin_id}>{properties.basin_id}</option>
                  ))}
                </select>
              </label>
            </div>
            <div className="map-stage">
              <Suspense fallback={<div className="map-canvas" />}>
                <BasinMap layer={layer} version={view?.release.basin_version} selected={basin} onSelect={select}
                  origin={routing.origin} destination={routing.destination} route={routing.result} />
              </Suspense>
              {!layer && <div className="map-message" role="status">
                {replay.loading ? "Đang tải timeline hồi cứu…"
                  : replaySlot && !replayRef ? "Giờ này chưa có release hồi cứu."
                  : mode === "retrospective" && !timeline && !params.has("release") && !replay.loading
                    ? "Chưa có timeline hồi cứu dùng GSMaP Standard hoặc ERA5-Land."
                  : phase === "empty" ? mode === "operational" ? "Chưa có release Live cho Sơn La."
                  : "Chưa có release hồi cứu cho phạm vi này."
                  : phase === "error" ? "Chưa tải được bản đồ." : "Đang đọc ranh giới và đánh giá…"}
              </div>}
            </div>
            <div className="legend" aria-label="Chú giải mức ưu tiên">
              {(Object.keys(levels) as Priority[]).map((level) => (
                <div key={level}>
                  <i style={{ background: levels[level].color }} aria-hidden="true" />
                  <span>{levels[level].label}</span>
                  {layer && <strong>{counts[level]}</strong>}
                </div>
              ))}
            </div>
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
              <button type="button" aria-pressed={!routePanelOpen} onClick={() => setPanel("basin")}>
                Lưu vực
              </button>
              <button type="button" aria-pressed={routePanelOpen} onClick={() => setPanel("routing")}>
                Định tuyến
              </button>
            </nav>
            {routePanelOpen ? <RoutingPanel target={target} routing={routing} stale={stale} />
              : <BasinPanel basin={basin} target={target} mode={mode} />}
          </div>
        </section>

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
      </main>
    </>
  );
}
