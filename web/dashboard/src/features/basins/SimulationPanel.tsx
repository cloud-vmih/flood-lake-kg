import { useMemo, useState } from "react";
import { Pause, Play, StepForward, Square } from "lucide-react";

import BasinMap from "./BasinMap";
import { useBasinBase } from "./useBasinBase";
import { SimulationNotice, useSimulation, type Reading, type Frame } from "./useSimulation";
import { Preview, ScenarioEditor, useScenario } from "./ScenarioEditor";
import { type Focus, type Place, type ReferenceKey } from "./geography";
import { basinPriority, levels } from "./priority";
import { ImpactExplorer, ImpactMapControl, ImpactMapSummary, useExplanation } from "./ImpactExplorer";
import { useImpactMap } from "./impactNetwork";
import { RoutingPanel } from "../routing/RoutingPanel";
import { useRouting } from "../routing/useRouting";
import "./simulation.css";

type Props = { scope: string; gold: boolean; places: Place[]; localTime: (value: string) => string };
const statuses = {
  ready: "Sẵn sàng", running: "Đang phát", paused: "Tạm dừng", completed: "Hoàn tất",
  stopped: "Đã dừng", failed: "Lỗi phiên",
};
const reasons: Record<string, string> = {
  MISSING_CN_II: "Thiếu CN II",
  MISSING_RAIN_OR_COVERAGE: "Thiếu mưa hoặc độ phủ",
  INSUFFICIENT_HISTORY: "Thiếu lịch sử tính mưa dư",
  GRAPH_UNAVAILABLE: "Thiếu đồ thị thượng nguồn",
};
const reference: ReferenceKey[] = ["relief", "places", "rivers", "roads", "basins", "communes"];
const overlays = ["river", "facility", "road"];
const mm = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });

function assessment(row: Reading) {
  return {
    data_status: row.rainfall_excess_policy.policy_data_status,
    priority_level: row.rainfall_excess_policy.priority_level,
  };
}

function ExposurePreview({ preview, selected, choose }: {
  preview: NonNullable<Frame["preview"]>; selected: string; choose: (id: string) => void;
}) {
  const row = preview.basins[selected];
  const flagged = Object.keys(preview.basins).filter(id =>
    preview.basins[id].impact_status === "POTENTIAL_EXPOSURE");
  const measures = row && [
    ["population", "Dân số", row.population_estimate?.toLocaleString("vi-VN")],
    ["facility", "Công trình", row.facility_count?.toLocaleString("vi-VN")],
    ["crossing", "Điểm giao sông – đường", row.crossing_count?.toLocaleString("vi-VN")],
    ["road", "Đường trong lưu vực", row.road_length_m == null ? null : mm.format(row.road_length_m / 1000) + " km"],
  ];
  return <section className="sim-exposure">
    <strong className="sim-hit">Phơi nhiễm tạm tính từ KG</strong>
    <p>{flagged.length} lưu vực có khả năng phơi nhiễm. Số liệu tính trên toàn lưu vực, chưa xác nhận ngập.</p>
    {flagged.length > 0 && <div className="sim-chips">{flagged.map(id =>
      <button key={id} aria-pressed={selected === id} onClick={() => choose(id)}>{id}</button>)}</div>}
    {!row ? <p>Chọn lưu vực trên bản đồ để xem chi tiết.</p> :
      row.impact_status === "POTENTIAL_EXPOSURE" ? <>
        <h3>Lưu vực {selected}</h3>
        <dl>{measures.map(([domain, label, value]) => <div key={domain}>
          <dt>{label}{row.coverage_summary[domain!] === "partial" && <small> · Độ phủ một phần</small>}</dt>
          <dd>{value ?? "Chưa đủ dữ liệu"}</dd>
        </div>)}</dl>
      </> : <p>Lưu vực {selected} · {row.impact_status === "REVIEW_DOWNSTREAM" ?
        "Cần rà soát do tín hiệu thượng nguồn" : row.impact_status === "NOT_FLAGGED" ?
        "Không gắn cờ" : "Chưa đủ dữ liệu"}</p>}
    <small className="muted">Đồ thị và định tuyến đang dùng dữ liệu tạm của mốc này.</small>
  </section>;
}

function Evidence({ frame, selected, choose, localTime }: {
  frame: Frame; selected: string; choose: (id: string) => void; localTime: Props["localTime"];
}) {
  const row = frame.basins[selected];
  if (!row) return <p className="muted">Chọn một lưu vực để xem các tín hiệu và bằng chứng thượng nguồn.</p>;
  const level = levels[basinPriority(assessment(row))];
  return <section className="sim-fields">
    <div className="sim-row"><h3>{selected}</h3><strong style={{ color: level.color }}>{level.label}</strong></div>
    <p className="muted">CN II · {row.cn_ii ?? "—"}</p>
    <table>
      <thead><tr><th>Tín hiệu</th><th>mm</th><th>Ngưỡng</th></tr></thead>
      <tbody>{["1", "3", "6", "excess"].map(key => {
        const value = key === "excess" ? row.excess : row.rainfall[key];
        return <tr key={key} className={value.exceeds ? "sim-hit" : ""}>
          <td>{key === "excess" ? "Mưa dư 3 giờ" : "Mưa " + key + " giờ"}</td>
          <td>{value.value_mm == null ? "—" : mm.format(value.value_mm)}</td>
          <td>{mm.format(value.threshold_mm)}</td>
        </tr>;
      })}</tbody>
    </table>
    <p className="muted">Ba cửa sổ mưa tính chung một tín hiệu. Mưa dư là tín hiệu thứ hai.</p>
    {row.reasons?.map(reason => <p key={reason} className="error">{reasons[reason] ?? reason}</p>)}
    <h3>Bằng chứng thượng nguồn</h3>
    {!frame.graph_version ? <p>Chưa xác minh được đồ thị.</p> : !row.upstream.length ?
      <p className="muted">Chưa có mưa đạt ngưỡng từ lưu vực nối trực tiếp.</p> :
      <><p className="muted">Bằng chứng hỗ trợ, chưa xác nhận lũ ở hạ lưu.</p>
        {row.upstream.map(hit =>
          <button key={[hit.basin_id, hit.window_hours, hit.window_end].join("/")} onClick={() => choose(hit.basin_id)}>
            {hit.basin_id} · {mm.format(hit.value_mm!)} mm / {hit.window_hours} giờ · {localTime(hit.window_end)}
          </button>)}</>}
    <small className="muted">Đồ thị · {frame.graph_version ?? "—"}</small>
  </section>;
}

function SimulationWorkspace({ scope, gold, places, localTime, reset }: Props & { reset: () => void }) {
  const sim = useSimulation();
  const { session, sequence, busy, saved, token, command } = sim;
  const draft = useScenario();
  const { selected } = draft;
  const [refresh, retry] = useState(0);
  const base = useBasinBase(scope, "", true, refresh);
  const [focus, setFocus] = useState<Focus | null>(null);
  const [tab, setTab] = useState("rain");
  const source = session?.source ?? draft.source;
  const choose = (id: string) => draft.choose(id, !session && !busy);
  const frame = sim.frame;
  const mismatch = !!base && (
    (session?.basin_version && session.basin_version !== base.basin_version) ||
    (frame?.basin_version && frame.basin_version !== base.basin_version) ||
    (frame?.scope_id && frame.scope_id !== scope) ||
    (frame && (Object.keys(frame.basins).length !== base.features.length ||
      base.features.some(f => !frame.basins[f.properties.basin_id])))
  );
  const current = base && !mismatch ? frame : null;
  const mapped = useMemo(() => !current || !base ? base : {
    ...base,
    features: base.features.map(f => ({
      ...f, properties: { ...f.properties, ...assessment(current.basins[f.properties.basin_id]) },
    })),
  }, [base, current]);
  const counts = Object.values(current?.basins ?? {}).reduce<Record<string, number>>((counts, row) => {
    const key = basinPriority(assessment(row));
    counts[key] = (counts[key] ?? 0) + 1;
    return counts;
  }, {});

  const impact = session?.impacts[sequence];
  const obsolete = !!current && !!impact && impact.revision !== current.revision;
  const target = !sim.offline && current?.graph_version && !obsolete && impact?.status === "published" && impact.release_id
    ? { release_id: impact.release_id, simulation_id: current.simulation_id,
        target_time: current.target_time, graph_version: current.graph_version }
    : null;
  const pending = impact && !obsolete && !["failed", "published", "cancelled"].includes(impact.status);
  const data = current?.preview;
  const preview = !sim.offline && pending && data?.status === "PROVISIONAL" &&
    data.simulation_id === current?.simulation_id && data.sequence === sequence &&
    data.target_time === current.target_time && data.revision === current.revision &&
    data.graph_version === current.graph_version ? data : null;
  const view = target ?? (preview ? {
    release_id: "preview-" + sequence + "-" + preview.revision, simulation_id: preview.simulation_id,
    target_time: preview.target_time, graph_version: preview.graph_version,
  } : null);
  const readyHours = Object.entries(session?.impacts ?? {})
    .filter(([n, item]) => Number(n) <= (session?.sequence ?? 0) &&
      (Number(n) !== sequence || !!view) &&
      (item.preview_ready || (item.status === "published" && item.release_id)))
    .map(([n]) => Number(n));
  const latestReady = Math.max(0, ...readyHours);
  // Following rain may move the clock before a selected hour finishes. Pin the
  // viewed hour on entry, including when that hour is still the live frame.
  const canRead = !sim.offline && !mismatch && !!base;
  const detailHour = view ? sequence : canRead && !sim.pinned ? latestReady : 0;
  const waitingHour = canRead && !detailHour && session
    ? (sim.pinned ? [sequence] : Array.from({ length: session.sequence }, (_, i) => i + 1)).find(n =>
        !(n === sequence && obsolete) && (
          ["queued", "computing", "assessing"].includes(session.impacts[n]?.status) ||
          (!session.impacts[n] && session.impact_steps?.includes(n) && gold && session.status === "running")
        )) : undefined;
  const selectable = detailHour || waitingHour;
  function openDetail(next: "impact" | "routing", hour = selectable) {
    if (!hour) return;
    sim.setPinned(hour);
    setTab(next);
  }
  function followRain() {
    sim.setPinned(0);
    setTab("rain");
  }
  const active = view || (sim.pinned && waitingHour) ? tab : "rain";
  const explanation = useExplanation(view, selected, active === "impact");
  const [showKg, setShowKg] = useState(true);
  const { map: kgNetwork, setKind: setKgKind } = useImpactMap(mapped, explanation.network);
  const routing = useRouting(view, active === "routing");
  const playing = session?.status === "running";
  const controllable = session && ["running", "ready", "paused"].includes(session.status);
  const locked = busy || !token.trim() || !!sim.offline || !!mismatch;
  const viewed = session && new Date(Date.parse(session.start) + (Math.max(1, sequence) - 1) * 3600000).toISOString();

  const label = "MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH";
  const sourceName = source === "synthetic" ? "Mưa tự tạo" : "Bản sao PDIR-Now";
  return <SimulationNotice.Provider value={label + " · " + sourceName}>
  <main className="simulation">
    <div className="sim-banner">
      <strong>{label}</strong>
      <span>{sourceName}</span>
      {session && <span>{saved && "Phiên đã lưu · "}{statuses[session.status]} · {session.sequence}/{session.hours}</span>}
      {viewed && <b>{sequence ? "Mốc xem" : "Giờ đầu"} · {localTime(viewed)} UTC+7</b>}
    </div>
    {session && <div className="sim-play">
      {controllable && <>
        <button className="sim-primary" disabled={locked} onClick={() =>
          command(playing ? "pause" : session.status === "ready" ? "start" : "resume")}>
          {playing ? <Pause /> : <Play />}{playing ? "Tạm dừng" : session.status === "ready" ? "Bắt đầu" : "Tiếp tục"}
        </button>
        <button disabled={locked || playing} onClick={() => command("step")}><StepForward />Bước 1 giờ</button>
        <button disabled={busy || !token.trim()} onClick={() => command("stop")}><Square />Dừng</button>
      </>}
      <select aria-label="Mốc mô phỏng" value={sim.pinned} onChange={e => {
        sim.setPinned(Number(e.target.value));
        setTab("rain");
      }}>
        <option value={0}>Theo giờ đang phát</option>
        {Array.from({ length: session.sequence }, (_, i) => <option key={i} value={i+1}>
          {i+1} · {localTime(new Date(Date.parse(session.start) + i * 3600000).toISOString())}
          {session.impacts[i+1]?.preview_ready ? " · Có bản tạm" :
            session.impacts[i+1]?.status === "published" ? " · Đã công bố" :
            ["queued", "computing", "assessing"].includes(session.impacts[i+1]?.status) ? " · Đang xử lý" : ""}
        </option>)}
      </select>
      {sim.pinned > 0 && <button onClick={followRain}>Theo giờ đang phát</button>}
      {canRead && latestReady > 0 && latestReady !== sequence &&
        <button className="sim-primary" onClick={() => openDetail("impact", latestReady)}>
          Xem tác động mốc {latestReady}
        </button>}
      <button disabled={!gold || locked || session.status === "stopped" || session.status === "failed" || !current?.graph_version || !!pending || !!target}
        onClick={() => {
          openDetail("impact", sequence);
          void command("request_impact");
        }}>Tính tác động</button>
      <span role="status">{obsolete ? "Tác động đã cũ" : preview ? "Có tác động tạm · Đang chờ Gold" : pending ? "Đang tính tác động" :
        target ? "Đã công bố tác động" : impact?.status === "cancelled" ? "Đã hủy yêu cầu" : impact?.status === "failed" ? "Tính tác động thất bại" :
        !gold ? "Chưa bật tính tác động" : !current?.graph_version && sequence ? "Chưa đủ bằng chứng đồ thị" : ""}</span>
    </div>}
    {(sim.error || sim.offline || mismatch) && <div className="notice" role="alert">
      {sim.error || sim.offline || "Phạm vi hoặc phiên bản lưu vực không khớp."}
    </div>}
    <div className="workspace">
      <section className="map-panel" aria-label="Bản đồ lưu vực mô phỏng">
        {active === "impact" && <ImpactMapControl visible={showKg} toggle={setShowKg} map={kgNetwork} setKind={setKgKind} />}
        <div className="map-tools">
          <select aria-label="Chọn lưu vực" value={selected}
            onChange={e => { choose(e.target.value); setFocus({ basin: e.target.value }); }}>
            <option value="">Chọn lưu vực</option>
            {base?.features.map(({ properties: p }) => <option key={p.basin_id}>{p.basin_id}</option>)}
          </select>
          <button onClick={() => setFocus({})}>Toàn vùng</button>
          <span className="muted">{current ? "Bản tạm · " + current.revision.slice(0, 8) :
            !session && source === "synthetic" ? Object.keys(draft.rain).length + " lưu vực đã chọn" : "Ranh giới Silver"}</span>
        </div>
        <div className="map-stage">
          <BasinMap layer={mapped} selected={selected} onSelect={choose} places={places}
            selectedBasins={!session && source === "synthetic" ? Object.keys(draft.rain) : undefined}
            published={!!current} reference={reference} version={base?.basin_version} focus={focus} basemap="dark"
            opacity={0.68} filter="ALL" metric="priority" overlays={overlays} overlay={explanation.data?.overlay}
            kgNetwork={active === "impact" && showKg ? kgNetwork?.data : undefined}
            selectGraphNode={active === "impact" && showKg ? explanation.selectMapNode : undefined}
            highlighted={explanation.focusedFeature} followHighlight={active !== "impact"}
            origin={routing.origin} destination={routing.destination}
            route={routing.mapResult}
            pickPoints={routing.pickSide === "origin" ? routing.origins : routing.pickSide ? routing.destinations : undefined}
            mapPoints={active === "routing" && !routing.result ? [...routing.origins, ...routing.destinations] : undefined}
            onPick={point => { if (routing.pickSide) routing.changePoint(routing.pickSide, point); }} />
          {!base && <button className="map-message" onClick={() => retry(refresh+1)}>Chưa có ranh giới · Tải lại</button>}
          {active === "impact" && <div className="map-caption">Nguy cơ mô phỏng
            {showKg && kgNetwork && <ImpactMapSummary map={kgNetwork} />}</div>}
          <div className="credits"><a href="/geography/credits.txt" target="_blank" rel="noreferrer">
            © OpenStreetMap · HydroSHEDS · Copernicus · Địa giới
          </a></div>
        </div>
        <div className="legend" aria-label="Chú giải bản đồ">{current ? Object.entries(levels).map(([key, item]) =>
          <span key={key}><i style={{ background: item.color }} />{item.label} <b>{counts[key] ?? 0}</b></span>) :
          <span>Chọn một hoặc nhiều lưu vực trên bản đồ hoặc theo mã.</span>}</div>
      </section>
      <div className="workspace-sidebar">
        <div className="sim-controls">
          {session && <div className="sim-row">
            <code>{session.simulation_id}</code>
            <button disabled={busy || playing} onClick={reset}>Phiên mới</button>
          </div>}
          {(!session || saved || !!sim.error) && <input type="password" aria-label="Mã điều khiển"
            placeholder="Mã điều khiển" autoComplete="off" value={token}
            onChange={e => sim.setToken(e.target.value)} />}
          {!session ? <ScenarioEditor sim={sim} draft={draft} gold={gold} /> : <>
            <div className="window-tabs">
              <button aria-pressed={active === "rain"} onClick={() => setTab("rain")}>Mưa</button>
              <button aria-pressed={active === "impact"} disabled={!selectable} onClick={() => openDetail("impact")}>Tác động và KG</button>
              <button aria-pressed={active === "routing"} disabled={!selectable} onClick={() => openDetail("routing")}>Định tuyến</button>
            </div>
            {preview && active === "routing" && <p className="sim-hit">Tuyến tạm tính · Sẽ tính lại khi Gold công bố.</p>}
            {sim.pinned > 0 && <p className="muted">Đang xem mốc {sequence}{playing && " · Mưa đang phát đến mốc " + session.sequence}</p>}
            {active !== "rain" && !view && <p role="status">Đang tính tác động mốc {sequence}. Kết quả sẽ tự hiện khi sẵn sàng.</p>}
            {active === "rain" && !view && current && !sim.offline && <p className="muted">{detailHour ?
              "Tác động và định tuyến sẽ mở mốc " + detailHour + " có kết quả gần nhất." :
              selectable ? "Đang tính mốc " + selectable + ". Chọn tab để giữ mốc và tự mở khi có kết quả." :
              "Chọn mốc đã tính hoặc bấm Tính tác động để xem đồ thị và định tuyến."}</p>}
            {active === "rain" && (current ?
              <Evidence selected={selected} frame={current} choose={choose} localTime={localTime} /> :
              sequence ? <p>Chưa có kết quả ở mốc này.</p> :
              <Preview selected={selected} session={session} rain={session.source === "synthetic" ? draft.rain[selected] : undefined} />)}
          </>}
        </div>
        {active === "impact" && preview && <ExposurePreview preview={preview} selected={selected}
          choose={id => { choose(id); setFocus({ basin: id }); }} />}
        {active === "impact" && view && <ImpactExplorer target={view} explanation={explanation} basin={selected}
          basinGeometry={current ? mapped : null}
          onSelect={id => { choose(id); setFocus({ basin: id }); }} />}
        {active === "routing" && view && <RoutingPanel target={view} routing={routing} stale={false} />}
      </div>
    </div>
    <footer>
      <span>Chỉ dùng cho nghiên cứu, không dùng để cảnh báo hoặc hướng dẫn sơ tán.</span>
      {current?.received_at && <span>Nhận · {localTime(current.received_at)}</span>}
      {current?.published_at && <span>Công bố tạm · {localTime(current.published_at)}</span>}
      {target && <span title={target.release_id}>Tác động · {target.release_id.slice(-8)}</span>}
    </footer>
  </main>
  </SimulationNotice.Provider>;
}

export default function SimulationPanel(props: Props) {
  const [key, reset] = useState(0);
  return <SimulationWorkspace {...props} key={key} reset={() => reset(key + 1)} />;
}
