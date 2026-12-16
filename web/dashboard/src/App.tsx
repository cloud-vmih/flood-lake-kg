import { lazy, Suspense, useEffect, useMemo, useState } from "react";

import type { RunMode } from "./api/client";
import { BasinPanel } from "./features/basins/BasinPanel";
import { ImpactExplorer, useExplanation } from "./features/basins/ImpactExplorer";
import { Overview, Summary, priorities, type Metric, type PriorityFilter } from "./features/basins/Overview";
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

import {
  Activity,
  ArrowLeft,
  CalendarClock,
  CircleHelp,
  Expand,
  History,
  LayoutDashboard,
  Map as MapIcon,
  Minimize,
  Network,
  PanelLeft,
  Radio,
  Route,
  Waves,
  X,
} from "lucide-react";
import { MapThemes, ThemeLegend, ThemeCaption, AssetFilters, themes } from "./features/basins/MapThemes";
import { useFacilities, useThematicMap } from "./features/basins/mapData";
import { MapTools } from "./features/basins/MapTools";
import { LivePanel } from "./features/basins/LivePanel";
import { usePlaces, type ReferenceKey, type Focus } from "./features/basins/geography";

const params = new URLSearchParams(window.location.search);
const BasinMap = lazy(() => import("./features/basins/BasinMap"));

const defaultScope = import.meta.env.VITE_DASHBOARD_SCOPE_ID || "basins-2c75c47118ca1bb22cf92dbd";
const scope = params.get("scope") || defaultScope;
const initialMode: RunMode = params.get("mode") === "live" ? "operational" : "retrospective";
const [page, recordId] = window.location.pathname.split("/").filter(Boolean);
const timestamp = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh",
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

function localTime(value: string): string {
  return timestamp.format(new Date(value));
}

function useCurrentMinute() {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    let timer: number;
    function sync() {
      const instant = Date.now();
      setNow(instant);
      window.clearTimeout(timer);
      timer = window.setTimeout(sync, 60000 - (instant % 60000));
    }
    sync();
    document.addEventListener("visibilitychange", sync);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener("visibilitychange", sync);
    };
  }, []);
  return now;
}

export default function App() {
  const now = useCurrentMinute();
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

  const [refresh, setRefresh] = useState(0);
  const [replayId, setReplayId] = useState(page === "replay" ? (recordId ?? "") : params.get("replay") || "");
  const [eventId, setEventId] = useState(page === "events" ? (recordId ?? "") : "");
  const [slotIndex, setSlotIndex] = useState<number | null>(null);
  const [playReset, setPlayReset] = useState(0);
  const replay = useReplay(
    scope,
    replayId,
    mode === "retrospective" && workspace !== "events" && (!params.has("release") || Boolean(replayId)),
  );
  const timeline = replay.timeline;
  const index = slotIndex ?? Math.max(0, timeline?.slots.findIndex((item) => item.release_refs.length > 0) ?? 0);
  const replaySlot = timeline?.slots[index];
  const replayRef = replaySlot?.release_refs.find((ref) => ref.product_view === "CURRENT");
  const showRelease =
    mode === "operational" ||
    (!replay.loading && (params.has("release") || replayRef !== undefined) && !replay.error);
  const { view, phase, error } = usePublishedView(
    mode,
    scope,
    mode === "retrospective" ? replayRef?.release_id || pinnedRelease : "",
    mode === "retrospective" ? replayRef?.target_time || slot : "",
    refresh,
    showRelease && workspace !== "events",
    hours,
    mode === "operational" ? product : "CURRENT",
  );
  const layer = view?.layer ?? null;
  const replayReference =
    timeline?.slots.flatMap((item) => item.release_refs).find((ref) => ref.product_view === "CURRENT")
      ?.release_id ?? "";
  const base = useBasinBase(
    scope,
    replayReference,
    workspace !== "events" &&
      !layer &&
      ((mode === "operational" && phase !== "loading") || Boolean(replayReference)),
    refresh,
  );
  const live = useLiveWeather(scope, selected, mode === "operational" && workspace !== "events", () =>
    setRefresh((value) => value + 1),
  );
  const geometry = layer ?? base;
  const basinOptions = geometry?.features.map(({ properties }) => properties.basin_id) ?? live?.basin_ids ?? [];
  const basin = basinOptions.includes(selected) || (!geometry && timeline) ? selected : "";
  const basinProperties = geometry?.features.find((feature) => feature.properties.basin_id === basin)?.properties;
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
  function openReplay(id: string) {
    setReplayId(id);
    setMode("retrospective");
    setSlotIndex(null);
    setWorkspace("overview");
    select("");
    setFocus({});
    setFilter("ALL");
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

  const places = usePlaces();
  const [reference, setReference] = useState<ReferenceKey[]>([
    "places",
    "relief",
    "rivers",
    "roads",
    "communes",
    "basins",
  ]);
  const [focus, setFocus] = useState<Focus | null>(null);
  const [wide, setWide] = useState(false);
  const [full, fullScreen] = useState(false);
  useEffect(() => {
    if (!full) return;
    const close = (e: KeyboardEvent) => {
      if (e.key === "Escape" && !document.querySelector(".layer-list")) fullScreen(false);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [full]);
  const [help, showHelp] = useState(false);
  const isLive = mode === "operational";
  const screen = workspace === "map" ? panel : workspace;
  const nav = [
    ["overview", "Tổng quan", "Tổng quan", LayoutDashboard],
    ["basin", "Bản đồ", "Bản đồ và lưu vực", MapIcon],
    ["impact", "Tác động", "Phơi nhiễm và KG", Network],
    ["routing", "Định tuyến", "So sánh tuyến", Route],
    ["events", "Sự kiện", "Sự kiện lịch sử", CalendarClock],
  ] as const;
  function navigate(key: (typeof nav)[number][0]) {
    setWorkspace(key === "events" || key === "overview" ? key : "map");
    setPanel(key === "routing" || key === "impact" ? key : "basin");
    fullScreen(false);
    if (key === "overview") {
      select("");
      setFilter("ALL");
      setFocus({});
    }
  }
  function choose(id: string) {
    select(id);
    if (
      filter !== "ALL" &&
      id &&
      !layer?.features.some((f) => f.properties.basin_id === id && basinPriority(f.properties) === filter)
    )
      setFilter("ALL");
    if (id && screen === "overview" && !full) navigate("basin");
  }
  const sourceTime = live?.sources
    .flatMap((source) =>
      source.model_run_time ? [source.model_run_time] : source.windows.map((w) => w.window_end),
    )
    .sort((a, b) => Date.parse(b) - Date.parse(a))[0];
  const shownMetric = layer || themes.some(([key]) => key === metric) ? metric : "priority";
  const [assets, toggleAssets] = useState(false);
  const [hidden, hide] = useState<string[]>([]);
  const [rainSource, setRainSource] = useState("rain");
  const [exactForecast, setExact] = useState(false);
  const version = view?.release.basin_version ?? base?.basin_version;
  const referenceId = layer?.release_id ?? (!isLive ? replayReference : "");
  const inventory = useFacilities(
    scope,
    referenceId,
    assets && workspace !== "events" && (isLive || !!referenceId),
  );
  const assetData = inventory?.data?.basin_version === version ? inventory?.data : undefined;
  const visibleAssets = useMemo(
    () => assetData?.features.filter((item) => !hidden.includes(item.properties.category)),
    [assetData, hidden],
  );
  const forecastTime = exactForecast
    ? new Date((Math.floor(now / 3600000) + horizon) * 3600000).toISOString()
    : "";
  const thematic = useThematicMap(
    geometry,
    version,
    scope,
    shownMetric,
    isLive,
    isLive ? undefined : clock,
    rainSource,
    forecastTime,
    live?.sources
      .filter((s) => s.status === "PROVISIONAL")
      .map((s) => s.event_id)
      .join(",") ?? "",
    workspace !== "events",
  );
  function chooseHorizon(n: number) {
    setExact(n !== 0);
    if (n) setHorizon(n);
  }
  function chooseMetric(key: Metric) {
    setMetric(key);
    setFilter("ALL");
  }

  const displayTime = clock ?? sourceTime;
  const status =
    replay.loading || phase === "loading" || (isLive && !view && (!live || live.loading))
      ? "Đang tải"
      : view?.status === "STALE"
        ? "Quá hạn"
        : phase === "error"
          ? "Lỗi kết nối"
          : view
            ? "Đã công bố"
            : sourceTime
              ? "Chỉ thời tiết"
              : "Chưa công bố";
  const mapMessage = replay.loading
    ? "Đang tải timeline hồi cứu…"
    : replaySlot && !replayRef
      ? "Giờ này chưa có release hồi cứu."
      : !isLive && !timeline && !params.has("release")
        ? "Chưa có timeline hồi cứu dùng GSMaP Standard hoặc ERA5-Land."
        : phase === "empty"
          ? isLive
            ? product === "PROJECTED"
              ? "Chưa có release Gold dự phóng."
              : "Chưa có release Live cho Sơn La."
            : "Chưa có release hồi cứu cho phạm vi này."
          : phase === "error"
            ? "Chưa tải được bản đồ."
            : "Đang đọc ranh giới và đánh giá…";
  return (
    <div className={"app" + (wide ? " wide-nav" : "") + (full ? " full-map" : "")}>
      <header className="topbar">
        <div className="brand">
          <span className="brand-mark">
            <Waves />
          </span>
          <strong>
            FloodLake<span>KG</span>
          </strong>
        </div>
        <div className="project">
          <h1>Nguy cơ lũ quét</h1>
          <span>Sơn La</span>
        </div>
        <nav className="modes" aria-label="Chế độ xem">
          <button
            aria-pressed={isLive}
            onClick={() => {
              changeMode("operational");
              if (workspace === "events") navigate("overview");
              setFilter("ALL");
            }}
          >
            <Radio />
            Trực tiếp
          </button>
          <button
            aria-pressed={!isLive}
            onClick={() => {
              changeMode("retrospective");
              if (workspace === "events") navigate("overview");
              setFilter("ALL");
            }}
          >
            <History />
            Phát lại lịch sử
          </button>
        </nav>
        <div className="release-info">
          <div className="release-time current-clock">
            <span>Hiện tại · UTC+7</span>
            <strong data-testid="current-time">{localTime(new Date(now).toISOString())}</strong>
          </div>
          {workspace !== "events" && (
            <>
              <div className="release-time">
                <span>{!clock && sourceTime ? "Mốc nguồn" : "Giờ hiệu lực"} · UTC+7</span>
                <strong data-testid="target-time">{displayTime ? localTime(displayTime) : "—"}</strong>
              </div>
              <span className={"status-pill " + (status === "Đã công bố" ? "good" : "")}>
                <i />
                {status}
              </span>
            </>
          )}
        </div>
      </header>
      <nav className="workspace-nav" aria-label="Màn hình dashboard">
        <button
          className="collapse"
          aria-label={wide ? "Thu gọn menu" : "Mở rộng menu"}
          onClick={() => setWide(!wide)}
        >
          <PanelLeft />
        </button>
        {nav.map(([id, short, name, Icon]) => (
          <button
            key={id}
            title={name}
            aria-label={name}
            aria-pressed={screen === id}
            onClick={() => navigate(id)}
          >
            <Icon />
            <span>{wide ? name : short}</span>
          </button>
        ))}
        <button className="help" aria-label="Hướng dẫn" onClick={() => showHelp(true)}>
          <CircleHelp />
          <span>Trợ giúp</span>
        </button>
      </nav>
      <main>
        {workspace === "events" ? (
          <Events
            scope={scope}
            initial={eventId}
            localTime={localTime}
            onReplay={openReplay}
            onChoose={setEventId}
          />
        ) : (
          <>
            {(phase === "error" || stale || replay.error) && (
              <div className="notice" role="alert">
                <span>
                  {replay.error || error || "Bản công bố đã quá hạn. Kiểm tra giờ hiệu lực."}
                  {error && view ? " Đang giữ bản đã tải gần nhất." : ""}
                </span>
                {error && <button onClick={retry}>Thử lại</button>}
              </div>
            )}
            <Summary
              geometry={geometry}
              filter={filter}
              onFilter={(value) => {
                navigate("overview");
                setFilter(value);
              }}
              published={!!layer}
            />
            <div className="workspace">
              <section className="map-panel" aria-label="Bản đồ lưu vực">
                <MapThemes
                  metric={shownMetric}
                  setMetric={chooseMetric}
                  assets={assets}
                  toggle={() => toggleAssets(!assets)}
                />
                <MapTools
                  facilities={visibleAssets}
                  live={isLive}
                  rainSource={rainSource}
                  setRainSource={setRainSource}
                  horizon={exactForecast ? horizon : 0}
                  setHorizon={chooseHorizon}
                  places={places}
                  geometry={geometry}
                  focus={setFocus}
                  options={basinOptions}
                  selected={basin}
                  select={choose}
                  metric={shownMetric}
                  setMetric={chooseMetric}
                  hours={hours}
                  setHours={setHours}
                  reference={reference}
                  setReference={setReference}
                  published={!!layer}
                />
                {assets && (
                  <AssetFilters
                    data={assetData}
                    failed={inventory?.error || (!!inventory?.data && !assetData)}
                    hidden={hidden}
                    change={hide}
                  />
                )}
                <div className="map-stage">
                  <Suspense fallback={<div className="map-canvas" />}>
                    <BasinMap
                      layer={thematic.mapped}
                      facilities={visibleAssets}
                      version={version}
                      selected={basin}
                      onSelect={choose}
                      origin={routing.origin}
                      destination={routing.destination}
                      route={routing.mapResult}
                      places={places}
                      focus={focus}
                      reference={reference}
                      published={!!layer}
                      pickPoints={
                        routing.pickSide === "origin"
                          ? routing.origins
                          : routing.pickSide === "destination"
                            ? routing.destinations
                            : undefined
                      }
                      onPick={(id) => {
                        if (routing.pickSide) routing.changePoint(routing.pickSide, id);
                      }}
                      metric={shownMetric}
                      filter={layer ? filter : "ALL"}
                      overlays={overlays}
                      overlay={explanation.data?.overlay}
                      highlighted={explanation.focusedFeature}
                    />
                  </Suspense>
                  <button
                    className="square maximize"
                    title={full ? "Thu nhỏ bản đồ" : "Phóng to bản đồ"}
                    aria-label={full ? "Thu nhỏ bản đồ" : "Phóng to bản đồ"}
                    onClick={() => fullScreen(!full)}
                  >
                    {full ? <Minimize /> : <Expand />}
                  </button>
                  <div className="map-caption">
                    {shownMetric !== "priority" ? (
                      <ThemeCaption
                        metric={shownMetric}
                        state={thematic}
                        live={isLive}
                        hours={hours}
                        clock={clock}
                        localTime={localTime}
                        now={now}
                      />
                    ) : layer ? (
                      layer.features.length +
                      " lưu vực · Đánh giá " +
                      view?.release.product_view +
                      " " +
                      hours +
                      " giờ"
                    ) : base ? (
                      base.features.length + " lưu vực · Ranh giới Silver"
                    ) : (
                      "Phạm vi Sơn La"
                    )}
                  </div>
                  {!layer && shownMetric === "priority" && (
                    <div role="status" className={base ? "map-context" : "map-message"}>
                      {mapMessage}
                    </div>
                  )}
                  <div className="map-keys" role="group" aria-label="Lớp đường và ranh giới">
                    {(
                      [
                        ["communes", "Xã, phường"],
                        ["basins", "Lưu vực"],
                        ["roads", "Đường"],
                        ["rivers", "Sông, suối"],
                      ] as const
                    ).map(([key, name]) => (
                      <button
                        key={key}
                        aria-pressed={reference.includes(key)}
                        onClick={() =>
                          setReference(
                            reference.includes(key) ? reference.filter((k) => k !== key) : [...reference, key],
                          )
                        }
                      >
                        <i className={"key-" + key} />
                        {name}
                      </button>
                    ))}
                  </div>
                  {routing.pickSide && (
                    <button className="pick-notice" onClick={() => routing.setPickSide(null)}>
                      Chọn điểm {routing.pickSide === "origin" ? "đi" : "đến"} trên bản đồ <X />
                    </button>
                  )}
                  <div className="credits">
                    <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">
                      © OpenStreetMap
                    </a>
                    {" · "}
                    <a href="/geography/credits.txt" target="_blank" rel="noreferrer">
                      HydroSHEDS · Copernicus · ESA · Địa giới 2025
                    </a>
                  </div>
                </div>
                <div className="legend" aria-label="Chú giải bản đồ">
                  {shownMetric !== "priority" ? (
                    <ThemeLegend state={thematic} metric={shownMetric} selected={basin} />
                  ) : layer ? (
                    <>
                      {priorities.map((level) => (
                        <span key={level}>
                          <i style={{ background: levels[level].color }} />
                          {levels[level].label} <b>{counts[level]}</b>
                        </span>
                      ))}
                      <button
                        aria-label="Cách đọc mức ưu tiên"
                        title="Cách đọc mức ưu tiên"
                        onClick={() => showHelp(true)}
                      >
                        <CircleHelp />
                      </button>
                    </>
                  ) : (
                    <span>Ranh giới và địa hình tham khảo</span>
                  )}
                </div>
              </section>
              <div className="workspace-sidebar" key={screen + basin}>
                {isLive && panel === "basin" && (
                  <>
                    <PointForecast basin={selected} onSelectBasin={select} />
                    <label className="product">
                      Sản phẩm
                      <select
                        value={product}
                        onChange={(e) => setProduct(e.target.value === "PROJECTED" ? "PROJECTED" : "CURRENT")}
                      >
                        <option value="CURRENT">Đánh giá hiện tại</option>
                        <option value="PROJECTED">Đánh giá dự phóng Gold</option>
                      </select>
                    </label>
                    <LivePanel
                      now={now}
                      live={live}
                      selected={basin}
                      horizon={horizon}
                      setHorizon={chooseHorizon}
                      localTime={localTime}
                    />
                  </>
                )}
                {(screen === "overview" || (screen === "basin" && !basin)) && layer ? (
                  <Overview
                    geometry={layer}
                    places={places}
                    filter={filter}
                    hours={hours}
                    select={(id) => {
                      choose(id);
                      setFocus({ basin: id });
                    }}
                  />
                ) : routePanelOpen ? (
                  <RoutingPanel target={target} routing={routing} stale={stale} />
                ) : panel === "impact" ? (
                  <>
                    {explanation.data && (
                      <div className="overlay-control">
                        {(
                          [
                            ["river", "Sông"],
                            ["facility", "Công trình"],
                            ["road", "Đường từ Gold"],
                          ] as const
                        ).map(([key, name]) => (
                          <label key={key}>
                            <input
                              type="checkbox"
                              checked={overlays.includes(key)}
                              onChange={(e) =>
                                setOverlays((current) =>
                                  e.target.checked ? [...current, key] : current.filter((i) => i !== key),
                                )
                              }
                            />
                            {name}
                          </label>
                        ))}
                      </div>
                    )}
                    <ImpactExplorer
                      explanation={explanation}
                      basin={basin}
                      target={target}
                      onSelect={(id) => {
                        choose(id);
                        setFocus({ basin: id });
                      }}
                    />
                  </>
                ) : (
                  <>
                    {basin && (
                      <div className="detail-nav">
                        <button onClick={() => navigate("overview")}>
                          <ArrowLeft />
                          Tổng quan
                        </button>
                        <button onClick={() => navigate("impact")}>
                          <Network />
                          Xem tác động
                        </button>
                      </div>
                    )}
                    <BasinPanel
                      basin={basin}
                      target={target}
                      mode={mode}
                      hours={hours}
                      setHours={setHours}
                      properties={basinProperties}
                    />
                    {timeline && basin && (
                      <ReplaySeries
                        runId={timeline.run.replay_run_id}
                        basin={basin}
                        hours={hours}
                        selected={index}
                        localTime={localTime}
                        onSelect={(next) => {
                          setSlotIndex(next);
                          setPlayReset((v) => v + 1);
                        }}
                      />
                    )}
                  </>
                )}
                {screen === "overview" && (
                  <button className="shortcut" onClick={() => navigate("routing")}>
                    <Route />
                    Định tuyến
                  </button>
                )}
              </div>
            </div>
            {timeline && (
              <ReplayControls
                key={timeline.run.replay_run_id}
                timeline={timeline}
                runs={replay.runs}
                index={index}
                onIndex={setSlotIndex}
                onRun={(id) => {
                  setReplayId(id);
                  setSlotIndex(null);
                }}
                loading={phase === "loading"}
                localTime={localTime}
                playReset={playReset}
              />
            )}
            <footer>
              {!isLive && view && !timeline && (
                <label>
                  Giờ hồi cứu
                  <select
                    value={
                      view.release.target_times.find(
                        (t) => Date.parse(t) === Date.parse(target?.target_time ?? ""),
                      ) ?? ""
                    }
                    onChange={(e) => {
                      setPinnedRelease(view.release.release_id);
                      setSlot(e.target.value);
                    }}
                  >
                    {view.release.target_times.map((t) => (
                      <option key={t} value={t}>
                        {localTime(t)}
                      </option>
                    ))}
                  </select>
                </label>
              )}
              <span>
                <Activity />
                {isLive ? "Theo dõi hiện tại" : "Tái dựng từ dữ liệu lịch sử"} · HydroBASINS L12
              </span>
              {view && (
                <span title={view.release.release_id}>
                  Bản {view.release.release_id.slice(-8)} · Công bố {localTime(view.release.published_at)}
                </span>
              )}
              <span>Chỉ dùng cho nghiên cứu</span>
            </footer>
          </>
        )}
      </main>
      {help && (
        <dialog
          className="guide"
          ref={(el) => {
            if (el && !el.open) el.showModal();
          }}
          onClose={() => showHelp(false)}
        >
          <div className="rank-heading">
            <h2>Đọc bản đồ nguy cơ</h2>
            <button aria-label="Đóng" className="square" onClick={() => showHelp(false)}>
              <X />
            </button>
          </div>
          <p>
            Chọn địa danh, mã hoặc vùng trên bản đồ. Đổi cửa sổ 1, 3 hoặc 6 giờ để xem các tín hiệu kết thúc tại
            giờ đã chọn.
          </p>
          {priorities.map((key, i) => (
            <p key={key}>
              <strong style={{ color: levels[key].color }}>{levels[key].label}</strong> ·{" "}
              {
                [
                  "Mưa dư và runoff đều đạt ngưỡng của lưu vực.",
                  "Một trong hai tín hiệu đạt ngưỡng. Hãy kiểm tra cả độ phủ.",
                  "Đủ hai tín hiệu và cả hai dưới ngưỡng. Vẫn cần xem điều kiện tại chỗ.",
                  "Chưa đủ căn cứ để xếp mức. Dấu gạch ngang biểu thị số liệu chưa có.",
                ][i]
              }
            </p>
          ))}
          <p>
            Bảng tác động và tuyến dùng đánh giá chính 3 giờ. Địa danh là điểm tham khảo trong vùng. Tên xã có thể
            đặt ở một điểm trong địa giới xã.
          </p>
          <p>
            Thời tiết tạm tính được hiển thị riêng cho đến khi có đánh giá công bố. Đây là mô phỏng nghiên cứu,
            không dùng làm chỉ dẫn sơ tán thực tế.
          </p>
        </dialog>
      )}
    </div>
  );
}
