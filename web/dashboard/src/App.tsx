import { PriorityTrend, usePriorityTrend } from "./features/replay/PriorityTrend";
import { LiveTrialSummary } from "./features/basins/LiveThresholdTrial";
import { lazy, Suspense, useEffect, useMemo, useRef, useState } from "react";

import { get, type BasinGeometry, type RunMode } from "./api/client";
import { BasinPanel, useBasinDetail } from "./features/basins/BasinPanel";
import { ImpactExplorer, ImpactMapControl, ImpactMapSummary, useExplanation } from "./features/basins/ImpactExplorer";
import { useImpactMap } from "./features/basins/impactNetwork";
import { Overview, Summary, priorities, type Metric, type PriorityFilter } from "./features/basins/Overview";
import { basinPriority, levels, mapPriority, residentPriorityLabels, trialLevels } from "./features/basins/priority";
import { forecastEnd, forecastHours, hasForecastHour, useLiveWeather } from "./features/basins/liveWeather";
import { useBasinBase } from "./features/basins/useBasinBase";
import { useLiveImpact } from "./features/basins/useLiveImpact";
import { outlookStatus } from "./features/basins/forecastOutlook";
import { ReplayControls } from "./features/replay/ReplayControls";
import { Events } from "./features/replay/Events";
import { ReplaySeries } from "./features/replay/ReplaySeries";
import { useReplay } from "./features/replay/useReplay";
import { OperationsPanel } from "./features/routing/OperationsPanel";
import { RoutingPanel } from "./features/routing/RoutingPanel";
import { useRouting } from "./features/routing/useRouting";
import { useCandidatePoints } from "./features/routing/candidatePoints";
import { DataOps } from "./features/dataops/DataOps";
import { PointForecast } from "./features/tomorrow/PointForecast";
import { usePublishedView } from "./state/context";
import { useIdentity, type DashboardIdentity } from "./state/identity";
import { readDashboardTheme, saveDashboardTheme, type DashboardTheme } from "./state/theme";
import { useDashboardNavigation } from "./state/useDashboardNavigation";

import {
  Activity,
  ArrowLeft,
  BookOpen,
  CalendarClock,
  ChartNoAxesCombined,
  CircleAlert,
  CircleHelp,
  CloudRain,
  Database,
  Expand,
  History,
  FlaskConical,
  LayoutDashboard,
  LogOut,
  Map as MapIcon,
  Minimize,
  LogIn,
  Network,
  PanelLeft,
  Radio,
  Layers,
  Route,
  Settings,
  Shield,
  SlidersHorizontal,
  Users,
  Waves,
  X,
} from "lucide-react";
import { MapThemes, ThemeLegend, ThemeCaption, AssetFilters, RainScale, themes } from "./features/basins/MapThemes";
import { sourceNames, useFacilities, useRainMap, useThematicMap, useTrialMap, valueLabel } from "./features/basins/mapData";
import { nativeRainSources, nativeValueKinds, useNativeRain } from "./features/basins/nativeRain";
import { RainControls, type RainMode } from "./features/basins/RainControls";
import { MapTools } from "./features/basins/MapTools";
import { LivePanel } from "./features/basins/LivePanel";
import { LiveHistory } from "./features/basins/LiveHistory";
import { Methods } from "./features/basins/Methods";
import "./resident.css";
import { ResidentSummary, BasinList } from "./features/basins/ResidentSummary";
import { ResidentPanel } from "./features/basins/ResidentPanel";
import { ResidentWeather } from "./features/basins/ResidentWeather";
import { OfficerPanel } from "./features/basins/OfficerPanel";
import { accessibilityMap, useOfficerRelease } from "./features/basins/useOfficerRelease";
import { SonLa } from "./features/basins/SonLa";
import { usePlaces, within, type ReferenceKey, type Focus } from "./features/basins/geography";
import { filterBasinGeometry, useCommuneGroups } from "./features/basins/useCommuneGroups";
import { MapDataOverlays, useOverlaySurfaces, type MapDataLayers } from "./features/basins/MapDataOverlays";

const SimulationPanel = lazy(() => import("./features/basins/SimulationPanel"));
const BasinMap = lazy(() => import("./features/basins/BasinMap"));
const residentLayers = [
  ["rivers", "Sông, suối"],
  ["roads", "Đường giao thông"],
  ["communes", "Ranh giới xã/phường"],
] as const;
const audiences = [
  ["analyst", "Khí tượng thủy văn", CloudRain],
  ["officer", "Cán bộ điều phối", Shield],
  ["resident", "Tra cứu người dân", Users],
] as const;

const defaultScope = import.meta.env.VITE_DASHBOARD_SCOPE_ID || "basins-2c75c47118ca1bb22cf92dbd";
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
  const access = useIdentity(defaultScope);
  if (!access) return <main className="notice" role="status">Đang kiểm tra quyền truy cập…</main>;
  return <Dashboard access={access} />;
}

function Dashboard({ access }: { access: DashboardIdentity }) {
  const {
    page, params, requested, authorized, audience, setAudience, mode, changeRunMode,
    panel, setPanel, workspace, setWorkspace, pinnedRelease, setPinnedRelease,
    slot, setSlot, historyAt, setHistoryAt, selected, select, replayId, selectReplay,
    eventId, setEventId, slotIndex, setSlotIndex,
  } = useDashboardNavigation(access);
  const now = useCurrentMinute();
  const [capabilities, setCapabilities] = useState<{ enabled: boolean; gold_enabled: boolean }>();
  const canSimulate = access.local_preview || access.permissions.includes("simulation.run");
  const canReadDataOps = access.local_preview || access.permissions.includes("dataops.read");
  const [simulate, setSimulate] = useState(canSimulate && params.get("mode") === "simulation");
  useEffect(() => {
    if (!canSimulate) return;
    const controller = new AbortController();
    let timer: number | undefined;
    let delay = 3000;
    async function checkSimulation() {
      // Nginx also returns enabled=false while simulation-api is starting.
      const flags = await get<{ enabled: boolean; gold_enabled: boolean }>(
        "simulations/capabilities", {}, controller.signal,
      ).catch(() => ({ enabled: false, gold_enabled: false }));
      if (controller.signal.aborted) return;
      setCapabilities(flags);
      if (flags.enabled !== true) {
        timer = window.setTimeout(checkSimulation, delay);
        delay = Math.min(delay * 2, 60000);
      }
    }
    void checkSimulation();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [canSimulate]);
  const simulation = simulate && capabilities?.enabled === true;
  const savedScenarioContext = page === "routing" && mode === "retrospective" && params.has("scenario")
    && authorized && requested !== "resident" && access.permissions.includes("scenario.write");
  const [selectedHours, setHours] = useState(3);
  const [trialOn, setTrialOn] = useState(params.get("threshold_demo") === "2025-07");
  const [trialHour, setTrialHour] = useState(20);
  const deniedMessage = access.authenticated
    ? "Tài khoản của bạn chưa được cấp quyền cho góc nhìn này."
    : "Góc nhìn này cần tài khoản đã được cấp quyền.";
  const [accessToast, setAccessToast] = useState<{ message: string } | null>(() =>
    !authorized && requested === "officer" ? { message: deniedMessage } : null,
  );
  useEffect(() => {
    if (!accessToast) return;
    const timeout = window.setTimeout(() => setAccessToast(null), 2800);
    return () => window.clearTimeout(timeout);
  }, [accessToast]);
  const [residentTab, setResidentTab] = useState<"risk" | "weather">("risk");
  const [rainMode, setRainMode] = useState<RainMode>("off");
  const [nativeSource, setNativeSource] = useState("");
  const [rainHours, setRainHours] = useState(1);
  const [rainStep, setRainStep] = useState(0);
  const [mapRainSource, setMapRainSource] = useState("rain");
  const [compareSource, setCompareSource] = useState("");
  const [locationNotice, setLocationNotice] = useState("");
  const [selectedArea, setSelectedArea] = useState<{ basin: string; name: string }>();
  const [accessGroup, setAccessGroup] = useState("");
  const [communeSelection, setCommuneSelection] = useState("");
  const resident = audience === "resident";
  const officer = audience === "officer";
  const residentRisk = resident && residentTab === "risk";
  const publicRead = resident && !access.local_preview;
  const wantedScope = params.get("scope") || defaultScope;
  const scope = publicRead ? access.public_scope : access.scopes.includes(wantedScope) || access.local_preview
    ? wantedScope : access.scopes[0] ?? defaultScope;
  const impactScreen = workspace === "map" && panel === "impact";
  const hours = resident || officer || impactScreen ? 3 : selectedHours;
  const analytical = !simulate && (workspace === "map" || workspace === "overview" || workspace === "resident");
  const [metric, setMetric] = useState<Metric>("priority");
  const [filter, setFilter] = useState<PriorityFilter>("ALL");
  const [overlays, setOverlays] = useState<string[]>(["river", "facility", "road"]);
  const [dataLayers, setDataLayers] = useState<MapDataLayers>({});
  const [product, setProduct] = useState<"CURRENT" | "PROJECTED">("CURRENT");
  const [horizon, setHorizon] = useState(1);
  const liveHistoryAt = mode === "operational" ? historyAt : "";

  const [refresh, setRefresh] = useState(0);
  const [playReset, setPlayReset] = useState(0);
  const [forecastOpen, setForecastOpen] = useState(false);
  const replay = useReplay(
    scope,
    replayId,
    mode === "retrospective" && analytical && (!params.has("release") || Boolean(replayId)),
    publicRead,
  );
  const timeline = replay.timeline;
  const index = slotIndex ?? Math.max(0, timeline?.slots.findIndex((item) => item.release_refs.length > 0) ?? 0);
  const trends = usePriorityTrend(publicRead ? undefined : timeline?.run.replay_run_id);
  const replaySlot = timeline?.slots[index];
  const replayRef = replaySlot?.release_refs.find((ref) => ref.product_view === "CURRENT");
  const showRelease =
    mode === "operational" ||
    (!replay.loading && (params.has("release") || replayRef !== undefined) && !replay.error);
  const { view, phase, error } = usePublishedView(
    mode,
    scope,
    mode === "retrospective" ? replayRef?.release_id || pinnedRelease : "",
    mode === "retrospective" ? replayRef?.target_time || slot : liveHistoryAt,
    refresh,
    showRelease && analytical,
    panel === "impact" || panel === "routing" ? 3 : hours,
    mode === "operational" && !liveHistoryAt ? product : "CURRENT",
    Boolean(liveHistoryAt),
    publicRead,
    savedScenarioContext,
  );
  const layer = view?.layer ?? null;
  const replayReference =
    timeline?.slots.flatMap((item) => item.release_refs).find((ref) => ref.product_view === "CURRENT")
      ?.release_id ?? "";
  const base = useBasinBase(
    scope,
    replayReference,
    analytical &&
      !layer &&
      ((mode === "operational" && phase !== "loading") || Boolean(replayReference) ||
        Boolean(replaySlot && rainMode !== "off") || Boolean(selected && !showRelease && !replay.loading)),
    refresh,
    publicRead,
  );
  const live = useLiveWeather(scope, selected, mode === "operational" && analytical, () =>
    setRefresh((value) => value + 1), liveHistoryAt, publicRead,
  );
  const geometry = layer ?? base;
  const version = view?.release.basin_version ?? base?.basin_version;
  const referenceId = layer?.release_id ?? (mode === "retrospective" ? replayReference : "");
  const stale = view?.status === "STALE";
  const residentAssessmentReady = Boolean(layer) && phase === "ready" && !stale;
  const audienceGeometry = useMemo(() => {
    if (!geometry || residentAssessmentReady || !(resident || officer)) return geometry;
    return {
      ...geometry,
      features: geometry.features.map(feature => ({
        ...feature,
        properties: { basin_id: feature.properties.basin_id },
      })),
    };
  }, [geometry, residentAssessmentReady, resident, officer]);
  const basinOptions = useMemo(() =>
    geometry?.features.map(({ properties }) => properties.basin_id) ?? live?.basin_ids ?? [],
  [geometry, live?.basin_ids]);
  const communes = useCommuneGroups(scope, analytical ? version : undefined, referenceId, publicRead);
  const unmapped = useMemo(() => {
    if (!communes.data) return [];
    const linked = new Set(communes.data.rows.flatMap(row => row.basin_ids));
    return basinOptions.filter(id => !linked.has(id));
  }, [basinOptions, communes.data]);
  const communeIds = useMemo(() => {
    if (!communes.data || !communeSelection) return undefined;
    if (communeSelection === "unmapped") return new Set(unmapped);
    const row = communes.data.rows.find(group => group.admin_id === communeSelection);
    return row ? new Set(row.basin_ids) : undefined;
  }, [communeSelection, communes.data, unmapped]);
  const filteredBasinOptions = communeIds ? basinOptions.filter(id => communeIds.has(id)) : basinOptions;
  const basin = basinOptions.includes(selected) || (!geometry && timeline) ? selected : "";
  const basinProperties = geometry?.features.find((feature) => feature.properties.basin_id === basin)?.properties;
  const target = layer && { release_id: layer.release_id, target_time: layer.target_time,
    graph_version: view?.release.graph_version };
  const officerReport = useOfficerRelease(target, officer && panel === "briefing" && !stale && phase === "ready");
  const accessPoints = officerReport.data?.accessibility?.points;
  const accessMap = useMemo(() => {
    if (!accessPoints || !accessGroup || rainMode !== "off") return undefined;
    const [group, profile] = accessGroup.split("/");
    return accessibilityMap(accessPoints, group, profile);
  }, [accessPoints, accessGroup, rainMode]);
  const routePanelOpen = workspace === "map" && panel === "routing";
  const liveImpact = useLiveImpact(scope, mode === "operational" && analytical && !resident && !simulate &&
    !liveHistoryAt && !savedScenarioContext && product === "CURRENT" && !params.get("threshold_demo"),
  live?.assessmentRevision, now);
  const publishedAt = target ? Date.parse(target.target_time) : -Infinity;
  const previewAt = liveImpact ? Date.parse(liveImpact.target_time) : -Infinity;
  const goldMatches = liveImpact && publishedAt === previewAt
    && view?.release.graph_version === liveImpact.graph_version
    && view?.release.assessment_set_ids?.includes(liveImpact.assessment_set_id);
  const preview = liveImpact && (routePanelOpen || workspace === "map" && panel === "impact")
    && !goldMatches && previewAt >= publishedAt
    && liveImpact.basin_version === (view?.release.basin_version ?? base?.basin_version) ? liveImpact : undefined;
  const impactTarget = preview ? {
    release_id: preview.preview_id, target_time: preview.target_time,
    live_scope_id: preview.scope_id, graph_version: preview.graph_version,
  } : target;
  const impactGeometry = useMemo(() => preview && geometry ? {
    ...geometry,
    features: geometry.features.map(feature => {
      const id = feature.properties.basin_id;
      return { ...feature, properties: {
        basin_id: id, ...preview.priorities[id], impact_status: preview.basins[id]?.impact_status,
      }};
    }),
  } : null, [geometry, preview]);
  const routing = useRouting(impactTarget, routePanelOpen && (Boolean(preview) || !stale));
  const candidates = useCandidatePoints(routePanelOpen && !!impactTarget && !routing.loadingPoints &&
    !routing.origins.some((point) => point.from_settlement_catalog));
  const existingCandidates = new Set([...routing.origins, ...routing.destinations].map((p) => p.catalog_id));
  const supplements = candidates.filter((p) => !existingCandidates.has(p.catalog_id));
  const originMarkers = [...routing.origins, ...supplements.filter((p) => p.point_type === "settlement")];
  const destinationMarkers = [...routing.destinations, ...supplements.filter((p) => p.point_type === "facility")];
  const explanation = useExplanation(impactTarget, basin, analytical && workspace === "map"
    && (panel === "impact" || routePanelOpen));
  const [showKg, setShowKg] = useState(true);
  const { map: kgNetwork, setKind: setKgKind } = useImpactMap(impactGeometry ?? geometry, explanation.network);
  const clock = liveHistoryAt || replaySlot?.slot_time || impactTarget?.target_time;
  function openReplay(id: string) {
    selectReplay(id);
    changeRunMode("retrospective");
    setWorkspace(resident ? "resident" : officer ? "map" : "overview");
    setResidentTab("risk");
    select("");
    setFocus({});
    setFilter("ALL");
    setCommuneSelection("");
    setPanel(officer ? "briefing" : "basin");
  }

  function changeMode(next: RunMode) {
    setSimulate(false);
    if (next === mode) return;
    setForecastOpen(false);
    setRainMode(current => current === "forecast" ? "observed" : current);
    setRainStep(0);
    setMapRainSource("rain");
    setCompareSource("");
    changeRunMode(next, mode === "retrospective" && view && !timeline
      ? { release_id: view.release.release_id, target_time: view.layer.target_time } : undefined);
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
  const [basemap, setBasemap] = useState<"dark" | "light" | "satellite">("dark");
  const [terrainPriority, setTerrainPriority] = useState(false);
  const [opacity, setOpacity] = useState(0.65);
  const [wide, setWide] = useState(false);
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [theme, setTheme] = useState(readDashboardTheme);
  const [compactNavigation, setCompactNavigation] = useState(() =>
    window.matchMedia("(max-width: 970px), (max-height: 640px)").matches,
  );
  const [settingsAnchor, setSettingsAnchor] = useState<{ left: number; bottom: number }>();
  const settingsInSidebar = !resident && !officer && !simulate && !compactNavigation;
  useEffect(() => {
    const layout = window.matchMedia("(max-width: 970px), (max-height: 640px)");
    const resize = (event: MediaQueryListEvent) => {
      setSettingsOpen(false);
      setCompactNavigation(event.matches);
    };
    layout.addEventListener("change", resize);
    return () => layout.removeEventListener("change", resize);
  }, []);
  const settingsHost = useRef<HTMLDivElement>(null);
  const settingsTrigger = useRef<HTMLButtonElement>(null);
  function closeSettings() {
    setSettingsOpen(false);
    settingsTrigger.current?.focus();
  }
  useEffect(() => {
    if (!settingsOpen) return;
    function outside(event: PointerEvent) {
      if (!settingsHost.current?.contains(event.target as Node)) setSettingsOpen(false);
    }
    function escape(event: KeyboardEvent) {
      if (event.key === "Escape") {
        setSettingsOpen(false);
        settingsTrigger.current?.focus();
      }
    }
    document.addEventListener("pointerdown", outside);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("pointerdown", outside);
      document.removeEventListener("keydown", escape);
    };
  }, [settingsOpen]);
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
  const weatherScreen = resident ? workspace === "resident" && residentTab === "weather" : screen === "weather";
  const nav = [
    ["overview", "Tổng quan", "Tổng quan", LayoutDashboard],
    ["basin", "Bản đồ", "Bản đồ và lưu vực", MapIcon],
    ["weather", "Thời tiết", "Thời tiết địa phương", CloudRain],
    ["impact", "Tác động", "Phơi nhiễm và KG", Network],
    ["routing", "Định tuyến", "So sánh tuyến", Route],
    ["events", "Sự kiện", "Sự kiện lịch sử", CalendarClock],
    ["dataops", "DataOps", "DataOps", Database],
    ["sonla", "Sơn La", "Thông tin Sơn La", Layers],
    ["methods", "Phương pháp", "Phương pháp tính", BookOpen],
  ] as const;
  function navigate(key: (typeof nav)[number][0]) {
    if (key === "weather") { showWeather(); return; }
    setWorkspace(key === "events" || key === "overview" || key === "sonla" || key === "methods" || key === "dataops" ? key : "map");
    setPanel(key === "routing" || key === "impact" ? key : "basin");
    fullScreen(false);
    if (key !== "basin" && key !== "overview") setForecastOpen(false);
    if (key === "overview") {
      setFilter("ALL");
      setFocus({});
    }
  }
  function chooseAudience(next: typeof audience) {
    closeSettings();
    if (next !== "resident" && !access.roles.includes(next)) {
      if (access.login_available && !access.authenticated) window.location.assign("/api/v1/auth/login?workspace=" + next);
      else setAccessToast({ message: deniedMessage });
      return;
    }
    setAccessToast(null);
    setSimulate(false);
    setAudience(next);
    setWorkspace(next === "resident" ? "resident" : next === "officer" ? "map" : "overview");
    setPanel(next === "officer" ? "briefing" : "basin");
    setResidentTab("risk");
    setRainMode("off");
    setFilter("ALL");
    setForecastOpen(false);
    setCommuneSelection("");
    fullScreen(false);
  }
  function showOfficer(next: "briefing" | "impact" | "routing") {
    setWorkspace("map");
    setPanel(next);
    setRainMode("off");
    setFilter("ALL");
    setForecastOpen(false);
  }
  function choose(id: string, area?: string) {
    select(id);
    if (id && communeIds && !communeIds.has(id)) setCommuneSelection("");
    if (resident) setSelectedArea(id && area ? { basin: id, name: area } : undefined);
    if (
      !resident && filter !== "ALL" &&
      id &&
      !displayGeometry?.features.some((f) => f.properties.basin_id === id && mapPriority(f.properties) === filter)
    )
      setFilter("ALL");
    if (id && screen === "overview" && !full) navigate("basin");
  }
  function chooseCommune(id: string) {
    setCommuneSelection(id);
    const ids = id === "unmapped" ? unmapped : communes.data?.rows.find(row => row.admin_id === id)?.basin_ids;
    if (ids && basin && !ids.includes(basin)) select("");
    setFocus(ids ? { basinGroup: ids } : {});
    setFilter("ALL");
  }
  function locateResident() {
    if (!navigator.geolocation || !geometry) {
      setLocationNotice("Chọn địa danh trên bản đồ để xem khu vực của bạn.");
      return;
    }
    navigator.geolocation.getCurrentPosition(({ coords }) => {
      const point = [coords.longitude, coords.latitude];
      const feature = geometry.features.find(feature => within(point, feature));
      if (feature) {
        choose(feature.properties.basin_id, "Vị trí của bạn");
        setFocus({ point });
        setLocationNotice("");
      } else setLocationNotice("Vị trí hiện tại nằm ngoài vùng lưu vực nghiên cứu.");
    }, () => setLocationNotice("Chưa lấy được vị trí. Bạn vẫn có thể tìm theo tên địa danh."), { timeout: 10000 });
  }
  const sourceTime = live?.sources
    .flatMap((source) =>
      source.model_run_time ? [source.model_run_time] : source.windows.map((w) => w.window_end),
    )
    .sort((a, b) => Date.parse(b) - Date.parse(a))[0];
  const rainActive = analytical && rainMode !== "off" && !impactScreen && !routePanelOpen;
  const shownMetric = rainActive ? "rainfall_mm" : (metric === "elevation" && !impactScreen && !routePanelOpen)
    || (!resident && !officer && !impactScreen && !routePanelOpen
      && (layer || themes.some(([key]) => key === metric))) ? metric : "priority";
  const demoTarget = isLive && params.get("threshold_demo") === "2025-07"
    ? new Date(Date.UTC(2025, 6, 25, 17 + trialHour)).toISOString() : "";
  const showTrial = analytical && !resident && !officer && isLive && !liveHistoryAt
    && panel === "basin" && trialOn && shownMetric === "priority";
  const canOverlayData = analytical && !resident && !impactScreen && !routePanelOpen && !weatherScreen;
  const activeDataLayers = canOverlayData && shownMetric === "priority" && !showTrial && Object.keys(dataLayers).length
    ? dataLayers : undefined;
  const overlaySurfaces = useOverlaySurfaces(activeDataLayers, officer ? audienceGeometry : geometry,
    stale ? null : layer, scope, version, clock, rainHours, isLive, Boolean(!isLive || liveHistoryAt));
  const basinDetail = useBasinDetail(target, basin, analytical && ((screen === "basin" && !showTrial) || screen === "briefing" && !stale));
  const weatherLocation = useMemo(() => {
    if (!weatherScreen) return undefined;
    const selectedFeature = geometry?.features.find(feature => feature.properties.basin_id === basin);
    if (!selectedFeature) return undefined;
    if (focus?.point && within(focus.point, selectedFeature)) return {
      point: focus.point, name: focus.facilityName ?? focus.placeName ?? `Điểm đã chọn · Lưu vực ${basin}`,
    };
    const landmark = places.find(place => within(place.geometry.coordinates, selectedFeature));
    if (landmark) return { point: landmark.geometry.coordinates, name: landmark.properties.name };
    const shape = selectedFeature.geometry;
    const ring = shape.type === "Polygon" ? shape.coordinates[0] : shape.coordinates[0]?.[0];
    return { point: ring?.[0], name: `Điểm tham chiếu lưu vực ${basin}` };
  }, [weatherScreen, geometry, basin, focus, places]);
  const [assets, toggleAssets] = useState(false);
  const [facilitySearch, requestFacilitySearch] = useState(false);
  const [hidden, hide] = useState<string[]>([]);
  const [exactForecast, setExact] = useState(false);
  const trialMap = useTrialMap(geometry, version, scope, showTrial && analytical,
                              live?.assessmentRevision ?? "", demoTarget);
  const displayGeometry = showTrial ? trialMap.mapped : geometry;
  const trialSignals = trialMap.result?.signals?.[basin];
  const inventory = useFacilities(
    scope,
    referenceId,
    (assets || facilitySearch) && analytical,
    publicRead,
  );
  const assetData = inventory?.data && (!version || inventory.data.basin_version === version) ? inventory.data : undefined;
  const visibleAssets = useMemo(
    () => assets ? assetData?.features.filter((item) => !hidden.includes(item.properties.category)) : undefined,
    [assets, assetData, hidden],
  );
  const forecastTime = exactForecast
    ? new Date(forecastEnd(now, horizon)).toISOString()
    : "";
  const forecastSource = shownMetric === "runoff_mm" ? "gfs_surface" : "ifs_precip";
  const availableForecastHours = live && !live.loading && !live.unavailable
    ? new Set(forecastHours.filter((lead) => hasForecastHour(live, forecastEnd(now, lead), forecastSource, false)))
    : undefined;
  const thematic = useThematicMap(
    geometry,
    version,
    scope,
    shownMetric,
    isLive,
    isLive && !liveHistoryAt ? undefined : clock,
    "rain",
    forecastTime,
    live?.sources
      .filter((s) => s.status === "PROVISIONAL")
      .map((s) => s.event_id)
      .join(",") ?? "",
    analytical && !rainActive,
    liveHistoryAt,
  );
  const forecastRain = rainMode === "forecast" && isLive && !liveHistoryAt;
  const rainTarget = !isLive ? clock : liveHistoryAt || (rainStep ? new Date(
    forecastEnd(now, forecastRain ? rainStep : -rainStep)).toISOString() : undefined);
  const canReadNative = !officer && !resident && (access.local_preview || access.permissions.includes("analysis.read"));
  const forecastEntry = !isLive && !resident &&
    (access.permissions.includes("analysis.read") || access.local_preview && !officer) &&
    (screen === "overview" || screen === "basin" || screen === "briefing");
  const forecastShown = forecastEntry && forecastOpen;
  const nativeActive = rainActive && canReadNative && Boolean(nativeSource) && Boolean(isLive || rainTarget);
  const nativeRain = useNativeRain(nativeActive, scope, nativeSource, rainTarget);
  const rain = useRainMap(geometry, version, scope, {
    active: rainActive && Boolean(isLive || rainTarget), publicRead, forecast: forecastRain,
    hours: rainHours, target: rainTarget, release: !isLive ? replayRef?.release_id ?? target?.release_id : undefined,
    historical: !isLive || Boolean(liveHistoryAt), source: mapRainSource,
  });
  const forecastOutlook = forecastRain ? rain.surface?.outlook : undefined;
  const forecastSignals = Object.values(forecastOutlook?.basins ?? {});
  const forecastCompared = forecastSignals.filter(signal => signal.exceeds !== null).length;
  const forecastExceeds = forecastSignals.filter(signal => signal.exceeds === true).length;
  const selectedOutlook = forecastOutlook?.basins[basin];
  const compareActive = rainActive && isLive && !forecastRain && !resident && !officer && Boolean(compareSource);
  const compareRain = useRainMap(geometry, version, scope, {
    active: compareActive && Boolean(rain.surface?.window_end), publicRead, forecast: false,
    hours: rainHours, target: rain.surface?.window_end, historical: Boolean(liveHistoryAt), source: compareSource,
  });
  const comparable = compareRain.surface && rain.surface && compareRain.surface.window_start === rain.surface.window_start
    && compareRain.surface.window_end === rain.surface.window_end;
  const comparisonValue = comparable ? compareRain.surface?.values[basin] : undefined;
  const mapState = rainActive ? rain : thematic;
  const mapFilter = !rainActive && !resident && !impactScreen && (showTrial || layer && (!officer || residentAssessmentReady))
    ? filter : "ALL";
  const activeFilter = officer ? priorities.find((level) => level === mapFilter) : undefined;
  const mapGeometry = useMemo(() => filterBasinGeometry<BasinGeometry>(
    impactGeometry ?? (activeDataLayers ? overlaySurfaces.mapGeometry : rainActive ? rain.mapped : resident || officer ? audienceGeometry
      : showTrial ? trialMap.mapped : thematic.mapped), communeIds,
  ), [impactGeometry, activeDataLayers, overlaySurfaces.mapGeometry, rainActive, rain.mapped,
    resident, officer, audienceGeometry, showTrial, trialMap.mapped, thematic.mapped, communeIds]);
  const counts = useMemo(() => {
    const totals = { PRIORITY_REVIEW: 0, MONITOR: 0, NOT_FLAGGED: 0, UNKNOWN: 0 };
    for (const feature of mapGeometry?.features ?? []) totals[basinPriority(feature.properties)]++;
    return totals;
  }, [mapGeometry]);
  const mapTotal = mapGeometry?.features.length ?? 0;
  function chooseHorizon(n: number) {
    setExact(n !== 0);
    if (n) setHorizon(n);
  }
  function chooseMetric(key: Metric) {
    setMetric(key);
    if (key !== "priority") setDataLayers({});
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
            ? liveHistoryAt
              ? "Giờ này chưa có tác động được công bố."
              : product === "PROJECTED"
              ? "Chưa có release Gold dự phóng."
              : "Chưa có release Live cho Sơn La."
            : "Chưa có release hồi cứu cho phạm vi này."
          : phase === "error"
            ? "Chưa tải được bản đồ."
            : "Đang đọc ranh giới và đánh giá…";
  const accountSettings = (
    <div className={"account-settings" + (settingsInSidebar ? " account-settings-sidebar" : "")} ref={settingsHost}>
      <button className="account-settings-trigger square" type="button" aria-label="Cài đặt tài khoản"
        title="Cài đặt tài khoản" ref={settingsTrigger} aria-expanded={settingsOpen}
        aria-controls="account-settings-panel" onClick={(event) => {
          if (!settingsOpen && settingsInSidebar) {
            const bounds = event.currentTarget.getBoundingClientRect();
            setSettingsAnchor({ left: bounds.right + 12, bottom: window.innerHeight - bounds.bottom });
          }
          setSettingsOpen(!settingsOpen);
        }}>
        <Settings />{settingsInSidebar && <span>Cài đặt</span>}
      </button>
      {settingsOpen && <section className="account-settings-panel" id="account-settings-panel" aria-label="Cài đặt tài khoản"
        style={settingsInSidebar ? settingsAnchor : undefined}>
        <div className="account-views" role="group" aria-label="Góc nhìn nghiệp vụ">
          {audiences.map(([id, name, Icon]) => <button key={id} type="button" aria-pressed={audience === id}
            onClick={() => chooseAudience(id)}><Icon /><span>{name}</span></button>)}
        </div>
        <label className="account-theme">
          Giao diện
          <select value={theme} onChange={(event) => {
            const next = event.currentTarget.value as DashboardTheme;
            setTheme(next);
            saveDashboardTheme(next);
          }}>
            <option value="dark">Tối</option>
            <option value="light">Sáng</option>
            <option value="system">Theo thiết bị</option>
          </select>
        </label>
        {(access.login_available || access.authenticated) && <div className="account-actions">
          {access.login_available && <button type="button" onClick={() => {
            const workspace = audience === "officer" ? "officer" : "analyst";
            window.location.assign("/api/v1/auth/login?" + new URLSearchParams({
              workspace, ...(access.authenticated ? { reauthenticate: "true" } : {}),
            }));
          }}>
            {access.authenticated ? <Users /> : <LogIn />}
            {access.authenticated ? "Đổi tài khoản" : "Đăng nhập"}
          </button>}
          {access.authenticated && <button type="button" onClick={async () => {
            const result = await fetch("/api/v1/auth/logout", { method: "POST" }).catch(() => undefined);
            if (result?.ok) window.location.assign("/tra-cuu");
            else {
              closeSettings();
              setAccessToast({ message: "Chưa đăng xuất được. Vui lòng thử lại." });
            }
          }}><LogOut />Đăng xuất</button>}
        </div>}
      </section>}
    </div>
  );
  function showWeather() {
    if (resident) {
      setWorkspace("resident");
      setResidentTab("weather");
    } else {
      changeMode("operational");
      setHistoryAt("");
      setWorkspace("map");
      setPanel("weather");
      setFilter("ALL");
      fullScreen(false);
    }
    setRainMode("observed");
  }
  const publicLayer = residentAssessmentReady && layer ? layer : undefined;
  const mainRef = useRef<HTMLElement>(null);
  useEffect(() => {
    if (resident) mainRef.current?.scrollTo(0, 0);
  }, [resident, workspace, residentTab]);

  return (
    <div className={"app" + (resident ? " resident-view" : officer ? " officer-view" : "") + (capabilities?.enabled && !resident && !officer ? " with-simulation" : "") + (simulate ? " simulation-view" : wide && !resident && !officer ? " wide-nav" : "") + (full ? " full-map" : "")}>
      <header className="topbar">
        {!settingsInSidebar && accountSettings}
        <div className="brand">
          <span className="brand-mark">
            <Waves />
          </span>
          <strong>
            FloodLake<span>KG</span>
            {resident && <small>Hệ thống giám sát lũ quét</small>}
          </strong>
        </div>
        <div className="project">
          {resident ? <MapIcon size={18} /> : <h1>Nguy cơ lũ quét</h1>}
          <span>Sơn La</span>
        </div>
        <nav className="modes" aria-label="Chế độ xem">
          <button
            aria-pressed={!simulate && isLive}
            onClick={() => {
              changeMode("operational");
              if (workspace === "events") setWorkspace(resident ? "resident" : "overview");
              setFilter("ALL");
            }}
          >
            <Radio />
            Trực tiếp
          </button>
          <button
            aria-pressed={!simulate && !isLive}
            onClick={() => {
              changeMode("retrospective");
              if (workspace === "events") setWorkspace(resident ? "resident" : "overview");
              setFilter("ALL");
            }}
          >
            <History />
            Phát lại lịch sử
          </button>
          {capabilities?.enabled && !resident && !officer && (
            <button aria-pressed={simulation} onClick={() => {
              setSimulate(true);
              fullScreen(false);
            }}>
              <FlaskConical />
              Mô phỏng
            </button>
          )}
        </nav>
        <div className="release-info">
          <div className="release-time current-clock">
            <span>Hiện tại · UTC+7</span>
            <strong data-testid="current-time">{localTime(new Date(now).toISOString())}</strong>
          </div>
          {analytical && (
            <>
              <div className="release-time">
                <span>{resident ? !clock && sourceTime ? "Mốc dữ liệu" : "Đánh giá lúc"
                  : (!clock && sourceTime ? "Mốc nguồn" : "Giờ hiệu lực") + " · UTC+7"}</span>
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
      {simulate ? (
        <Suspense fallback={<main>Đang tải mô phỏng…</main>}>
          {simulation ? <SimulationPanel scope={defaultScope} places={places}
            gold={capabilities.gold_enabled === true} localTime={localTime} /> :
            <main className="notice" role="status">{capabilities
              ? "Mô phỏng đang tắt hoặc dịch vụ chưa sẵn sàng. Trang sẽ tự kiểm tra lại."
              : "Đang kiểm tra dịch vụ mô phỏng…"}</main>}
        </Suspense>
      ) : <>
        {!resident && !officer && <nav className="workspace-nav" aria-label="Màn hình dashboard" onScroll={() => {
          if (settingsOpen && settingsInSidebar && settingsTrigger.current) {
            const bounds = settingsTrigger.current.getBoundingClientRect();
            setSettingsAnchor({ left: bounds.right + 12, bottom: window.innerHeight - bounds.bottom });
          }
        }}>
          <button className="collapse" aria-label={wide ? "Thu gọn menu" : "Mở rộng menu"}
            onClick={() => setWide(!wide)}><PanelLeft /></button>
          {nav.filter(([id]) => id !== "dataops" || canReadDataOps).map(([id, short, name, Icon]) => (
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
          {settingsInSidebar && accountSettings}
        </nav>}
      <main ref={mainRef}>
        {officer && <div className="role-nav" role="group" aria-label="Chức năng cán bộ">
          <button type="button" aria-pressed={workspace === "map" && panel === "briefing"} onClick={() => showOfficer("briefing")}>Tổng hợp nguy cơ</button>
          <button type="button" aria-pressed={workspace === "map" && panel === "impact"} onClick={() => showOfficer("impact")}>Tác động theo lưu vực</button>
          <button type="button" aria-pressed={workspace === "map" && panel === "routing"} onClick={() => showOfficer("routing")}>Điều phối di chuyển</button>
          <button type="button" aria-pressed={weatherScreen} onClick={showWeather}>Thời tiết</button>
          <button type="button" aria-pressed={workspace === "events"} onClick={() => setWorkspace("events")}>Sự kiện lũ</button>
          <button type="button" aria-pressed={workspace === "sonla"} onClick={() => setWorkspace("sonla")}>Sơn La</button>
          {isLive && !liveHistoryAt && <label>Mốc đánh giá
            <select value={product} onChange={event => setProduct(event.target.value === "PROJECTED" ? "PROJECTED" : "CURRENT")}>
              <option value="CURRENT">Hiện tại</option><option value="PROJECTED">Dự phóng</option>
            </select>
          </label>}
        </div>}
        {resident && <div className="role-nav" role="group" aria-label="Chức năng người dân">
          <button type="button" aria-pressed={workspace === "resident" && residentTab === "risk"}
            onClick={() => { setWorkspace("resident"); setResidentTab("risk"); setRainMode("off"); chooseMetric("priority"); }}><CircleAlert />Nguy cơ lũ</button>
          <button type="button" aria-pressed={workspace === "resident" && residentTab === "weather"}
            onClick={showWeather}><CloudRain />Thời tiết</button>
          <button type="button" aria-pressed={workspace === "events"} onClick={() => { setWorkspace("events"); }}><History />Sự kiện lũ</button>
          <button type="button" aria-pressed={workspace === "sonla"} onClick={() => { setWorkspace("sonla"); }}><MapIcon />Sơn La</button>
          {workspace === "resident" && residentTab === "risk" && isLive && !liveHistoryAt && <label>Xem nguy cơ
            <select value={product} onChange={event => setProduct(event.target.value === "PROJECTED" ? "PROJECTED" : "CURRENT")}>
              <option value="CURRENT">Hiện tại</option><option value="PROJECTED">Dự báo lũ đã công bố</option>
            </select>
          </label>}
        </div>}
        {resident && !full && workspace !== "sonla" && <div className="public-heading">
          {workspace === "events" ? <>
            <small>Kho dữ liệu lịch sử</small><h2>Sự kiện lũ</h2>
            <p>Tra cứu hồ sơ, xem bằng chứng và phát lại diễn biến trên bản đồ.</p>
          </> : residentRisk ? <>
            <small>Trung tâm giám sát</small><h2>Giám sát nguy cơ lũ quét</h2>
            <p>Theo dõi lượng mưa và nguy cơ lũ quét theo lưu vực tại Sơn La.</p>
          </> : <>
            <small>Khí tượng thủy văn</small><h2>Thời tiết tại Sơn La</h2>
            <p>Chọn địa danh hoặc lưu vực trên bản đồ để xem thời tiết và dự báo theo giờ.</p>
          </>}
        </div>}
        {workspace === "dataops" && canReadDataOps && !resident && !officer ? (
          <DataOps scope={scope} />
        ) : workspace === "events" ? (
          <Events
            scope={scope}
            initial={eventId}
            localTime={localTime}
            onReplay={openReplay}
            onBasin={id => {
              if (resident) { setWorkspace("resident"); setResidentTab("risk"); }
              else if (officer) showOfficer("briefing");
              else navigate("basin");
              setCommuneSelection("");
              setRainMode("off");
              chooseMetric("priority");
              choose(id);
              setFocus({ basin: id });
            }}
            onChoose={setEventId}
            publicView={resident}
            publicRead={publicRead}
            canReview={!resident && (access.local_preview || access.permissions.includes("event.review"))}
            internalSession={access.authenticated}
            canPublish={access.local_preview || access.permissions.includes("event.publish")}
          />
        ) : workspace === "methods" ? <Methods /> : workspace === "sonla" ? (
          <SonLa scope={scope} publicRead={publicRead} onMap={(section) => {
            if (resident) { setWorkspace("resident"); setResidentTab("risk"); }
            else if (officer) showOfficer("briefing");
            else navigate("basin");
            setRainMode("off");
            chooseMetric(section === "elevation" ? "elevation" : "priority");
            if (section === "elevation") setReference(previous => previous.includes("relief") ? previous : [...previous, "relief"]);
            if (section === "facilities") toggleAssets(true);
            if (section === "rivers" || section === "roads")
              setReference((previous) => previous.includes(section) ? previous : [...previous, section]);
          }} />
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
            {!resident && <Summary
              geometry={officer ? audienceGeometry : displayGeometry}
              trial={showTrial}
              filter={filter}
              onFilter={(value) => {
                if (!officer) navigate("overview");
                else { setPanel("briefing"); setFocus({}); }
                setRainMode("off");
                setMetric("priority");
                setFilter(value);
              }}
              published={showTrial ? Boolean(displayGeometry) : !!layer && (!officer || !stale)}
            />}
            {residentRisk && !full && <ResidentSummary count={basinOptions.length} layer={publicLayer} />}
            <div className={"workspace" + (residentRisk ? " resident-lookup" : "")}>
              <section className="map-panel" aria-label="Bản đồ lưu vực">
                <div className="map-modes">
                  {resident && <button type="button" aria-pressed={shownMetric === "elevation"} onClick={() => {
                    setRainMode("off"); setResidentTab("risk");
                    chooseMetric(shownMetric === "elevation" ? "priority" : "elevation");
                  }}>Độ cao địa hình</button>}
                  {routePanelOpen && <label className="impact-map-control">
                    <input type="checkbox" disabled={!impactTarget || (!preview && stale)} checked={overlays.includes("road")}
                      onChange={event => setOverlays(current => event.target.checked
                        ? [...current, "road"] : current.filter(kind => kind !== "road"))} />
                    Đường có thể chịu tác động
                  </label>}
                  {!impactScreen && !routePanelOpen && <RainControls mode={rainMode} setMode={(next) => {
                    setRainMode(next); setRainStep(0); setFilter("ALL");
                    if (next !== "off") setDataLayers({});
                    if (next === "off") { chooseMetric("priority"); setTrialOn(false); }
                  }} showRisk={shownMetric === "priority"} live={isLive} history={!!liveHistoryAt} hours={rainHours} setHours={setRainHours}
                    step={rainStep} setStep={setRainStep} source={mapRainSource} setSource={setMapRainSource}
                    specialist={!officer && !resident} compare={compareSource} setCompare={setCompareSource} />}
                  {screen === "basin" && shownMetric === "priority" && layer && !showTrial && <button type="button" className="impact-map-entry"
                    onClick={() => { setShowKg(true); navigate("impact"); }}>
                    <Network size={14} /> Xem tác động và KG
                  </button>}
                  {isLive && (resident || !demoTarget) && <details className="map-history-picker">
                    <summary><History size={16} />{liveHistoryAt ? "Đang xem giờ cũ" : "Xem lại"}</summary>
                    <LiveHistory target={liveHistoryAt} now={now} setTarget={(value) => {
                      setHistoryAt(value); setMapRainSource("rain"); setCompareSource("");
                      if (value && rainMode === "forecast") setRainMode("observed");
                    }} releaseMode={view?.release.run_mode} />
                  </details>}
                  {!resident && <details className="map-appearance">
                    <summary aria-label="Hiển thị bản đồ"><SlidersHorizontal size={15} /><span>Hiển thị</span></summary>
                    <div className="basemap-controls">
                      <label>Nền bản đồ
                        <select aria-label="Nền bản đồ" value={basemap}
                                onChange={(event) => setBasemap(event.target.value as typeof basemap)}>
                          <option value="dark">Địa hình tối</option><option value="light">Địa hình sáng</option>
                          <option value="satellite">Vệ tinh Sentinel‑2</option>
                        </select>
                      </label>
                      {shownMetric === "elevation" && layer && <label>
                        <input type="checkbox" checked={terrainPriority} onChange={e => setTerrainPriority(e.target.checked)} />
                        Địa hình + nguy cơ
                      </label>}
                      <label>Độ đậm lớp dữ liệu
                        <input aria-label="Độ đậm lớp dữ liệu" type="range" min="0.05" max="0.95" step="0.05"
                               value={opacity} onChange={(event) => setOpacity(Number(event.target.value))} />
                      </label>
                    </div>
                  </details>}
                  {canOverlayData && <MapDataOverlays settings={dataLayers} state={overlaySurfaces}
                    clock={clock} basin={basin} hours={hours} rainHours={rainHours} setRainHours={setRainHours} localTime={localTime}
                    update={(key, strength) => {
                      setRainMode("off"); setMetric("priority"); setTrialOn(false);
                      setDataLayers(current => {
                        const next = { ...current };
                        if (strength !== undefined) next[key] = strength;
                        else delete next[key];
                        return next;
                      });
                    }} />}
                </div>
                {rainActive && canReadNative &&
                  <div className="basemap-controls native-rain-controls">
                    <label>Độ phân giải mưa <select value={nativeSource} onChange={event => setNativeSource(event.target.value)}>
                      <option value="">Trung bình theo lưu vực</option>
                      <optgroup label="Ô lưới Bronze">
                        {nativeRainSources.map(([id, label]) => <option key={id} value={id}>{label}</option>)}
                      </optgroup>
                    </select></label>
                    {nativeActive && <span role="status">{nativeRain?.error || (nativeRain?.data
                      ? "Ô lưới của một cửa sổ nguồn"
                      : "Đang tải bản đồ ô nguồn…")}</span>}
                  </div>}
                {rainActive && forecastRain && <section className="map-role-actions forecast-screening"
                  aria-label="Sàng lọc mưa dự phóng IFS">
                  <strong>Sàng lọc dự phóng IFS · Thử nghiệm</strong>
                  <p>{forecastCompared > 0 ? `${forecastExceeds}/${forecastCompared} lưu vực được so sánh chạm hoặc vượt ngưỡng PDIR tham chiếu.`
                    : forecastOutlook?.status === "EXPERIMENTAL" ? "Chưa đủ độ phủ hoặc ngưỡng tham chiếu theo lưu vực."
                    : outlookStatus[forecastOutlook?.status ?? ""] ?? (rain.message || "Đang đọc kết quả so ngưỡng.")}</p>
                  {forecastExceeds > 0 && <span>Viền vàng nét đứt đánh dấu các lưu vực chạm hoặc vượt ngưỡng.</span>}
                  {selectedOutlook && <p>Lưu vực {basin} · {selectedOutlook.threshold_mm != null
                    ? `Ngưỡng ${valueLabel(selectedOutlook.threshold_mm)} mm · ${selectedOutlook.exceeds ? "Chạm hoặc vượt ngưỡng" : "Dưới ngưỡng"}`
                    : outlookStatus[selectedOutlook.status]}</p>}
                </section>}
                {screen === "impact" && <ImpactMapControl visible={showKg} toggle={setShowKg} map={kgNetwork} setKind={setKgKind} />}
                {!resident && !officer && screen !== "impact" && <MapThemes
                  metric={shownMetric}
                  setMetric={(key) => { setRainMode("off"); setTrialOn(false); chooseMetric(key); }}
                  assets={assets}
                  toggle={() => toggleAssets(!assets)}
                  trial={showTrial}
                  toggleTrial={isLive && !liveHistoryAt && panel === "basin"
                    ? () => { setTrialOn(!showTrial); chooseMetric("priority"); } : undefined}
                />}
                {showTrial && demoTarget && (
                  <label className="map-tools">
                    Mốc mô phỏng PDIR 26–28/07/2025
                    <select aria-label="Mốc mô phỏng ngưỡng Live" value={trialHour}
                            onChange={(event) => setTrialHour(Number(event.target.value))}>
                      {Array.from({ length: 72 }, (_, index) => (
                        <option key={index} value={index}>{localTime(new Date(Date.UTC(2025, 6, 25, 17 + index)).toISOString())}</option>
                      ))}
                    </select>
                  </label>
                )}
                {resident && <div className="resident-map-layers" role="group" aria-label="Lớp bản đồ người dân">
                  {residentLayers.map(([key, name]) => <button
                    type="button"
                    key={key}
                    aria-pressed={reference.includes(key)}
                    onClick={() => setReference(current => current.includes(key)
                      ? current.filter(layer => layer !== key) : [...current, key])}
                  ><i aria-hidden="true" className={"key-" + key} />{name}</button>)}
                </div>}
                <MapTools
                  simple={resident || officer || impactScreen}
                  showReference={resident || routePanelOpen}
                  facilities={assetData?.features}
                  onFacilitySearch={() => requestFacilitySearch(true)}
                  routingPoints={routePanelOpen ? routing.pickSide === "origin" ? originMarkers
                    : routing.pickSide === "destination" ? destinationMarkers : [...originMarkers, ...destinationMarkers]
                    : undefined}
                  live={isLive}
                  historical={Boolean(liveHistoryAt)}
                  rainActive={rainActive}
                  onLocate={resident ? locateResident : undefined}
                  horizon={exactForecast ? horizon : 0}
                  setHorizon={chooseHorizon}
                  availableForecastHours={availableForecastHours}
                  places={places}
                  geometry={geometry}
                  focus={setFocus}
                  options={filteredBasinOptions}
                  searchOptions={basinOptions}
                  communes={version && !routePanelOpen && !impactScreen ? {
                    groups: communes.data?.rows, value: communeIds ? communeSelection : "",
                    select: chooseCommune, loading: communes.loading, snapshot: communes.data?.admin_snapshot_id,
                    pinned: communes.data?.admin_is_release_pinned, unmapped: unmapped.length > 0,
                  } : undefined}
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
                {resident && locationNotice && <p className="map-role-actions" role="status">{locationNotice}</p>}
                {residentRisk && basin && <ResidentPanel onWeather={showWeather}
                  basin={basin}
                  area={selectedArea?.basin === basin ? selectedArea.name : undefined}
                  assessment={residentAssessmentReady ? basinProperties : undefined}
                  loading={replay.loading || phase === "loading"}
                  stale={stale}
                  live={isLive && !liveHistoryAt ? live : null}
                  projected={isLive && !liveHistoryAt && product === "PROJECTED"}
                  effectiveTime={clock}
                  now={now}
                  localTime={localTime}
                />}
                {!resident && assets && (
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
                      layer={mapGeometry}
                      facilities={visibleAssets}
                      nativeRain={nativeRain?.data}
                      rainHours={rainHours}
                      dataLayers={activeDataLayers}
                      version={version}
                      selected={basin}
                      onSelect={choose}
                      origin={routing.origin}
                      destination={routing.destination}
                      route={showTrial ? undefined : routing.mapResult}
                      places={places}
                      focus={focus}
                      reference={reference}
                      basemap={resident ? "dark" : basemap}
                      opacity={resident ? 0.65 : opacity}
                      terrainPriority={terrainPriority}
                      published={Boolean(impactGeometry) || (resident || officer ? residentAssessmentReady : showTrial ? Boolean(trialMap.result) : !!layer)}
                      pickPoints={
                        !routePanelOpen ? undefined : routing.pickSide === "origin"
                          ? originMarkers
                          : routing.pickSide === "destination"
                            ? destinationMarkers
                            : undefined
                      }
                      onPick={(id) => {
                        if (!routing.pickSide) return;
                        const point = typeof id === "string" ? supplements.find((p) => p.access_point_id === id) : null;
                        if (point?.coordinates) routing.changePoint(routing.pickSide,
                          { longitude: point.coordinates[0], latitude: point.coordinates[1] }, point.name);
                        else routing.changePoint(routing.pickSide, id);
                      }}
                      metric={shownMetric}
                      filter={mapFilter}
                      emphasizeContext={(impactScreen && Boolean(basin)) || (routePanelOpen && Boolean(routing.pickSide || routing.result))}
                      publicLabels={resident}
                      overlays={overlays}
                      overlay={showTrial ? undefined : explanation.data?.overlay}
                      kgNetwork={screen === "impact" && showKg ? kgNetwork?.data : undefined}
                      accessibility={accessMap}
                      selectGraphNode={screen === "impact" && showKg ? explanation.selectMapNode : undefined}
                      highlighted={showTrial ? undefined : explanation.focusedFeature}
                      followHighlight={!impactScreen}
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
                    {nativeRain?.data ? <>
                      <strong className="rain-caption-title">Mưa theo ô nguồn · {nativeRainSources.find(([id]) => id === nativeSource)?.[1]}</strong>
                      <small>{localTime(nativeRain.data.window_start)} – {localTime(nativeRain.data.window_end)}
                        {" · "}{nativeRain.data.cells_valid}/{nativeRain.data.cells_total} ô có dữ liệu
                        {" · "}{nativeValueKinds[nativeRain.data.value_kind] ?? nativeRain.data.value_kind} ({nativeRain.data.unit})</small>
                      <RainScale stops={nativeRain.data.thresholds} unit={nativeRain.data.unit} missingColor={null} />
                      <small>Snapshot Bronze {nativeRain.data.bronze_snapshot_id} · DQ {nativeRain.data.quality_status}</small>
                    </> : rainActive ? <><strong className="rain-caption-title">Mưa trung bình theo lưu vực</strong>{!isLive && !rainTarget
                      ? <small>Chọn một mốc phát lại để xem mưa lịch sử</small>
                      : <ThemeCaption metric="rainfall_mm" state={rain} live={isLive && !liveHistoryAt} hours={rainHours}
                        clock={clock} localTime={localTime} now={now} />}</> : preview ? (
                      <>Nguy cơ Live thử nghiệm · {localTime(preview.target_time)} UTC+7
                        {showKg && kgNetwork && <ImpactMapSummary map={kgNetwork} />}</>
                    ) : screen === "impact" ? (
                      <>Nguy cơ lũ quét · 3 giờ
                        {showKg && kgNetwork && <ImpactMapSummary map={kgNetwork} />}</>
                    ) : resident && shownMetric === "elevation" ? (
                      <>Độ cao địa hình · Mét trên mực nước biển</>
                    ) : resident ? (
                      residentAssessmentReady ? "Nguy cơ lũ quét · 3 giờ" : "Bản đồ địa danh và ranh lưu vực"
                    ) : showTrial ? (
                      <>PDIR‑Now · {demoTarget ? "Mô phỏng lịch sử" : "Đánh giá Live thử nghiệm"}
                        {trialMap.result?.target_time && " · " + localTime(trialMap.result.target_time)}</>
                    ) : shownMetric !== "priority" ? (
                      <ThemeCaption
                        metric={shownMetric}
                        state={thematic}
                        live={isLive && !liveHistoryAt}
                        hours={hours}
                        clock={clock}
                        localTime={localTime}
                        now={now}
                      />
                    ) : layer?.assessment_window_status === "MISSING" ? (
                      <>Chưa có đánh giá {hours} giờ trong bản công bố này</>
                    ) : layer ? (
                      mapTotal +
                      " lưu vực · " +
                      (view?.release.product_view === "PROJECTED" ? "Dự báo" : "Đánh giá") +
                      " " + hours + " giờ"
                    ) : base ? (
                      base.features.length + " lưu vực · Ranh giới tham khảo"
                    ) : (
                      "Phạm vi Sơn La"
                    )}
                    {officer && layer && <small>
                      Đang hiển thị {activeFilter ? counts[activeFilter] : mapTotal}/{mapTotal} lưu vực
                      {activeFilter && " · " + levels[activeFilter].label}
                    </small>}
                  </div>
                  {showTrial && trialMap.message && (
                    <div role="status" className="map-context">{trialMap.message}</div>
                  )}
                  {!showTrial && !layer && shownMetric === "priority" && !(residentRisk && basin) && (
                    <div role="status" className={base ? "map-context" : "map-message"}>
                      {resident ? (phase === "loading" || replay.loading
                        ? "Đang tải bản đồ…" : "Chưa có đánh giá nguy cơ lũ mới.") : mapMessage}
                    </div>
                  )}
                  {!resident && <div className="map-keys" role="group" aria-label="Lớp đường và ranh giới">
                    {(
                      [
                        ["communes", "Xã, phường"],
                        ["districts", "Huyện năm 2020"],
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
                  </div>}
                  <div className="credits">
                    <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">
                      © OpenStreetMap
                    </a>
                    {" · "}
                    <a href="/geography/credits.txt" target="_blank" rel="noreferrer">
                      HydroSHEDS · Copernicus · ESA · Địa giới 2025
                    </a>
                    {!resident && basemap === "satellite" && <>{" · "}<a href="https://cloudless.eox.at/" target="_blank" rel="noreferrer">
                      EOxCloudless · Ảnh Copernicus Sentinel đã xử lý (2020)
                    </a></>}
                    {!resident && reference.includes("districts") && <>{" · "}<a href="https://www.geoboundaries.org/" target="_blank" rel="noreferrer">
                      geoBoundaries · OCHA ROAP · Govt. of Viet Nam
                    </a></>}
                  </div>
                </div>
                {compareActive && <p className="map-role-actions" role="status">
                  {comparable ? !basin ? "Chọn lưu vực để đối chiếu hai nguồn mưa."
                    : `${sourceNames[compareSource]} · ${comparisonValue == null ? "Thiếu dữ liệu tại lưu vực" : valueLabel(comparisonValue) + " mm"}`
                    : compareRain.message || "Chưa có hai nguồn cùng khoảng tích lũy."}
                </p>}
                <div className="legend" aria-label="Chú giải bản đồ">
                  {showTrial ? (
                    Object.entries(trialLevels).map(([key, item]) => {
                      const count = trialMap.counts[key as keyof typeof trialLevels];
                      return count ? <span key={key}><i style={{ background: item.color }} />{item.label} <b>{count}</b></span> : null;
                    })
                  ) : shownMetric !== "priority" ? (
                    <>
                      {!nativeRain?.data && <ThemeLegend state={mapState} metric={shownMetric} selected={basin} rainHours={rainHours} />}
                      {shownMetric === "elevation" && terrainPriority && layer && (
                        (["PRIORITY_REVIEW", "MONITOR"] as const).map(level =>
                          <span key={level}><i style={{ background: levels[level].color }} />{levels[level].label}</span>)
                      )}
                    </>
                  ) : impactGeometry || layer && (!(resident || officer) || residentAssessmentReady) ? (
                    <>
                      {officer && activeFilter && <span className="legend-scope">
                        {communeIds ? "Thống kê theo xã/phường" : "Thống kê toàn tỉnh"}
                      </span>}
                      {priorities.filter(level => !officer || !activeFilter || activeFilter === level).map((level) => (
                        <span key={level}>
                          <i style={{ background: levels[level].color }} />
                          {resident ? residentPriorityLabels[level] : levels[level].label} <b>{counts[level]}</b>
                        </span>
                      ))}
                      {!resident && <button
                        aria-label="Cách đọc mức ưu tiên"
                        title="Cách đọc mức ưu tiên"
                        onClick={() => showHelp(true)}
                      >
                        <CircleHelp />
                      </button>}
                    </>
                  ) : (
                    <span>Ranh giới và địa hình tham khảo</span>
                  )}
                </div>
              </section>
              {!residentRisk && <div className="workspace-sidebar"
                key={forecastShown ? "replay-forecast" : screen === "briefing" ? screen : screen + basin}>
                {weatherScreen ? <ResidentWeather
                  point={weatherLocation?.point} name={weatherLocation?.name}
                  assessment={residentAssessmentReady ? basinProperties : undefined}
                  live={isLive && !liveHistoryAt} now={now} localTime={localTime}
                /> : <>
                {preview ? (
                  <p className="workspace-reference" role="status">Tác động tạm · {localTime(preview.target_time)} UTC+7 · Đang chờ Gold</p>
                ) : (routePanelOpen || panel === "impact") && isLive && trialOn && target && (
                  <p className="workspace-reference">Bản công bố Gold · {localTime(target.target_time)} UTC+7</p>
                )}
                {forecastEntry && <div className="replay-forecast-entry">
                  <button type="button" aria-expanded={forecastShown} onClick={() => setForecastOpen(open => !open)}>
                    <ChartNoAxesCombined size={17} />{forecastShown ? "Ẩn dự phóng lịch sử" : "Mở dự phóng lịch sử"}
                  </button>
                  {forecastShown && !timeline && <p role="status">
                    {replay.loading ? "Đang tải phiên hồi cứu…" : "Chọn một phiên hồi cứu có timeline để xem dự phóng."}
                  </p>}
                  {forecastShown && timeline && !basin && <p role="status">
                    Chọn lưu vực trong danh sách hoặc trên bản đồ để xem dự phóng.
                  </p>}
                </div>}
                {forecastShown && timeline && basin && <ReplaySeries
                  runId={timeline.run.replay_run_id} basin={basin} hours={hours} selected={index} localTime={localTime}
                  canForecast initialForecast onGraph={() => officer ? showOfficer("impact") : navigate("impact")}
                  onSelect={(next) => { setSlotIndex(next); setPlayReset((value) => value + 1); }}
                />}
                {timeline && screen === "overview" && (
                  <details className="overview-panel">
                    <summary>Biến động mức ưu tiên</summary>
                    <PriorityTrend slots={trends?.slots} error={trends?.error} index={index}
                      localTime={localTime} select={next => { setSlotIndex(next); setPlayReset(v => v + 1); }} />
                  </details>
                )}
                {isLive && panel === "basin" && (
                  <>
                    {!liveHistoryAt && access.tomorrow_enabled !== false && (
                      <PointForecast basin={selected} onSelectBasin={select} />
                    )}
                    {!liveHistoryAt && <label className="product">
                      Sản phẩm
                      <select
                        value={product}
                        onChange={(e) => setProduct(e.target.value === "PROJECTED" ? "PROJECTED" : "CURRENT")}
                      >
                        <option value="CURRENT">Đánh giá hiện tại</option>
                        <option value="PROJECTED">
                          Đánh giá dự phóng Gold · Cần release dự phóng
                        </option>
                      </select>
                    </label>}
                    <LivePanel
                      now={now}
                      live={live}
                      scope={scope}
                      selected={basin}
                      horizon={horizon}
                      setHorizon={chooseHorizon}
                      localTime={localTime}
                      demoTarget={demoTarget}
                      historyAt={liveHistoryAt}
                      showTrialDetail={!showTrial}
                    />
                  </>
                )}
                {screen === "briefing" ? <OfficerPanel
                  scope={scope} openEvent={id => { setEventId(id); setWorkspace("events"); }}
                  layer={phase === "ready" && !stale ? layer ?? undefined : undefined} places={places}
                  basin={basin} impact={basinDetail.detail?.impact} loadingImpact={basinDetail.loading}
                  impactError={basinDetail.error} localTime={localTime} filter={filter}
                  onFilter={value => { setRainMode("off"); setMetric("priority"); setFilter(value); }}
                  communeBasins={communeIds}
                  report={officerReport} canExport={access.local_preview || access.permissions.includes("briefing.export")}
                  accessGroup={accessGroup} setAccessGroup={group => { setAccessGroup(group); setRainMode("off"); }}
                  previousLevels={trends?.slots?.[index]?.previous_levels}
                  choose={(id) => { choose(id); setFocus({ basin: id }); }}
                  openImpact={() => { setShowKg(true); showOfficer("impact"); }} route={() => showOfficer("routing")}
                /> : (screen === "overview" || (screen === "basin" && !basin)) && displayGeometry && (showTrial || layer) ? (
                  <Overview
                    geometry={filterBasinGeometry(displayGeometry, communeIds)}
                    places={places}
                    filter={filter}
                    hours={showTrial ? 3 : hours}
                    previousLevels={!showTrial && hours === 3 ? trends?.slots?.[index]?.previous_levels : undefined}
                    select={(id) => {
                      choose(id);
                      setFocus({ basin: id });
                    }}
                  />
                ) : routePanelOpen ? (
                  <>
                    <RoutingPanel target={impactTarget} routing={routing} stale={!preview && stale}
                      candidates={supplements} onReplay={isLive ? () => changeMode("retrospective") : undefined}
                      checkingLive={phase === "loading"} liveError={phase === "error" ? error : undefined} />
                    {!preview && target && !stale && <OperationsPanel scope={scope} permissions={access.permissions} target={target} routing={routing}
                      audience={audience} initialScenario={savedScenarioContext ? params.get("scenario") ?? undefined : undefined}
                      canReportLive={Boolean(isLive && !liveHistoryAt && !stale && target)} />}
                  </>
                ) : panel === "impact" ? (
                  <>
                    {explanation.data && (
                      <div className="overlay-control">
                        {(
                          [
                            ["river", "Sông"],
                            ["facility", "Công trình"],
                            ["road", preview ? "Đường có thể bị ảnh hưởng" : "Đường từ Gold"],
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
                      basinGeometry={impactGeometry ?? layer}
                      previewImpact={preview?.basins[basin]}
                      basin={basin}
                      target={impactTarget}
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
                        {target && !showTrial && (access.local_preview || access.permissions.includes("analysis.read")) &&
                          <a href={"/api/v1/analysis/basin-evidence?" + new URLSearchParams({
                            release_id: target.release_id, target_time: target.target_time, basin_id: basin,
                          })}>Tải căn cứ phân tích</a>}
                      </div>
                    )}
                    {showTrial ? <section className="overview-panel" aria-label="Chi tiết ngưỡng Live">
                      <h2>Lưu vực {basin}</h2>
                      {trialMap.result?.target_time && <p>PDIR‑Now · {localTime(trialMap.result.target_time)} · {trialMap.result.threshold_version}</p>}
                      {trialSignals ? <LiveTrialSummary signals={trialSignals} /> : <p>{trialMap.message || "Chưa có tín hiệu cho lưu vực này."}</p>}
                      <p className="muted">Tác động và định tuyến dùng mốc Gold công bố riêng.</p>
                    </section> : <BasinPanel
                      basin={basin}
                      target={target}
                      mode={mode}
                      hours={hours}
                      setHours={setHours}
                      properties={basinProperties}
                      details={basinDetail}
                    />}
                    {timeline && basin && !forecastShown && !resident && (
                      <ReplaySeries
                        runId={timeline.run.replay_run_id}
                        basin={basin}
                        hours={hours}
                        selected={index}
                        localTime={localTime}
                        canForecast={forecastEntry}
                        onGraph={() => navigate("impact")}
                        onSelect={(next) => {
                          setSlotIndex(next);
                          setPlayReset((v) => v + 1);
                        }}
                      />
                    )}
                  </>
                )}
                </>}
              </div>}
            </div>
            {timeline && (
              <ReplayControls
                key={timeline.run.replay_run_id}
                timeline={timeline}
                runs={replay.runs}
                index={index}
                onIndex={setSlotIndex}
                onRun={selectReplay}
                loading={phase === "loading" || basinDetail.loading}
                localTime={localTime}
                playReset={playReset}
              />
            )}
            {residentRisk && !full && basinOptions.length > 0 && <BasinList ids={filteredBasinOptions}
              layer={publicLayer} selected={basin} choose={id => {
                choose(id);
                setFocus({ basin: id });
                mainRef.current?.querySelector(".map-panel")?.scrollIntoView({ block: "start" });
              }} />}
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
              {resident && <a href="https://nchmf.gov.vn/" target="_blank" rel="noreferrer">Bản tin dự báo chính thức</a>}
              <span>Chỉ dùng cho nghiên cứu</span>
            </footer>
          </>
        )}
      </main>
      </>}
      {accessToast && <div className="workspace-access-toast" role="status">
        <CircleAlert aria-hidden="true" />
        <span>{accessToast.message}</span>
      </div>}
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
