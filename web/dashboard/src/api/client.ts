import type { FeatureCollection, Geometry, MultiLineString, MultiPolygon, Polygon } from "geojson";

export type RunMode = "operational" | "retrospective";
export type ReleaseStatus = "PUBLISHED" | "STALE";
export type Priority = "NOT_FLAGGED" | "MONITOR" | "PRIORITY_REVIEW" | "UNKNOWN";

export interface Release {
  release_id: string;
  scope_id: string;
  run_mode: RunMode;
  product_view: string;
  target_times: string[];
  published_at: string;
  freshness_deadline: string;
  basin_version: string;
  graph_version?: string;
  assessment_set_ids?: string[];
}

export type Discovery = { status: "NO_DATA"; release: null } | { status: ReleaseStatus; release: Release };

export interface BasinProperties {
  basin_id: string;
  trial_level?: string;
  impact_status?: string;
  data_status?: string | null;
  priority_level?: string | null;
  basin_area_km2?: number;
  upstream_area_km2?: number;
  next_down_id?: string | null;
  priority_rank?: number | null;
  ranking_ratio?: number | null;
  excess_ratio?: number | null;
  runoff_ratio?: number | null;
  cn_base?: number | null;
  cn_selected?: number | null;
  arc_class?: string | null;
  cn_fallback?: boolean;
  rainfall_mm?: number | null;
  excess_rainfall_mm?: number | null;
  runoff_mm?: number | null;
  soil_moisture?: number | null;
  soil_moisture_at_event_start?: number | null;
  rain_ratio?: number | null;
  population_estimate?: number | null;
  facility_count?: number | null;
  reason_codes?: string[] | null;
}

export type BasinGeometry = FeatureCollection<Polygon | MultiPolygon, BasinProperties>;

export interface BasinBase extends BasinGeometry {
  scope_id: string;
  basin_version: string;
  snapshot_id: string;
}

export interface BasinLayer extends BasinGeometry {
  release_id: string;
  target_time: string;
  status: ReleaseStatus;
  window_hours?: number;
  available_assessment_windows?: number[];
  assessment_window_status?: "PUBLISHED" | "MISSING";
}

export interface Assessment {
  window_hours: number;
  priority_level: string | null;
  data_status: string;
  calibration_status: string;
  rainfall_mm: number | null;
  excess_rainfall_mm: number | null;
  runoff_mm: number | null;
  rain_ratio: number | null;
  excess_ratio: number | null;
  runoff_ratio: number | null;
  cn_selected: number | null;
  cn_base?: number | null;
  cn_fallback?: boolean;
  arc_class?: string | null;
  rain_reference_mm?: number | null;
  priority_rank?: number | null;
  ranking_ratio?: number | null;
  thresholds_mm?: { excess_rainfall_mm: number | null; runoff_mm: number | null };
  threshold_version: string | null;
  reason_codes: string[];
  soil_moisture?: number | null;
  soil_moisture_at_event_start?: number | null;
  coverage_by_signal?: Record<
    string,
    {
      basin_area_time_fraction: number | null;
      expected_hours: number;
      valid_hours: number;
    }
  >;
  weather_sources?: { rainfall: string[]; runoff: string[] };
}

export interface BasinDetail {
  release_id: string;
  target_time: string;
  status: ReleaseStatus;
  assessments: Assessment[];
  missing_window_hours: number[];
  impact: {
    basin_id: string;
    impact_status: string;
    population_estimate: number | null;
    population_coverage_ratio: number | null;
    facility_count: number | null;
    crossing_count: number | null;
    road_length_m: number | null;
    reason_codes: string[];
  };
}

export interface ReleaseTarget {
  simulation_id?: string;
  live_scope_id?: string;
  graph_version?: string;
  release_id: string;
  target_time: string;
}

export type RouteEndpoint = string | { longitude: number; latitude: number };

export interface RoutingPoint {
  facility_type?: string | null;
  catalog_id?: string | null;
  from_settlement_catalog?: boolean;
  has_source_name?: boolean;
  automatic_snap?: boolean;
  access_point_id: string;
  name: string;
  point_type: string;
  coordinates: [number, number] | null;
  is_verified_evacuation_site: boolean;
  is_simulation_destination?: boolean;
}

export interface RoutePath {
  geometry: MultiLineString;
  length_m: number;
  travel_time_s: number | null;
  warning_distance_m?: number | null;
  priority_review_distance_m?: number | null;
  exposure_status?: "MEASURED" | "UNKNOWN";
  exposure_reason?: string | null;
  basin_evidence?: { basin_id: string; priority: string; road_edge_ids: string[] }[];
  ordered_edge_refs?: { edge_id: string; direction?: string; from?: number; to?: number }[];
  non_main_distance_m?: number;
  steep_reduction_m?: number;
  delta_travel_time_s?: number;
  terrain?: {
    mountain_fraction_of_covered: number | null;
    mountain_coverage_fraction: number | null;
    dem_coverage_fraction: number | null;
    max_uphill_grade_p95_pct?: number | null;
    steep_grade_threshold_pct?: number;
    steep_length_m: number;
    grade_unknown_length_m: number;
  };
  surface?: { length_m_by_surface: Record<string, number>; unknown_length_m: number };
}

export interface RoutingResult extends ReleaseTarget {
  origin: RouteEndpoint;
  destination: RouteEndpoint;
  pins?: Partial<Record<"origin" | "destination", {
    coordinates: [number, number];
    original_coordinates?: [number, number];
    distance_m: number;
    connection_kind?: "STRAIGHT_LINE";
  }>>;
  status: "OK" | "NO_VERIFIED_ROUTE" | "NO_RELIABLE_ROUTE";
  routing_basis: "experimental" | "validated";
  graph_version?: string;
  risk_aware: RoutePath | null;
  baseline?: RoutePath | null;
  main_matches_baseline?: boolean | null;
  alternative: RoutePath | null;
  alternative_reason: string | null;
  detour: RoutePath | null;
  lookahead_missing?: string[];
  excluded_direction_count?: number;
  excluded_baseline_segments?: {
    road_edge_id: string;
    direction: "forward" | "reverse";
    reasons: { target_time: string; code: string; basin_ids: string[] }[];
  }[];
}

export interface ReplayRun {
  replay_run_id: string;
  flood_event_id: string;
  event_revision: number;
  spatial_scope_id: string;
  timeline_start: string;
  timeline_end: string;
}

export interface ReplaySlot {
  slot_index: number;
  slot_time: string;
  data_status: "OK" | "PARTIAL" | "NO_DATA";
  release_refs: (ReleaseTarget & { product_view: string })[];
}

export interface ReplayTimeline {
  run: ReplayRun;
  slots: ReplaySlot[];
}

export interface ReplayBasinSeries {
  replay_run_id: string;
  basin_id: string;
  slots: Array<{
    slot_index: number;
    slot_time: string;
    data_status: ReplaySlot["data_status"];
    release_id: string | null;
    windows: Array<
      Pick<
        Assessment,
        | "window_hours"
        | "rainfall_mm"
        | "excess_rainfall_mm"
        | "runoff_mm"
        | "cn_selected"
        | "cn_base"
        | "soil_moisture_at_event_start"
        | "thresholds_mm"
        | "data_status"
        | "priority_level"
      >
    >;
  }>;
}

export type ForecastAvailability = "recorded" | "estimated";

export interface ReplayForecastReading {
  value_mm: number;
  threshold_mm: number | null;
  exceeds: boolean | null;
  status: string;
  reference_version: string | null;
  model_run_time: string;
  available_at: string;
  recorded_available_at: string;
  availability_basis: ForecastAvailability;
  lead_hours: number;
  coverage: number;
}

export interface ReplayBasinForecast {
  replay_run_id: string;
  basin_id: string;
  weather_snapshot_id: string | null;
  window_hours: number;
  lead_hours: number;
  availability: ForecastAvailability;
  kg: { status: string; graph_version: string; facilities?: number; road_edges?: number };
  slots: {
    slot_index: number;
    slot_time: string;
    cutoff: string;
    ifs: ReplayForecastReading | null;
    gfs: ReplayForecastReading | null;
  }[];
}

export interface HistoricalEvent {
  flood_event_id: string;
  event_revision: number;
  event_type: string;
  start_time: string | null;
  end_time: string | null;
  time_precision: string;
  admin_id: string | null;
  admin_name?: string | null;
  footprint_verified: boolean;
  basins: number;
  replay_runs?: string[];
}

export interface EventDetail {
  event: HistoricalEvent;
  event_snapshot_id?: string;
  evidence: {
    evidence_role: string;
    place_text: string | null;
    time_text: string | null;
    excerpt: string;
    title: string | null;
    source_url: string | null;
    published_at: string | null;
  }[];
  basins: {
    basin_id: string;
    relation_type: string;
    confidence: number;
    footprint_verified: boolean;
    affected_area_km2: number | null;
  }[];
}

export type GraphMode = "nearby" | "upstream" | "downstream";
export interface BasinFlow {
  node_id: string;
  basin_id: string;
  upstream_count: number;
  downstream_count: number;
  edge_status: string | null;
  terminal_type: string | null;
  source_downstream_id: string | null;
}

export interface BasinExplanation extends ReleaseTarget {
  basin_id: string;
  impact: BasinDetail["impact"];
  facilities?: { id: string; label: string }[];
  total_road_edges?: number;
  road_sample_limit?: number;
  graph: {
    status: "OK" | "UNAVAILABLE";
    graph_version: string;
    flow?: BasinFlow;
    rows: Array<{
      root: { id: string; key: string; kind?: string };
      node: { id: string; key: string; label: string; kind: string };
      depth: number;
      edges: Array<{ id: string; evidence_id: string; label: string; source: string; target: string }>;
    }>;
  };
  overlay: FeatureCollection;
  locations?: FeatureCollection<Geometry, { node_id: string }>;
  warnings: string[];
  roads: Array<{
    road_edge_id: string;
    direction: string;
    field_status: string | null;
    highway_class: string | null;
    hazard_flags: string[];
    coverage_ratio: number | null;
  }>;
}

export async function get<T>(path: string, params: Record<string, string>, signal: AbortSignal, simulation?: string): Promise<T> {
  const search = new URLSearchParams(params).toString();
  const response = await fetch("/api/v1/" + path + (search ? "?" + search : ""), { signal, headers: simulationHeaders(simulation) });
  if (!response.ok) {
    if (response.status === 404) throw new Error("Chưa tìm thấy dữ liệu đã công bố cho mốc đang xem.");
    throw new Error("Chưa đọc được dữ liệu từ lakehouse.");
  }
  return response.json() as Promise<T>;
}

export function discover(
  scope: string,
  mode: RunMode,
  signal: AbortSignal,
  product = "CURRENT",
  publicRead = false,
): Promise<Discovery> {
  return get(
    publicRead ? "public/releases/latest" : "impact/releases/latest",
    {
      scope_id: scope,
      run_mode: mode,
      product_view: product,
    },
    signal,
  );
}

export function getRelease(release: string, signal: AbortSignal, publicRead = false): Promise<Discovery> {
  return get((publicRead ? "public/releases/" : "impact/releases/") + encodeURIComponent(release), {}, signal);
}

export function listReplays(scope: string, signal: AbortSignal, publicRead = false): Promise<{ runs: ReplayRun[] }> {
  return get(publicRead ? "public/replays" : "replays", { scope_id: scope }, signal);
}

export function loadReplay(replayId: string, signal: AbortSignal, publicRead = false): Promise<ReplayTimeline> {
  return get((publicRead ? "public/replays/" : "replays/") + encodeURIComponent(replayId) + "/slots", {}, signal);
}

export async function loadBasinBase(scope: string, releaseId: string, signal: AbortSignal, publicRead = false) {
  const params: Record<string, string> = { scope_id: scope };
  if (releaseId) params.reference_release_id = releaseId;
  const result = await get<BasinBase>(publicRead ? "public/basins/base" : "map/layers/basins/base", params, signal);
  if (result.scope_id !== scope) throw new Error("Lakehouse trả ranh giới khác phạm vi.");
  return result;
}

export async function loadReplayBasin(replayId: string, basin: string, signal: AbortSignal) {
  const result = await get<ReplayBasinSeries>(
    "replays/" + encodeURIComponent(replayId) + "/basins/" + encodeURIComponent(basin),
    {},
    signal,
  );
  if (result.replay_run_id !== replayId || result.basin_id !== basin) {
    throw new Error("Lakehouse trả chuỗi dữ liệu khác phiên hồi cứu hoặc lưu vực.");
  }
  return result;
}

export async function loadReplayForecast(
  replayId: string, basin: string, hours: number, lead: number, availability: ForecastAvailability,
  snapshot: string | null, signal: AbortSignal,
) {
  const result = await get<ReplayBasinForecast>(
    "replays/" + encodeURIComponent(replayId) + "/basins/" + encodeURIComponent(basin) + "/forecast",
    { window_hours: String(hours), lead_hours: String(lead), availability, ...(snapshot ? { snapshot_id: snapshot } : {}) },
    signal,
  );
  if (result.replay_run_id !== replayId || result.basin_id !== basin || result.window_hours !== hours
    || result.lead_hours !== lead || result.availability !== availability
    || (snapshot && result.weather_snapshot_id !== snapshot)) {
    throw new Error("Lakehouse trả dự phóng khác phiên, lưu vực hoặc mốc đang xem.");
  }
  return result;
}

export function simulationHeaders(id?: string): Record<string, string> {
  return id ? { "X-Simulation-ID": id } : {};
}

// A preview key lives only in the UI. Never send it to a published-release endpoint.
export function isPreview(target?: ReleaseTarget | null) {
  return !!target && (
    (!!target.simulation_id && target.release_id.startsWith("preview-")) ||
    (!!target.live_scope_id && /^live-preview-[a-f0-9]{64}$/.test(target.release_id))
  );
}

export async function readPreview<T extends ReleaseTarget>(
  target: ReleaseTarget, body: Record<string, unknown>, signal: AbortSignal,
): Promise<T> {
  const match = /^preview-(\d+)-([a-f0-9]{64})$/.exec(target.release_id);
  const liveRevision = target.live_scope_id && /^live-preview-([a-f0-9]{64})$/.exec(target.release_id)?.[1];
  if (!liveRevision && (!match || !target.simulation_id)) throw new Error("Mốc tạm không hợp lệ.");
  const path = liveRevision ? "/api/v1/live/impact/query"
    : "/api/v1/simulations/" + encodeURIComponent(target.simulation_id!) + "/previews/" + match![1] + "/" + match![2];
  const query = { ...body, target_time: target.target_time };
  const response = await fetch(path, {
    method: "POST", signal,
    headers: { "Content-Type": "application/json", ...simulationHeaders(target.simulation_id) },
    body: JSON.stringify(liveRevision ? {
      scope_id: target.live_scope_id, graph_version: target.graph_version, revision: liveRevision, query,
    } : query),
  });
  if (!response.ok) throw new Error(response.status === 409
    ? "Mốc tạm đã đổi hoặc hết hạn. Hãy xem lại giờ đang chọn." : "Chưa đọc được kết quả tạm. Thử lại sau.");
  const raw = await response.json();
  if (raw.result_stage !== "PROVISIONAL" || raw.preview_id !== target.release_id ||
      raw.release_id || !target.graph_version || raw.graph_version !== target.graph_version ||
      (liveRevision && (raw.scope_id !== target.live_scope_id || raw.revision !== liveRevision ||
        Date.parse(raw.expires_at) <= Date.now())))
    throw new Error("Bản tạm không khớp với mốc đang xem.");
  const result = { ...raw, release_id: raw.preview_id, live_scope_id: target.live_scope_id } as T;
  assertTarget(target, result);
  return result;
}

function releaseParams({ release_id, target_time }: ReleaseTarget) {
  return { release_id, target_time };
}

export function assertTarget(expected: ReleaseTarget, received: ReleaseTarget) {
  if (
    expected.release_id !== received.release_id ||
    (expected.simulation_id ?? null) !== (received.simulation_id ?? null) ||
    (expected.live_scope_id ?? null) !== (received.live_scope_id ?? null) ||
    Date.parse(expected.target_time) !== Date.parse(received.target_time)
  ) {
    throw new Error("Lakehouse trả dữ liệu khác giờ hoặc phiên bản đang xem.");
  }
}

export async function loadBasins(target: ReleaseTarget, signal: AbortSignal, hours = 3, publicRead = false): Promise<BasinLayer> {
  const result = await get<BasinLayer>(publicRead ? "public/basins" : "map/layers/basins", { ...releaseParams(target), window_hours: String(hours) }, signal, target.simulation_id);
  assertTarget(target, result);
  if (result.window_hours != null && result.window_hours !== hours) throw new Error("Lakehouse trả nhầm cửa sổ.");
  return result;
}

export function listEvents(scope: string, signal: AbortSignal, publicRead = false) {
  return get<{ events: HistoricalEvent[]; truncated: boolean }>(publicRead ? "public/events" : "events", { scope_id: scope }, signal);
}

export function loadEvent(scope: string, id: string, replayId: string, signal: AbortSignal, publicRead = false) {
  const inputs: Record<string, string> = { scope_id: scope };
  if (replayId) inputs.replay_run_id = replayId;
  return get<EventDetail>((publicRead ? "public/events/" : "events/") + encodeURIComponent(id), inputs, signal);
}

export async function explainBasin(
  target: ReleaseTarget,
  basin: string,
  mode: GraphMode,
  hops: number,
  signal: AbortSignal,
) {
  const result = isPreview(target)
    ? await readPreview<BasinExplanation>(target, { action: "explain", basin_id: basin, mode, hops }, signal)
    : await get<BasinExplanation>(
    "impact/basins/" + encodeURIComponent(basin) + "/explain",
    {
      ...releaseParams(target),
      mode,
      hops: String(hops),
    },
    signal, target.simulation_id,
  );
  assertTarget(target, result);
  if (target.graph_version && target.graph_version !== result.graph.graph_version)
    throw new Error("Đồ thị khác phiên bản mô phỏng.");
  if (result.basin_id !== basin) throw new Error("Lakehouse trả nhầm quan hệ lưu vực.");
  return result;
}

export async function loadBasin(target: ReleaseTarget, basin: string, signal: AbortSignal): Promise<BasinDetail> {
  const result = await get<BasinDetail>("impact/basins/" + encodeURIComponent(basin), releaseParams(target), signal, target.simulation_id);
  assertTarget(target, result);
  if (result.impact.basin_id !== basin) throw new Error("Lakehouse trả nhầm lưu vực.");
  return result;
}

export async function loadRoutingPoints(target: ReleaseTarget, signal: AbortSignal): Promise<RoutingPoint[]> {
  const result = isPreview(target)
    ? await readPreview<ReleaseTarget & { points: RoutingPoint[] }>(target, { action: "points" }, signal)
    : await get<ReleaseTarget & { points: RoutingPoint[] }>(
    "routing/release-points",
    releaseParams(target),
    signal, target.simulation_id,
  );
  assertTarget(target, result);
  return result.points;
}

export async function compareReleaseRoute(
  target: ReleaseTarget,
  origin: RouteEndpoint,
  destination: RouteEndpoint,
  signal: AbortSignal,
  strict = false,
  lookahead = 0,
): Promise<RoutingResult> {
  const response = isPreview(target) ? null : await fetch("/api/v1/routing/release-compare", {
    method: "POST",
    headers: { "Content-Type": "application/json", ...simulationHeaders(target.simulation_id) },
    body: JSON.stringify({
      ...releaseParams(target),
      origin,
      destination,
      ...(strict ? { policy_mode: "strict" } : {}),
      ...(lookahead ? { lookahead_hours: lookahead } : {}),
    }),
    signal,
  });
  if (response && !response.ok) {
    throw new Error(
      response.status === 400
        ? "Kiểm tra điểm đi và điểm đến ở mốc đang xem."
        : "Chưa tính được tuyến từ lakehouse.",
    );
  }
  const result:
    | RoutingResult
    | (ReleaseTarget & {
        origin: RouteEndpoint;
        destination: RouteEndpoint;
        status: "PIN_UNAVAILABLE";
        side: "origin" | "destination";
        reason: string;
        max_distance_m: number;
      }) = response ? await response.json() : await readPreview<RoutingResult>(target, {
      action: "compare", origin, destination, policy_mode: strict ? "strict" : "published",
    }, signal);
  assertTarget(target, result);
  const same = (a: RouteEndpoint, b: RouteEndpoint) =>
    typeof a === "string" || typeof b === "string"
      ? a === b
      : a.longitude === b.longitude && a.latitude === b.latitude;
  if (!same(origin, result.origin) || !same(destination, result.destination)) {
    throw new Error("API trả tuyến của cặp điểm khác.");
  }
  if (result.status === "PIN_UNAVAILABLE") {
    const side = result.side === "origin" ? "Điểm đi" : "Điểm đến";
    const details: Record<string, string> = {
      ambiguous: " nằm gần nhiều đoạn đường. Phóng to và ghim lại trên một đoạn cách xa giao lộ.",
      outside_aoi: " nằm ngoài phạm vi mạng đường của mốc đang xem.",
      no_eligible_road: " chưa có đoạn đường ô tô phù hợp trong phạm vi này.",
    };
    throw new Error(side + (details[result.reason] ??
      " cách đường hơn " + result.max_distance_m + " m. Bản này chưa có ranh định tuyến để tìm điểm nối xa hơn."));
  }
  if (target.graph_version && target.graph_version !== result.graph_version)
    throw new Error("Tuyến khác phiên bản đồ thị mô phỏng.");
  return result;
}
