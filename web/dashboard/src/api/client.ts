import type { FeatureCollection, MultiLineString, MultiPolygon, Polygon } from "geojson";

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
}

export type Discovery =
  | { status: "NO_DATA"; release: null }
  | { status: ReleaseStatus; release: Release };

export interface BasinProperties {
  basin_id: string;
  impact_status: string;
  data_status: string | null;
  priority_level: string | null;
}

export interface BasinLayer extends FeatureCollection<Polygon | MultiPolygon, BasinProperties> {
  release_id: string;
  target_time: string;
  status: ReleaseStatus;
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
  threshold_version: string | null;
  reason_codes: string[];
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
  release_id: string;
  target_time: string;
}

export interface RoutingPoint {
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
  warning_distance_m?: number;
  priority_review_distance_m?: number;
}

export interface RoutingResult extends ReleaseTarget {
  origin: string;
  destination: string;
  status: "OK" | "NO_VERIFIED_ROUTE";
  routing_basis: "experimental" | "validated";
  risk_aware: RoutePath | null;
  alternative: RoutePath | null;
  alternative_reason: string | null;
  detour: RoutePath | null;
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

async function get<T>(
  path: string, params: Record<string, string>, signal: AbortSignal,
): Promise<T> {
  const search = new URLSearchParams(params).toString();
  const response = await fetch("/api/v1/" + path + (search ? "?" + search : ""), { signal });
  if (!response.ok) {
    if (response.status === 404) throw new Error("Giờ hoặc release này chưa có dữ liệu công bố.");
    throw new Error("Chưa đọc được dữ liệu từ lakehouse.");
  }
  return response.json() as Promise<T>;
}

export function discover(scope: string, mode: RunMode, signal: AbortSignal): Promise<Discovery> {
  return get("impact/releases/latest", {
    scope_id: scope, run_mode: mode, product_view: "CURRENT",
  }, signal);
}

export function getRelease(release: string, signal: AbortSignal): Promise<Discovery> {
  return get("impact/releases/" + encodeURIComponent(release), {}, signal);
}

export function listReplays(scope: string, signal: AbortSignal): Promise<{ runs: ReplayRun[] }> {
  return get("replays", { scope_id: scope }, signal);
}

export function loadReplay(replayId: string, signal: AbortSignal): Promise<ReplayTimeline> {
  return get("replays/" + encodeURIComponent(replayId) + "/slots", {}, signal);
}

function assertTarget(expected: ReleaseTarget, received: ReleaseTarget) {
  if (
    expected.release_id !== received.release_id
    || Date.parse(expected.target_time) !== Date.parse(received.target_time)
  ) {
    throw new Error("Lakehouse trả dữ liệu khác giờ hoặc phiên bản đang xem.");
  }
}

export async function loadBasins(target: ReleaseTarget, signal: AbortSignal): Promise<BasinLayer> {
  const result = await get<BasinLayer>("map/layers/basins", { ...target }, signal);
  assertTarget(target, result);
  return result;
}

export async function loadBasin(
  target: ReleaseTarget, basin: string, signal: AbortSignal,
): Promise<BasinDetail> {
  const result = await get<BasinDetail>(
    "impact/basins/" + encodeURIComponent(basin), { ...target }, signal,
  );
  assertTarget(target, result);
  if (result.impact.basin_id !== basin) throw new Error("Lakehouse trả nhầm lưu vực.");
  return result;
}

export async function loadRoutingPoints(target: ReleaseTarget, signal: AbortSignal): Promise<RoutingPoint[]> {
  const result = await get<ReleaseTarget & { points: RoutingPoint[] }>(
    "routing/release-points", { ...target }, signal,
  );
  assertTarget(target, result);
  return result.points;
}

export async function compareReleaseRoute(
  target: ReleaseTarget, origin: string, destination: string, signal: AbortSignal,
): Promise<RoutingResult> {
  const response = await fetch("/api/v1/routing/release-compare", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ...target, origin, destination }),
    signal,
  });
  if (!response.ok) {
    throw new Error(response.status === 400
      ? "Kiểm tra điểm đi và điểm đến ở mốc đang xem."
      : "Chưa tính được tuyến từ lakehouse.");
  }
  const result: RoutingResult = await response.json();
  assertTarget(target, result);
  if (origin !== result.origin || destination !== result.destination) {
    throw new Error("API trả tuyến của cặp điểm khác.");
  }
  return result;
}
