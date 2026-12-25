import { useEffect, useState, useMemo } from "react";
import type { FeatureCollection, Geometry, Position } from "geojson";
import { get, type BasinGeometry } from "../../api/client";
import type { TrialSignals } from "./LiveThresholdTrial";
import type { Metric } from "./Overview";
import rasters from "./rasters.json";
import { trialLevels } from "./priority";

type TrialLevel = keyof typeof trialLevels;
interface TrialSurface {
  status: "EXPERIMENTAL" | "DISABLED" | "NO_DATA" | "OUTSIDE_SCOPE" | "OUT_OF_SEASON" | "UNAVAILABLE";
  publication?: "PROVISIONAL" | "DEMO";
  basin_version?: string;
  target_time?: string;
  levels?: Record<string, TrialLevel>;
  signals?: Record<string, TrialSignals>;
  threshold_version?: string;
  revision?: string;
  scope_id?: string;
}

export function useTrialMap(geometry: BasinGeometry | null, version: string | undefined, scope_id: string,
                            active: boolean, revision: string, demoTarget: string) {
  const params: Record<string, string> = { scope_id };
  if (demoTarget) params.demo_target = demoTarget;
  const response = useLayer<TrialSurface>(active ? "live/threshold-map" : "", params, demoTarget ? 0 : 30000, revision);
  const result = response?.data;
  const mismatch =
    (result?.basin_version && result.basin_version !== version) ||
    (result?.scope_id && result.scope_id !== scope_id) ||
    (demoTarget && result?.target_time && Date.parse(demoTarget) !== Date.parse(result.target_time));
  const counts = {} as Partial<Record<TrialLevel, number>>;
  const mapped = geometry && {
    ...geometry,
    features: geometry.features.map((feature) => {
      const level: TrialLevel = mismatch ? "NO_DATA" : result?.status === "OUT_OF_SEASON" ? "OUT_OF_SEASON"
        : result?.levels?.[feature.properties.basin_id] ?? "NO_DATA";
      counts[level] = (counts[level] ?? 0) + 1;
      const { basin_id, basin_area_km2, upstream_area_km2, next_down_id } = feature.properties;
      const signals = mismatch ? undefined : result?.signals?.[basin_id];
      const values = [signals?.rainfall["1"], signals?.rainfall["3"], signals?.rainfall["6"], signals?.excess];
      const ratios = values.flatMap(signal =>
        signal?.value_mm != null && signal.threshold_mm != null && signal.threshold_mm > 0
          ? [signal.value_mm / signal.threshold_mm]
          : []);
      return { ...feature, properties: {
        basin_id, basin_area_km2, upstream_area_km2, next_down_id, trial_level: level,
        rainfall_mm: signals?.rainfall["3"]?.value_mm,
        excess_rainfall_mm: signals?.excess?.value_mm,
        ranking_ratio: ratios.length ? Math.max(...ratios) : null,
        data_status: signals?.rainfall_excess_policy.policy_data_status,
      }};
    }),
  };
  const message = mismatch ? "Khác phiên bản lưu vực"
    : response?.error || result?.status === "UNAVAILABLE" ? "Không tải được đánh giá thử nghiệm"
    : !response ? "Đang tải đánh giá…"
    : result?.status === "DISABLED" ? "Chưa bật ngưỡng thử nghiệm"
    : result?.status === "OUTSIDE_SCOPE" ? "Ngoài phạm vi Sơn La"
    : result?.status === "OUT_OF_SEASON" ? "Chưa có ngưỡng áp dụng cho tháng hiện tại"
    : result?.status === "NO_DATA" ? "Chưa có kết quả đánh giá ở mốc này" : "";
  return { mapped, counts, result: mismatch ? undefined : result, message };
}

export const categories: Record<string, { title: string; color: string }> = {
  healthcare: { title: "Y tế", color: "#ff657e" },
  education: { title: "Giáo dục", color: "#75b8ff" },
  civic_support: { title: "Công cộng", color: "#ffbd5a" },
  emergency_response: { title: "Ứng cứu", color: "#ff813d" },
  shelter: { title: "Trú ẩn", color: "#71f2bf" },
  power_infrastructure: { title: "Điện", color: "#d5a1ff" },
};
export type Facilities = FeatureCollection<
  Geometry,
  { name: string | null; category: string; center: Position; basins: string[] }
> & { basin_version: string };
export const sourceNames: Record<string, string> = {
  rain: "Mưa mới nhất",
  gsmap_now: "GSMaP NOW",
  gsmap_standard: "GSMaP Standard",
  pdir_now: "PDIR-Now",
  ifs_precip: "Dự báo IFS",
  gfs_surface: "Dự báo GFS",
  era5_land: "ERA5-Land · 0–7 cm",
  era5_rain: "Mưa ERA5-Land",
  era5_runoff: "Runoff bề mặt ERA5-Land",
  published_assessment: "Mưa theo release hồi cứu",
};
interface Surface {
  basin_version?: string;
  source?: string;
  expires_at?: string | null;
  window_start?: string;
  window_end?: string;
  status?: string;
  model_run_time?: string;
  snapshot_id?: string;
  values: Record<string, number | null>;
  coverage?: Record<string, number | null>;
  outlook?: {
    status: string;
    reference_version?: string | null;
    basins: Record<string, { status: string; threshold_mm: number | null; exceeds: boolean | null }>;
  };
}

function useLayer<T>(path: string, params: Record<string, string>, interval = 0, revision = "") {
  const query = new URLSearchParams(params).toString();
  const key = path + "?" + query;
  const [result, set] = useState<{ key: string; data?: T; error?: boolean }>();
  useEffect(() => {
    if (!path) return;
    let current: AbortController;
    const read = () => {
      current?.abort();
      const controller = (current = new AbortController());
      get<T>(path, Object.fromEntries(new URLSearchParams(query)), controller.signal)
        .then((data) => {
          if (!controller.signal.aborted) set({ key, data });
        })
        .catch(() => {
          if (!controller.signal.aborted) set({ key, error: true });
        });
    };
    read();
    const timer = interval ? window.setInterval(read, interval) : undefined;
    return () => {
      current.abort();
      window.clearInterval(timer);
    };
  }, [key, path, query, interval, revision]);
  return path && result?.key === key ? result : undefined;
}

export function useFacilities(scope_id: string, release: string, active: boolean, publicRead = false) {
  const params: Record<string, string> = { scope_id };
  if (release && !publicRead) params.reference_release_id = release;
  return useLayer<Facilities>(active ? publicRead ? "public/facilities" : "map/layers/facilities" : "", params);
}

export function isRaster(metric: Metric): metric is "landcover" | "elevation" {
  return metric === "landcover" || metric === "elevation";
}

export function useRainMap(geometry: BasinGeometry | null, version: string | undefined, scope: string,
                           options: { active: boolean; publicRead: boolean; forecast: boolean; hours: number;
                             target?: string; release?: string; historical: boolean; source: string }) {
  const params: Record<string, string> = {
    scope_id: scope, source: options.forecast ? "ifs_precip" : options.source, window_hours: String(options.hours),
  };
  if (options.target) params.target_time = options.target;
  if (options.release) params.release_id = options.release;
  else if (options.historical) params.historical = "true";
  const path = options.publicRead ? "public/rain" : "map/rain";
  const response = useLayer<Surface>(options.active ? path : "", params, options.historical ? 0 : 30000);
  const received = response?.data;
  const mismatch = received?.basin_version && version && received.basin_version !== version;
  const expiry = received?.expires_at ? Date.parse(received.expires_at) : 0;
  const [, tick] = useState(0);
  useEffect(() => {
    if (!expiry || expiry <= Date.now()) return;
    const timer = window.setTimeout(() => tick(n => n + 1), expiry - Date.now() + 1);
    return () => window.clearTimeout(timer);
  }, [expiry]);
  const expired = expiry > 0 && expiry <= Date.now();
  const surface = mismatch || expired ? undefined : received;
  const mapped = useMemo(() => geometry && ({ ...geometry,
    features: geometry.features.map(feature => ({ ...feature, properties: {
      ...feature.properties, rainfall_mm: surface?.values[feature.properties.basin_id] ?? null,
      rain_coverage: surface?.coverage?.[feature.properties.basin_id] ?? null,
      forecast_rain_exceeds: surface?.outlook?.basins[feature.properties.basin_id]?.exceeds ?? null,
      forecast_rain_threshold_mm: surface?.outlook?.basins[feature.properties.basin_id]?.threshold_mm ?? null,
    } })),
  }), [geometry, surface]);
  const values = mapped?.features.flatMap(feature => feature.properties.rainfall_mm == null ? [] : [feature.properties.rainfall_mm]) ?? [];
  const message = !options.active ? "" : expired ? "Bản tạm đã hết hạn"
    : mismatch ? "Khác phiên bản lưu vực" : response?.error ? "Không tải được bản đồ mưa"
    : !response ? "Đang tải bản đồ mưa…" : !values.length ? "Chưa có mưa đủ độ phủ cho mốc và cửa sổ này" : "";
  return { mapped, surface, count: values.length, max: Math.max(0, ...values), message };
}

export function useThematicMap(
  geometry: BasinGeometry | null,
  version: string | undefined,
  scope_id: string,
  metric: Metric,
  live: boolean,
  clock: string | undefined,
  source: string,
  forecastTime: string,
  revision: string,
  active: boolean,
  historyAt = "",
  referenceRelease = "",
) {
  const params: Record<string, string> = { scope_id };
  let path = "";
  if (metric === "soil_moisture" && (live || clock)) {
    path = "map/layers/moisture";
    if (clock) params.target_time = clock;
    if (referenceRelease) params.reference_release_id = referenceRelease;
  } else if (live && (metric === "rainfall_mm" || metric === "runoff_mm")) {
    path = "live/grid/map";
    params.source = metric === "runoff_mm" ? (historyAt ? "runoff" : "gfs_surface") : source;
    if (historyAt) {
      params.historical = "true";
      params.target_time = historyAt;
    } else if (["gfs_surface", "ifs_precip"].includes(params.source) && forecastTime) {
      params.target_time = forecastTime;
    }
  }
  const response = useLayer<Surface>(
    active ? path : "",
    params,
    live && !historyAt ? (metric === "soil_moisture" ? 600000 : 30000) : 0,
    path === "live/grid/map" ? revision : "",
  );
  const mismatch = response?.data?.basin_version && version && response.data.basin_version !== version;
  const expiry = response?.data?.expires_at ? Date.parse(response.data.expires_at) : 0;
  const [, tick] = useState(0);
  useEffect(() => {
    if (!expiry || expiry <= Date.now()) return;
    const timer = window.setTimeout(() => tick(n => n + 1), expiry - Date.now() + 1);
    return () => window.clearTimeout(timer);
  }, [expiry]);
  const expired = expiry > 0 && expiry <= Date.now();
  const surface = mismatch || expired ? undefined : response?.data;
  const usePublished = !!historyAt && !!response && !Object.keys(surface?.values ?? {}).length && !!geometry &&
    (metric === "rainfall_mm" || metric === "runoff_mm") &&
    geometry.features.some(({ properties }) => Number.isFinite(properties[metric]));
  const mapped = useMemo(() => {
    if (!geometry || !path || usePublished) return geometry;
    return {
      ...geometry,
      features: geometry.features.map((f) => ({
        ...f,
        properties: { ...f.properties, [metric]: surface?.values?.[f.properties.basin_id] ?? null },
      })),
    };
  }, [geometry, path, surface, metric, usePublished]);
  const values =
    isRaster(metric) || metric === "priority"
      ? []
      : (mapped?.features
          .map((f) => f.properties[metric])
          .filter((v): v is number => v != null && Number.isFinite(v)) ?? []);
  return {
    mapped,
    surface,
    count: values.length,
    max: Math.max(0, ...values),
    message: expired ? "Bản tạm đã hết hạn" : !path || usePublished
      ? ""
      : mismatch
        ? "Khác phiên bản lưu vực"
        : response?.error
          ? "Không tải được lớp dữ liệu"
          : !response
            ? "Đang tải dữ liệu…"
            : !values.length
              ? "Không có số liệu ở mốc này"
              : "",
  };
}

export function colorScale(metric: Metric, maximum: number) {
  const moisture = metric.startsWith("soil_moisture");
  const colors = moisture
    ? ["#bb8246", "#f3d890", "#81d2c1", "#259dba", "#2658aa"]
    : metric === "runoff_mm"
      ? ["#233b51", "#89e6de", "#28b4b9", "#6383f6", "#b59aff"]
      : ["#233b51", "#97e2ff", "#389de6", "#6152cf", "#e990fc"];
  const high = moisture ? 0.6 : Math.max(maximum, 0.001);
  return { colors, high };
}

export function valueLabel(value: number) {
  return value.toLocaleString("vi-VN", { maximumSignificantDigits: 4 });
}

export function rasterSampler(metric: "landcover" | "elevation", onSettled?: () => void) {
  const image = new Image();
  const canvas = document.createElement("canvas");
  const context = canvas.getContext("2d", { willReadFrequently: true });
  image.onload = () => {
    canvas.width = image.width;
    canvas.height = image.height;
    context?.drawImage(image, 0, 0);
    onSettled?.();
  };
  image.onerror = () => onSettled?.();
  image.src = "/themes/" + metric + ".png";
  const [west, south, east, north] = rasters.bounds;
  const y = (lat: number) => Math.asinh(Math.tan((lat * Math.PI) / 180));
  return (lng: number, lat: number) => {
    if (!image.naturalWidth || !context || lng < west || lng >= east || lat <= south || lat > north) return "";
    const column = Math.floor(((lng - west) / (east - west)) * canvas.width);
    const row = Math.floor(((y(north) - y(lat)) / (y(north) - y(south))) * canvas.height);
    const [r, g, b, a] = context.getImageData(column, row, 1, 1).data;
    const color = "#" + [r, g, b].map((channel) => channel.toString(16).padStart(2, "0")).join("");
    const label = rasters[metric].find((item) => item.color === color)?.label;
    return a && label ? label + (metric === "elevation" ? " m" : "") : "";
  };
}
