import { useEffect, useState, useMemo } from "react";
import type { FeatureCollection, Geometry, Position } from "geojson";
import { get, type BasinGeometry } from "../../api/client";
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
}

export function useTrialMap(geometry: BasinGeometry | null, version: string | undefined, scope_id: string,
                            active: boolean, revision: string, demoTarget: string) {
  const params: Record<string, string> = { scope_id };
  if (demoTarget) params.demo_target = demoTarget;
  const response = useLayer<TrialSurface>(active ? "live/threshold-map" : "", params, demoTarget ? 0 : 30000, revision);
  const result = response?.data;
  const mismatch = result?.basin_version && result.basin_version !== version;
  const counts = {} as Partial<Record<TrialLevel, number>>;
  const mapped = geometry && {
    ...geometry,
    features: geometry.features.map((feature) => {
      const level: TrialLevel = mismatch ? "NO_DATA" : result?.status === "OUT_OF_SEASON" ? "OUT_OF_SEASON"
        : result?.levels?.[feature.properties.basin_id] ?? "NO_DATA";
      counts[level] = (counts[level] ?? 0) + 1;
      return { ...feature, properties: { ...feature.properties, trial_level: level } };
    }),
  };
  const message = mismatch ? "Khác phiên bản lưu vực"
    : response?.error || result?.status === "UNAVAILABLE" ? "Không tải được đánh giá thử nghiệm"
    : !response ? "Đang tải đánh giá…"
    : result?.status === "DISABLED" ? "Chưa bật ngưỡng thử nghiệm"
    : result?.status === "OUTSIDE_SCOPE" ? "Ngoài phạm vi Sơn La"
    : result?.status === "OUT_OF_SEASON" ? "Chưa có ngưỡng áp dụng cho tháng hiện tại"
    : result?.status === "NO_DATA" ? "Chưa có kết quả đánh giá ở mốc này" : "";
  return { mapped, counts, result, message };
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
};
interface Surface {
  basin_version?: string;
  source?: string;
  expires_at?: string | null;
  window_start?: string;
  window_end?: string;
  status?: string;
  model_run_time?: string;
  values: Record<string, number | null>;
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

export function useFacilities(scope_id: string, release: string, active: boolean) {
  const params: Record<string, string> = { scope_id };
  if (release) params.reference_release_id = release;
  return useLayer<Facilities>(active ? "map/layers/facilities" : "", params);
}

export function isRaster(metric: Metric): metric is "landcover" | "elevation" {
  return metric === "landcover" || metric === "elevation";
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
) {
  const params: Record<string, string> = { scope_id };
  let path = "";
  if (metric === "soil_moisture" && (live || clock)) {
    path = "map/layers/moisture";
    if (clock) params.target_time = clock;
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

export function rasterSampler(metric: "landcover" | "elevation") {
  const image = new Image();
  const canvas = document.createElement("canvas");
  const context = canvas.getContext("2d", { willReadFrequently: true });
  image.onload = () => {
    canvas.width = image.width;
    canvas.height = image.height;
    context?.drawImage(image, 0, 0);
  };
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
