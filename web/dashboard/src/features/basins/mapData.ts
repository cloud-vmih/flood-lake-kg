import { useEffect, useState, useMemo } from "react";
import type { FeatureCollection, Geometry, Position } from "geojson";
import { get, type BasinGeometry } from "../../api/client";
import type { Metric } from "./Overview";
import rasters from "./rasters.json";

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
  pdir_now: "PDIR-Now",
  ifs_precip: "Dự báo IFS",
  gfs_surface: "Dự báo GFS",
  era5_land: "ERA5-Land · 0–7 cm",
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
) {
  const params: Record<string, string> = { scope_id };
  let path = "";
  if (metric === "soil_moisture" && (live || clock)) {
    path = "map/layers/moisture";
    if (!live && clock) params.target_time = clock;
  } else if (live && (metric === "rainfall_mm" || metric === "runoff_mm")) {
    path = "live/grid/map";
    params.source = metric === "runoff_mm" ? "gfs_surface" : source;
    if (["gfs_surface", "ifs_precip"].includes(params.source) && forecastTime) params.target_time = forecastTime;
  }
  const response = useLayer<Surface>(
    active ? path : "",
    params,
    live ? (metric === "soil_moisture" ? 600000 : 30000) : 0,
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
  const mapped = useMemo(() => {
    if (!geometry || !path) return geometry;
    return {
      ...geometry,
      features: geometry.features.map((f) => ({
        ...f,
        properties: { ...f.properties, [metric]: surface?.values?.[f.properties.basin_id] ?? null },
      })),
    };
  }, [geometry, path, surface, metric]);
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
    message: expired ? "Bản tạm đã hết hạn" : !path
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
