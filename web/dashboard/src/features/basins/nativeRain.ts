import { useEffect, useState } from "react";
import { get } from "../../api/client";

export const nativeRainSources = [
  ["gsmap_standard", "GSMaP Standard"],
  ["gsmap_now", "GSMaP NOW"],
  ["pdir_now", "PDIR-Now"],
  ["era5_land", "ERA5-Land"],
  ["ifs_openmeteo", "IFS Open-Meteo"],
] as const;

export const nativeRainColors = ["#2b5061", "#4ec7e4", "#2c82ff", "#5059f1", "#a935df", "#f97065"];

export const nativeValueKinds: Record<string, string> = {
  rate: "Cường độ mưa",
  interval_sum: "Tổng mưa trong cửa sổ",
  preceding_hour_sum: "Tổng mưa giờ trước",
  accumulation_since_00_utc: "Tích lũy từ 00 UTC theo nguồn",
};

export interface NativeRainFrame {
  scope_id: string;
  source_product: string;
  source_grid_version: string;
  window_start: string;
  window_end: string;
  available_at: string;
  unit: string;
  value_kind: string;
  quality_status: string;
  thresholds: number[];
  bounds: [number, number, number, number];
  cells_valid: number;
  cells_total: number;
  bronze_snapshot_id: string;
  grid_snapshot_id: string;
  tile_url: string;
  max_zoom: number;
}

export function useNativeRain(active: boolean, scope: string, source: string, end?: string) {
  const key = JSON.stringify([scope, source, end]);
  const [result, setResult] = useState<{ key: string; data?: NativeRainFrame; error?: string }>();
  useEffect(() => {
    if (!active) return;
    let controller = new AbortController();
    async function load() {
      controller.abort();
      controller = new AbortController();
      const signal = controller.signal;
      try {
        const data = await get<NativeRainFrame>("analysis/raster/frame", {
          scope_id: scope, source, ...(end ? { window_end: end } : {}),
        }, signal);
        if (!signal.aborted) setResult({ key, data });
      } catch (error) {
        if (!signal.aborted) setResult({ key, error: error instanceof Error ? error.message : "Chưa đọc được raster." });
      }
    }
    void load();
    const timer = window.setInterval(load, 5 * 60 * 1000);
    return () => { controller.abort(); window.clearInterval(timer); };
  }, [active, key, scope, source, end]);
  return active && result?.key === key ? result : undefined;
}
