import { useEffect, useState } from "react";
import type { FeatureCollection, Point } from "geojson";
import { assertTarget, get, type ReleaseTarget } from "../../api/client";

export type AreaRow = { admin_id: string; name: string | null; basin_ids: string[]; priority_basin_ids?: string[] | null;
  monitor_basin_ids?: string[] | null; priority_count: number; monitor_count: number;
  not_flagged_count?: number; unknown_count: number };
export type AccessibilityRow = { destination_group: string; vehicle_profile_id: string; access_status: string;
  settlement_count: number; compared_eta_count?: number; median_delta_travel_time_s?: number | null };
type AccessPoint = { access_point_id: string; name?: string; destination_group: string; vehicle_profile_id: string;
  access_status: string; lon: number; lat: number };
type Briefing = ReleaseTarget & { rows: AreaRow[]; admin_snapshot?: string; admin_is_release_pinned?: boolean };
type Accessibility = ReleaseTarget & { rows: AccessibilityRow[]; points?: AccessPoint[]; map_truncated?: boolean };

export const accessLabels: Record<string, string> = {
  REACHABLE: "Còn tiếp cận", DETOUR: "Cần đi vòng", POTENTIAL_LOSS_OF_ACCESS: "Có thể mất tiếp cận",
  BASELINE_DISCONNECTED: "Mạng nền đã thiếu kết nối", UNKNOWN_SCOPE: "Chưa đủ căn cứ",
};
export const accessColors: Record<string, string> = {
  REACHABLE: "#48b4a3",
  DETOUR: "#ffbf65", POTENTIAL_LOSS_OF_ACCESS: "#ff6f68", BASELINE_DISCONNECTED: "#8899b0", UNKNOWN_SCOPE: "#b49cda",
};

export function useOfficerRelease(target: ReleaseTarget | null, enabled: boolean) {
  const release_id = target?.release_id;
  const target_time = target?.target_time;
  const key = enabled && release_id && target_time ? release_id + "/" + target_time : "";
  const [result, setResult] = useState<{ key: string; briefing?: Briefing; accessibility?: Accessibility; failed: boolean }>();
  useEffect(() => {
    if (!key || !release_id || !target_time) return;
    const controller = new AbortController();
    const request = { release_id, target_time };
    const checked = <T extends ReleaseTarget>(data: T) => { assertTarget(request, data); return data; };
    Promise.allSettled([
      get<Briefing>("officer/briefing", request, controller.signal).then(checked),
      get<Accessibility>("officer/accessibility", request, controller.signal).then(checked),
    ]).then(([briefing, accessibility]) => {
      if (!controller.signal.aborted) setResult({ key,
        briefing: briefing.status === "fulfilled" ? briefing.value : undefined,
        accessibility: accessibility.status === "fulfilled" ? accessibility.value : undefined,
        failed: briefing.status === "rejected" || accessibility.status === "rejected",
      });
    });
    return () => controller.abort();
  }, [key, release_id, target_time]);
  const data = key && result?.key === key ? result : undefined;
  const csv = key && new URLSearchParams({ release_id: release_id!, target_time: target_time! });
  return { data, loading: Boolean(key && !data), download: csv ? `/api/v1/officer/briefing.csv?${csv}` : "" };
}

export function accessibilityMap(points: AccessPoint[], group: string, profile: string): FeatureCollection<Point> {
  return { type: "FeatureCollection", features: points.filter(point => point.destination_group === group &&
    point.vehicle_profile_id === profile && Number.isFinite(point.lon) && Number.isFinite(point.lat)).map(point => ({
    type: "Feature", id: point.access_point_id, geometry: { type: "Point", coordinates: [point.lon, point.lat] },
    properties: { name: point.name || "Điểm dân cư", status: accessLabels[point.access_status] ?? point.access_status,
      color: accessColors[point.access_status] ?? "#8899b0" },
  })) };
}
