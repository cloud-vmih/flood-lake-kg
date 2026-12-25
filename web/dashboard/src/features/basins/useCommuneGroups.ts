import { useEffect, useState } from "react";
import { get, type BasinGeometry } from "../../api/client";

export interface CommuneGroup {
  admin_id: string;
  name: string | null;
  basin_ids: string[];
}

interface CommuneMembership {
  status: "OK" | "NO_DATA";
  scope_id: string;
  basin_version?: string;
  basin_snapshot_id?: string;
  admin_snapshot_id?: string;
  admin_is_release_pinned?: boolean;
  rows: CommuneGroup[];
}

export function useCommuneGroups(scope: string, version: string | undefined, release: string, publicRead: boolean) {
  const key = JSON.stringify([scope, version, release, publicRead]);
  const [result, set] = useState<{ key: string; data?: CommuneMembership }>();
  useEffect(() => {
    if (!version) return;
    const controller = new AbortController();
    const path = publicRead ? "public/basins/communes" : "map/layers/basins/communes";
    const params = { scope_id: scope, ...(release ? { reference_release_id: release } : {}) };
    get<CommuneMembership>(path, params, controller.signal).then(data => {
      if (!controller.signal.aborted) set({ key, data });
    }).catch(() => {
      if (!controller.signal.aborted) set({ key });
    });
    return () => controller.abort();
  }, [key, scope, version, release, publicRead]);
  if (!version) return { data: undefined, loading: false };
  if (result?.key !== key) return { data: undefined, loading: true };
  const data = result.data;
  return {
    data: data?.status === "OK" && data.scope_id === scope && data.basin_version === version ? data : undefined,
    loading: false,
  };
}

export function filterBasinGeometry<T extends BasinGeometry>(geometry: T, ids: ReadonlySet<string> | undefined): T;
export function filterBasinGeometry<T extends BasinGeometry>(geometry: T | null, ids: ReadonlySet<string> | undefined): T | null;
export function filterBasinGeometry<T extends BasinGeometry>(geometry: T | null, ids: ReadonlySet<string> | undefined) {
  return geometry && ids ? { ...geometry, features: geometry.features.filter(f => ids.has(f.properties.basin_id)) } : geometry;
}
