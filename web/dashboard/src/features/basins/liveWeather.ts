import { useEffect, useRef, useState } from "react";

export interface GridWeather {
  basin_ids: string[];
  expired?: string[];
  unavailable?: boolean;
  loading?: boolean;
  silver_unavailable?: boolean;
  assessmentRevision?: string | null;
  sources: Array<{
    status: "PROVISIONAL" | "SILVER";
    source: "gsmap_now" | "pdir_now" | "gfs_surface" | "ifs_precip" | "gsmap_standard" | "era5_rain" | "era5_runoff";
    event_id: string;
    available_at?: string | null;
    expires_at?: string | null;
    model_run_time: string | null;
    windows: Array<{
      window_start: string;
      window_end: string;
      value_mm: number | null;
      coverage: number | null;
    }>;
  }>;
}

export function useLiveWeather(
  scope: string,
  basin: string,
  active: boolean,
  refreshRelease: () => void,
  historyAt = "",
  publicRead = false,
): GridWeather | null {
  const [state, update] = useState<{ scope: string; basin: string; historyAt: string; data: GridWeather } | null>(null);
  // Re-filter at the source deadline even if the SSE connection goes quiet.
  const [, tick] = useState(0);
  const now = Date.now();
  const deadline = Math.min(
    ...(state?.data.sources ?? []).flatMap((source) => {
      if (source.status !== "PROVISIONAL" || !source.expires_at) return [];
      const expiry = Date.parse(source.expires_at);
      return expiry > now ? [expiry] : [];
    }),
  );
  useEffect(() => {
    if (!active || !Number.isFinite(deadline)) return;
    const timer = window.setTimeout(() => tick((value) => value + 1), Math.max(1, deadline - Date.now() + 1));
    return () => window.clearTimeout(timer);
  }, [active, deadline]);
  const [revision, refreshWeather] = useState(0);
  const [assessment, setAssessment] = useState<{ scope: string; revision: string | null } | null>(null);
  const refresh = useRef(refreshRelease);
  const seenRelease = useRef("");
  refresh.current = refreshRelease;

  useEffect(() => {
    if (!active || historyAt || publicRead) {
      update(null);
      return;
    }
    const query = new URLSearchParams({ scope_id: scope });
    const events = new EventSource("/api/v1/live/grid/events?" + query);
    // The first SSE snapshot can be newer than the initial GET.
    let seenWeather = "";
    events.addEventListener("provisional.updated", (event) => {
      const update = JSON.parse((event as MessageEvent<string>).data);
      if (update.scope_id !== scope || !update.revisions) return;
      const signature = JSON.stringify(Object.entries(update.revisions).sort(([a], [b]) => a.localeCompare(b)));
      if (signature === seenWeather) return;
      seenWeather = signature;
      refreshWeather((value) => value + 1);
    });
    events.addEventListener("live_assessment.updated", (event) => {
      const update = JSON.parse((event as MessageEvent<string>).data);
      if (update.scope_id === scope) {
        setAssessment((previous) =>
          previous?.scope === scope && previous.revision === update.revision
            ? previous
            : { scope, revision: update.revision });
      }
    });
    events.addEventListener("release.published", (event) => {
      const value = JSON.parse((event as MessageEvent<string>).data) as {
        scope_id: string;
        release_id: string;
        run_mode: string;
        product_view: string;
      };
      if (
        value.scope_id !== scope ||
        value.run_mode !== "operational" ||
        value.product_view !== "CURRENT" ||
        value.release_id === seenRelease.current
      )
        return;
      seenRelease.current = value.release_id;
      refresh.current();
    });
    return () => events.close();
  }, [active, scope, historyAt, publicRead]);

  useEffect(() => {
    if (!active) return;
    const query = new URLSearchParams({ scope_id: scope });
    let current: AbortController | undefined;
    let stopped = false;
    if (basin) query.set("basin_id", basin);
    if (historyAt) query.set("target_time", historyAt);

    async function read() {
      current?.abort();
      const controller = new AbortController();
      current = controller;
      try {
        const response = await fetch((publicRead ? "/api/v1/public/weather" : "/api/v1/live/grid") + (historyAt ? "/history?" : "?") + query,
                                     { signal: controller.signal });
        if (!response.ok) throw new Error("Weather unavailable");
        const data = (await response.json()) as GridWeather;
        if (!Array.isArray(data.sources) || !Array.isArray(data.basin_ids))
          throw new Error("Invalid weather response");
        if (!stopped && !controller.signal.aborted) update({ scope, basin, historyAt, data });
      } catch {
        if (!stopped && !controller.signal.aborted)
          update((previous) => ({
            scope,
            basin,
            historyAt,
            data: {
              basin_ids: previous?.scope === scope ? previous.data.basin_ids : [],
              sources: [],
              unavailable: true,
            },
          }));
      }
    }

    void read();
    const timer = historyAt ? undefined : window.setInterval(() => void read(), 30_000);
    return () => {
      stopped = true;
      current?.abort();
      window.clearInterval(timer);
    };
  }, [active, scope, basin, revision, historyAt, publicRead]);

  if (!active || state?.scope !== scope) return null;
  if (state.basin !== basin || state.historyAt !== historyAt)
    return { basin_ids: state.data.basin_ids, sources: [], loading: true };
  const expired: string[] = [];
  const sources = state.data.sources.filter((source) => {
    if (source.status !== "PROVISIONAL" || !source.expires_at || Date.parse(source.expires_at) > now) return true;
    expired.push(source.source);
    return false;
  });
  return { ...state.data, sources, expired, assessmentRevision: assessment?.scope === scope ? assessment.revision : null };
}

export const forecastHours = Array.from({ length: 12 }, (_, index) => index + 1);

export function forecastEnd(now: number, horizon: number) {
  return (Math.floor(now / 3600000) + horizon) * 3600000;
}

export function hasForecastHour(
  live: GridWeather | null,
  effectiveTime: number,
  sourceId?: "gfs_surface" | "ifs_precip",
  requireValue = true,
) {
  return live?.sources.some(source =>
    (sourceId ? source.source === sourceId : source.source === "gfs_surface" || source.source === "ifs_precip") &&
    source.windows.some(window =>
      Date.parse(window.window_end) === effectiveTime && (!requireValue || window.value_mm != null))
  ) ?? false;
}
