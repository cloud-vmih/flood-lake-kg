import { useEffect, useRef, useState } from "react";

export interface GridWeather {
  basin_ids: string[];
  sources: Array<{
    status: "PROVISIONAL" | "SILVER";
    source: "gsmap_now" | "pdir_now" | "gfs_surface" | "ifs_precip";
    event_id: string;
    model_run_time: string | null;
    windows: Array<{
      window_start: string;
      window_end: string;
      value_mm: number | null;
      coverage: number | null;
    }>;
  }>;
}

export function useLiveWeather(scope: string, basin: string, active: boolean, refreshRelease: () => void) {
  const [state, update] = useState<{ scope: string; basin: string; data: GridWeather } | null>(null);
  const refresh = useRef(refreshRelease);
  const seenRelease = useRef("");
  refresh.current = refreshRelease;

  useEffect(() => {
    if (!active) return;
    const query = new URLSearchParams({ scope_id: scope });
    const events = new EventSource("/api/v1/live/grid/events?" + query);
    let current: AbortController | undefined;
    let stopped = false;
    if (basin) query.set("basin_id", basin);

    async function read() {
      current?.abort();
      const controller = new AbortController();
      current = controller;
      try {
        const response = await fetch("/api/v1/live/grid?" + query, { signal: controller.signal });
        if (!response.ok) return;
        const data = await response.json() as GridWeather;
        if (!Array.isArray(data.sources) || !Array.isArray(data.basin_ids)) return;
        if (!stopped && !controller.signal.aborted) update({ scope, basin, data });
      } catch {
        // The published view remains available independently of the weather stream.
      }
    }

    events.onopen = () => void read();
    events.addEventListener("provisional.updated", () => void read());
    events.addEventListener("release.published", (event) => {
      const value = JSON.parse((event as MessageEvent<string>).data) as {
        scope_id: string; release_id: string; run_mode: string; product_view: string;
      };
      if (value.scope_id !== scope || value.run_mode !== "operational"
        || value.product_view !== "CURRENT" || value.release_id === seenRelease.current) return;
      seenRelease.current = value.release_id;
      refresh.current();
      void read();
    });
    void read();
    const timer = window.setInterval(() => void read(), 30_000);
    return () => {
      stopped = true;
      current?.abort();
      events.close();
      window.clearInterval(timer);
    };
  }, [active, scope, basin]);

  if (!active || state?.scope !== scope) return null;
  return state.basin === basin ? state.data : { basin_ids: state.data.basin_ids, sources: [] };
}
