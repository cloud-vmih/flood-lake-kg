import { useEffect, useState } from "react";
import type { BasinDetail, BasinProperties } from "../../api/client";

export interface LiveImpactPreview {
  result_stage: "PROVISIONAL";
  scope_id: string;
  target_time: string;
  revision: string;
  graph_version: string;
  basin_version: string;
  assessment_set_id: string;
  preview_id: string;
  expires_at: string;
  priorities: Record<string, Pick<BasinProperties, "priority_level" | "data_status">>;
  basins: Record<string, BasinDetail["impact"]>;
}

export function useLiveImpact(scope: string, active: boolean, revision: string | null | undefined, now: number) {
  const [preview, setPreview] = useState<LiveImpactPreview>();
  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    let timer: number;
    async function read() {
      try {
        const query = new URLSearchParams({ scope_id: scope });
        const response = await fetch("/api/v1/live/impact?" + query, { signal: controller.signal });
        const data: LiveImpactPreview | undefined = response.ok ? await response.json() : undefined;
        if (!controller.signal.aborted) setPreview(
          data?.result_stage === "PROVISIONAL" && data.scope_id === scope &&
          data.preview_id === "live-preview-" + data.revision && Date.parse(data.expires_at) > Date.now()
            ? data : undefined,
        );
      } catch {
        if (!controller.signal.aborted) setPreview(undefined);
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(read, 15_000);
      }
    }
    void read();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [active, scope, revision]);

  return active && preview?.scope_id === scope && (!revision || preview.revision === revision)
    && Date.parse(preview.expires_at) > now ? preview : undefined;
}
