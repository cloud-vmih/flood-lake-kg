import { useEffect, useState } from "react";

import { listReplays, loadReplay, type ReplayRun, type ReplayTimeline } from "../../api/client";

export function useReplay(scope: string, chosen: string, active: boolean, publicRead = false) {
  const key = JSON.stringify([scope, chosen, publicRead]);
  const [state, setState] = useState<{
    key: string; runs: ReplayRun[]; timeline: ReplayTimeline | null; error?: string;
  } | null>(null);
  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    const signal = controller.signal;
    async function fetchTimeline() {
      try {
        const { runs } = await listReplays(scope, signal, publicRead);
        const runId = chosen || runs[0]?.replay_run_id;
        const timeline = runId ? await loadReplay(runId, signal, publicRead) : null;
        if (timeline && timeline.run.spatial_scope_id !== scope) {
          throw new Error("Replay không thuộc phạm vi đang xem.");
        }
        if (!signal.aborted) setState({ key, runs, timeline });
      } catch (error) {
        if (!signal.aborted) setState({
          key, runs: [], timeline: null,
          error: error instanceof Error ? error.message : "Chưa mở được timeline.",
        });
      }
    }
    void fetchTimeline();
    return () => controller.abort();
  }, [scope, key, chosen, active, publicRead]);

  const current = active && state?.key === key ? state : null;
  return {
    runs: current?.runs ?? [], timeline: current?.timeline ?? null,
    error: current?.error, loading: active && current === null,
  };
}
