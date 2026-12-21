import { useEffect, useRef, useState } from "react";

import {
  discover, get, getRelease, loadBasins,
  type BasinLayer, type Discovery, type Release, type ReleaseStatus, type RunMode,
} from "../api/client";

export interface PublishedView {
  release: Release;
  status: ReleaseStatus;
  layer: BasinLayer;
}

interface ViewState {
  key: string;
  view: PublishedView | null;
  phase: "loading" | "ready" | "empty" | "error";
  error?: string;
}

const LIVE_POLL_MS = 30_000;

export function usePublishedView(
  mode: RunMode, scope: string, pinnedRelease: string, slot: string, refresh: number, active = true, hours = 3,
  product = "CURRENT", history = false, publicRead = false, archivedScenario = false,
): ViewState {
  const key = JSON.stringify([mode, scope, pinnedRelease, slot, active, hours, product, history, publicRead, archivedScenario]);
  const [state, setState] = useState<ViewState>({ key, phase: "loading", view: null });
  const latestView = useRef<ViewState>(state);

  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    const signal = controller.signal;
    let timer: ReturnType<typeof setTimeout> | undefined;

    function update(next: Omit<ViewState, "key">) {
      if (signal.aborted) return;
      latestView.current = { ...next, key };
      setState(latestView.current);
    }

    async function read() {
      const prior = latestView.current.key === key ? latestView.current.view : null;
      try {
        const found = history
          ? await get<Discovery>(publicRead ? "public/history/release" : "live/history/release", { scope_id: scope, target_time: slot }, signal)
          : pinnedRelease
          ? await getRelease(pinnedRelease, signal, publicRead)
          : await discover(scope, mode, signal, product, publicRead);
        if (!found.release) {
          update({ phase: "empty", view: null });
          return;
        }
        const { release, status } = found;
        if (release.scope_id !== scope || (archivedScenario
          ? release.run_mode !== "operational" && release.run_mode !== "retrospective"
          : (!history && release.run_mode !== mode) || release.product_view !== product)) {
          throw new Error("Release không thuộc chế độ hoặc phạm vi đang chọn.");
        }
        const targets = [...release.target_times].sort((a, b) => Date.parse(a) - Date.parse(b));
        const targetTime = slot || targets.at(-1);
        if (!targetTime || !targets.some((target) => Date.parse(target) === Date.parse(targetTime))) {
          throw new Error("Không có giờ hiệu lực tương ứng trong release.");
        }
        const layer = prior?.release.release_id === release.release_id
          && Date.parse(prior.layer.target_time) === Date.parse(targetTime)
          ? prior.layer
          : await loadBasins({ release_id: release.release_id, target_time: targetTime }, signal, hours, publicRead);
        update({ phase: "ready", view: { release, status: archivedScenario ? "PUBLISHED"
          : !history && layer.status === "STALE" ? "STALE" : status, layer } });
      } catch (error) {
        const expired = prior && mode === "operational"
          && Date.now() >= Date.parse(prior.release.freshness_deadline);
        update({
          phase: "error", view: expired ? { ...prior, status: "STALE" } : prior,
          error: error instanceof Error ? error.message : "Kết nối API thất bại.",
        });
      } finally {
        if (!signal.aborted && mode === "operational" && !history) timer = setTimeout(read, LIVE_POLL_MS);
      }
    }

    void read();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [key, mode, scope, pinnedRelease, slot, refresh, active, hours, product, history, publicRead, archivedScenario]);

  if (!active) return { key, phase: "empty", view: null };
  return state.key === key ? state : { key, phase: "loading", view: null };
}
