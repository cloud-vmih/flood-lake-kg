import { useState } from "react";
import type { RunMode } from "../api/client";
import type { Audience, DashboardIdentity } from "./identity";

type Panel = "basin" | "routing" | "impact" | "briefing" | "weather";
type Workspace = "overview" | "map" | "events" | "sonla" | "methods" | "resident" | "dataops";

function initialNavigation(access: DashboardIdentity) {
  const params = new URLSearchParams(window.location.search);
  const [page, recordId] = window.location.pathname.split("/").filter(Boolean);
  const officerPage = page === "dieu-phoi" || page === "routing" && params.get("workspace") === "officer";
  const requested: Audience = page === "tra-cuu" ? "resident" : officerPage ? "officer" : "analyst";
  const authorized = requested === "resident" || access.roles.includes(requested);
  const audience = authorized ? requested : "resident";
  const pinnedRelease = params.get("release") || "";
  const replayId = page === "replay" ? recordId ?? "" : params.get("replay") || "";
  const historyTime = Date.parse(params.get("history") || "");
  const historyAt = Number.isFinite(historyTime) && historyTime <= Date.now()
    ? new Date(Math.floor(historyTime / 3_600_000) * 3_600_000).toISOString() : "";
  const hasReleaseContext = params.has("release") || params.has("replay");
  const defaultLive = (page === "tra-cuu" || page === "dieu-phoi") && !params.has("mode");
  const live = params.get("mode") === "live" || (!hasReleaseContext && (!authorized || defaultLive));
  const panel: Panel = page === "routing" ? "routing"
    : page === "impact" ? "impact" : page === "dieu-phoi" ? "briefing" : "basin";
  const dataops = page === "dataops" && (access.local_preview || access.permissions.includes("dataops.read"));
  const workspace: Workspace = audience === "resident"
    ? page === "events" || page === "sonla" ? page : "resident"
    : page === "dataops" ? dataops ? "dataops" : "overview"
    : page === "events" || page === "sonla" || page === "methods" ? page : page ? "map" : "overview";

  return {
    params, page, requested, authorized, audience, pinnedRelease, replayId, panel, workspace, historyAt,
    mode: live ? "operational" as const : "retrospective" as const,
    target: params.get("target") || "",
    selected: page === "basins" && /^\d+$/.test(recordId ?? "") ? recordId : "",
    eventId: page === "events" ? recordId ?? "" : "",
  };
}

export function useDashboardNavigation(access: DashboardIdentity) {
  const [initial] = useState(() => initialNavigation(access));
  const [audience, setAudience] = useState<Audience>(initial.audience);
  const [mode, setMode] = useState<RunMode>(initial.mode);
  const [panel, setPanel] = useState<Panel>(initial.panel);
  const [workspace, setWorkspace] = useState<Workspace>(initial.workspace);
  const [pinnedRelease, setPinnedRelease] = useState(initial.pinnedRelease);
  const [slot, setSlot] = useState(initial.target);
  const [historyAt, setHistoryAt] = useState(initial.historyAt);
  const [selected, select] = useState(initial.selected);
  const [replayId, setReplayId] = useState(initial.replayId);
  const [eventId, setEventId] = useState(initial.eventId);
  const [slotIndex, setSlotIndex] = useState<number | null>(null);

  function selectReplay(id: string) {
    setReplayId(id);
    setSlotIndex(null);
  }

  function changeRunMode(next: RunMode, currentReplay?: { release_id: string; target_time: string }) {
    if (next === mode) return;
    if (currentReplay) {
      setPinnedRelease(currentReplay.release_id);
      setSlot(currentReplay.target_time);
    }
    if (next === "operational") {
      setSlotIndex(null);
      setHistoryAt("");
    }
    setMode(next);
  }

  return {
    page: initial.page, params: initial.params, requested: initial.requested, authorized: initial.authorized,
    audience, setAudience, mode, changeRunMode, panel, setPanel, workspace, setWorkspace,
    pinnedRelease, setPinnedRelease, slot, setSlot, historyAt, setHistoryAt, selected, select,
    replayId, selectReplay, eventId, setEventId, slotIndex, setSlotIndex,
  };
}
