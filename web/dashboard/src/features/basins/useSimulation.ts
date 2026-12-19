import { createContext, useEffect, useRef, useState } from "react";

export const SimulationNotice = createContext("");

type Signal = { value_mm: number | null; threshold_mm: number; exceeds: boolean | null };

export interface Reading {
  cn_ii: number | null;
  reasons?: string[];
  rainfall: Record<string, Signal>;
  excess: Signal;
  rainfall_excess_policy: { priority_level: string | null; policy_data_status: string };
  upstream: (Signal & { basin_id: string; window_end: string; window_hours: number })[];
}

export interface Frame {
  simulation_id: string;
  sequence: number;
  revision: string;
  target_time: string;
  graph_version: string | null;
  received_at?: string;
  published_at?: string;
  basin_version?: string;
  scope_id?: string;
  basins: Record<string, Reading>;
  preview?: {
    status: "PROVISIONAL";
    simulation_id: string;
    sequence: number;
    revision: string;
    target_time: string;
    graph_version: string;
    basins: Record<string, {
      impact_status: string;
      population_estimate: number | null;
      population_coverage_ratio: number | null;
      facility_count: number | null;
      crossing_count: number | null;
      road_length_m: number | null;
      coverage_summary: Record<string, string>;
    }>;
  };
}

export interface Scenario {
  start: string;
  source: "synthetic" | "pdir_copy";
  hours: number;
  seconds_per_hour: number;
  rainfall_mm: Record<string, number[]>;
  dry_background: boolean;
  impact_steps: number[];
}

export interface Session {
  simulation_id: string;
  source: Scenario["source"];
  status: "ready" | "running" | "paused" | "completed" | "failed" | "stopped";
  start: string;
  hours: number;
  sequence: number;
  impact_steps?: number[];
  basin_version?: string;
  cn_ii?: Record<string, number | null>;
  thresholds?: {
    rain_1h_mm: number;
    rain_3h_mm: number;
    rain_6h_mm: number;
    excess_3h_mm: number;
    initial_abstraction_ratio: number;
    dry_gap_hours: number;
  };
  frame: Frame | null;
  impacts: Record<string, { status: string; revision?: string; release_id?: string; preview_ready?: boolean }>;
  error?: string;
}

type Command = "start" | "pause" | "resume" | "step" | "stop" | "request_impact";
const url = "/api/v1/simulations";
const validId = /^sim-[A-Za-z0-9-]{1,64}$/;

async function read<T>(path: string, signal: AbortSignal, write?: { token: string; body: object }): Promise<T> {
  const response = await fetch(url + path, {
    signal,
    cache: "no-store",
    ...(write && {
      method: "POST",
      headers: { Authorization: "Bearer " + write.token.trim(), "Content-Type": "application/json" },
      body: JSON.stringify({ ...write.body, request_id: crypto.randomUUID() }),
    }),
  });
  if (response.status === 403) throw new Error("Mã điều khiển không hợp lệ.");
  if (response.status === 404) throw new Error("Không tìm thấy phiên hoặc mốc đã hết hạn.");
  if (response.status === 422) throw new Error("Kiểm tra giờ, lưu vực và lượng mưa.");
  if (!response.ok) throw new Error("Chưa thực hiện được yêu cầu mô phỏng.");
  return response.json();
}

function validate(state: Session, id?: string) {
  if (!validId.test(state.simulation_id) || (id && state.simulation_id !== id))
    throw new Error("Máy chủ trả về phiên khác.");
  return state;
}

function message(error: unknown) {
  return error instanceof Error ? error.message : "Không kết nối được với phiên mô phỏng.";
}

export function useSimulation() {
  const [session, setSession] = useState<Session>();
  const [token, setToken] = useState("");
  const [error, setError] = useState("");
  const [offline, setOffline] = useState("");
  const [busy, setBusy] = useState(false);
  const [pinned, setPinned] = useState(0);
  const [saved, setSaved] = useState(false);
  const [previous, setPrevious] = useState<Frame>();
  const pending = useRef<AbortController | null>(null);
  const id = session?.simulation_id;
  const sequence = pinned || session?.sequence || 0;
  const historical = !!session && sequence !== session.sequence;
  const frame = historical ? previous : session?.frame;

  useEffect(() => () => pending.current?.abort(), []);
  useEffect(() => {
    if (!id || busy) return;
    const events = new EventSource(url + "/" + id + "/events");
    let controller: AbortController | undefined;
    let refreshAgain = false;
    async function refresh() {
      if (controller) {
        refreshAgain = true;
        return;
      }
      controller = new AbortController();
      const { signal } = controller;
      try {
        const state = validate(await read<Session>("/" + id, signal), id);
        const prior = pinned && pinned !== state.sequence
          ? await read<Frame>("/" + id + "/frames/" + pinned, signal) : undefined;
        if (signal.aborted || pending.current) return;
        setSession(state);
        setPrevious(prior);
        setOffline("");
      } catch (e) {
        if (!signal.aborted) setOffline(message(e));
      } finally {
        controller = undefined;
        if (refreshAgain && !signal.aborted) {
          refreshAgain = false;
          void refresh();
        }
      }
    }
    events.addEventListener("message", refresh);
    events.addEventListener("open", refresh);
    const timer = window.setInterval(refresh, 5000);
    void refresh();
    return () => {
      window.clearInterval(timer);
      events.removeEventListener("message", refresh);
      events.removeEventListener("open", refresh);
      events.close();
      controller?.abort();
    };
  }, [id, busy, pinned]);

  async function submit(openId?: string, body?: Scenario | { command: Command; sequence?: number }) {
    if (pending.current || (openId && !validId.test(openId))) return;
    const controller = new AbortController();
    pending.current = controller;
    setBusy(true);
    setError("");
    try {
      const path = openId ? "/" + openId + (body ? "/commands" : "") : "";
      const state = validate(await read<Session>(path, controller.signal, body && { token, body }), openId);
      if (controller.signal.aborted) return;
      if (!id) setSaved(!body);
      if (!body || !("command" in body)) setPinned(0);
      setOffline("");
      setSession(state);
    } catch (e) {
      if (!controller.signal.aborted) setError(message(e));
    } finally {
      pending.current = null;
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  const matching = frame && session && frame.simulation_id === id && frame.sequence === sequence &&
    frame.revision && Date.parse(frame.target_time) === Date.parse(session.start) + (sequence - 1) * 3600000;
  return {
    session, frame: matching ? frame : null, sequence, pinned, setPinned, saved, busy, token, setToken, offline,
    error: error || session?.error || (frame && !matching && !historical ? "Sai phiên hoặc mốc mô phỏng." : ""),
    open: (id: string) => submit(id),
    create: (spec: Scenario) => submit(undefined, spec),
    command: (command: Command) => submit(id, { command, sequence: command === "request_impact" ? sequence : undefined }),
  };
}
