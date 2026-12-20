import { useEffect, useState } from "react";

type Signal = {
  value_mm: number | null;
  threshold_mm: number | null;
  exceeds: boolean | null;
};
type Decision = {
  policy_data_status: "OK" | "PARTIAL" | "NO_DATA";
  priority_level: "NOT_FLAGGED" | "MONITOR" | "PRIORITY_REVIEW" | null;
};

export type TrialSignals = {
  rainfall_excess_policy: Decision;
  rainfall: Record<"1" | "3" | "6", Signal>;
  excess: Signal;
};

export function LiveTrialSummary({ signals }: { signals: TrialSignals }) {
  return <ul>
    <DecisionRow label="Mưa PDIR‑Now + mưa dư" decision={signals.rainfall_excess_policy} />
    {(["1", "3", "6"] as const).map(hours =>
      <SignalRow key={hours} label={"P99 mưa " + hours + " giờ"} signal={signals.rainfall[hours]} />)}
    <SignalRow label="P95 mưa dư 3 giờ" signal={signals.excess} />
  </ul>;
}

type Trial =
  | { status: "DISABLED" | "OUTSIDE_SCOPE" | "OUT_OF_SEASON" | "NO_DATA" | "UNAVAILABLE" }
  | {
      status: "EXPERIMENTAL";
      publication?: "PROVISIONAL" | "SILVER" | "DEMO";
      threshold_version: string;
      target_time: string;
      available_at?: string;
      detected_at?: string | null;
      published_at?: string;
      dry_gap_hours: number;
      rainfall_excess_policy: Decision;
      rainfall: Record<"1" | "3" | "6", Signal>;
      excess: Signal;
      runoff?: Signal;
      priority_level?: Decision["priority_level"];
      policy_data_status?: Decision["policy_data_status"];
      graph_version?: string | null;
      upstream_status?: "OK" | "UNAVAILABLE";
      upstream?: Array<Signal & { basin_id: string; window_hours: number; window_end: string }>;
    };

const LEVEL = {
  NOT_FLAGGED: "Không gắn cờ",
  MONITOR: "Theo dõi",
  PRIORITY_REVIEW: "Ưu tiên rà soát",
};
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });

function DecisionRow({ label, decision }: { label: string; decision: Decision }) {
  return (
    <li>
      {label} · <strong>{decision.priority_level ? LEVEL[decision.priority_level] : "Chưa phân loại"}</strong>
      {decision.policy_data_status === "PARTIAL" && " · Thiếu tín hiệu hoặc ngưỡng"}
    </li>
  );
}

function SignalRow({ label, signal }: { label: string; signal: Signal }) {
  return (
    <li>
      {label} · {signal.value_mm === null ? "Thiếu dữ liệu" : number.format(signal.value_mm) + " mm"}
      {signal.threshold_mm === null ? " · Thiếu ngưỡng" : " / ngưỡng " + number.format(signal.threshold_mm) + " mm"}
      {signal.exceeds && <strong> · Vượt ngưỡng</strong>}
    </li>
  );
}

export function LiveThresholdTrial({
  scope,
  basin,
  localTime,
  revision,
  demoTarget,
}: {
  scope: string;
  basin: string;
  localTime: (value: string) => string;
  revision?: string | null;
  demoTarget?: string;
}) {
  const [state, setState] = useState<{ query: string; trial: Trial } | null>(null);
  const query = new URLSearchParams({ scope_id: scope, basin_id: basin });
  if (demoTarget) query.set("demo_target", demoTarget);
  const queryKey = query.toString();
  useEffect(() => {
    if (!basin) return;
    let controller: AbortController | undefined;
    async function refresh() {
      controller?.abort();
      const current = new AbortController();
      controller = current;
      try {
        const response = await fetch("/api/v1/live/threshold-trial?" + queryKey, { signal: current.signal });
        if (!response.ok) throw new Error("Trial unavailable");
        const trial = (await response.json()) as Trial;
        if (!current.signal.aborted) setState({ query: queryKey, trial });
      } catch {
        if (!current.signal.aborted) setState({ query: queryKey, trial: { status: "UNAVAILABLE" } });
      }
    }
    void refresh();
    const timer = window.setInterval(() => void refresh(), 60_000);
    return () => {
      controller?.abort();
      window.clearInterval(timer);
    };
  }, [basin, queryKey, revision]);

  const trial = basin && state?.query === queryKey ? state.trial : null;
  if (!trial || trial.status === "DISABLED" || trial.status === "OUTSIDE_SCOPE") return null;
  if (trial.status === "OUT_OF_SEASON")
    return <p className="muted">Chưa có ngưỡng áp dụng. Bộ ngưỡng PDIR‑Now thử nghiệm dành cho tháng 6–9.</p>;
  if (trial.status !== "EXPERIMENTAL")
    return <p className="muted">Chưa có kết quả ngưỡng Live thử nghiệm.</p>;

  return (
    <details className="live-threshold-trial" open>
      <summary>
        Thử nghiệm ngưỡng Live · {localTime(trial.target_time)}
        {trial.publication === "PROVISIONAL" && " · Kết quả tạm thời"}
        {trial.publication === "SILVER" && " · Đối chiếu từ Silver"}
        {trial.publication === "DEMO" && " · Mô phỏng dữ liệu lịch sử"}
      </summary>
      <ul>
        <DecisionRow label="Mưa PDIR‑Now + mưa dư" decision={trial.rainfall_excess_policy} />
        {trial.policy_data_status && <DecisionRow
          label="Policy A · Mưa dư + runoff GFS"
          decision={{ policy_data_status: trial.policy_data_status, priority_level: trial.priority_level ?? null }}
        />}
      </ul>
      <ul>
        {(["1", "3", "6"] as const).map((hours) => (
          <SignalRow key={hours} label={"P99 mưa " + hours + " giờ"} signal={trial.rainfall[hours]} />
        ))}
        <SignalRow label="P95 mưa dư 3 giờ" signal={trial.excess} />
        {trial.runoff && <SignalRow label="P95 runoff GFS 3 giờ" signal={trial.runoff} />}
      </ul>
      {(trial.publication === "PROVISIONAL" || trial.publication === "DEMO") && <>
        {trial.publication === "PROVISIONAL" && <p className="muted">
          {trial.available_at && "Nguồn khả dụng " + localTime(trial.available_at)}
          {trial.detected_at && " · Hệ thống nhận " + localTime(trial.detected_at)}
          {trial.published_at && " · Công bố " + localTime(trial.published_at)}
        </p>}
        <p><strong>Bằng chứng thượng nguồn trực tiếp</strong></p>
        {trial.upstream_status !== "OK"
          ? <p className="muted">Chưa đọc được mạng lưu vực từ đồ thị tri thức.</p>
          : trial.upstream?.length
            ? <ul>{trial.upstream.map((hit) => (
              <SignalRow
                key={hit.basin_id + hit.window_end + hit.window_hours}
                label={hit.basin_id + " · " + hit.window_hours + " giờ · " + localTime(hit.window_end)}
                signal={hit}
              />
            ))}</ul>
            : <p className="muted">Chưa ghi nhận vượt P99 ở các lưu vực thượng nguồn trực tiếp trong 3 giờ gần nhất.</p>}
      </>}
      <small className="muted">
        Phiên bản {trial.threshold_version} · Khoảng khô {trial.dry_gap_hours} giờ
        {trial.graph_version && " · Đồ thị " + trial.graph_version}
      </small>
    </details>
  );
}
