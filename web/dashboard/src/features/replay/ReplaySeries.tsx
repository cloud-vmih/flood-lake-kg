import { lazy, Suspense, useEffect, useState } from "react";

import { loadReplayBasin, type ReplayBasinSeries } from "../../api/client";

const ReplayChart = lazy(() => import("./ReplayChart"));
const signals = [
  { id: "rainfall_mm", label: "Mưa tích lũy", color: "#56cef0" },
  { id: "excess_rainfall_mm", label: "Mưa dư SCS–CN", color: "#e4b56d" },
  { id: "runoff_mm", label: "Runoff bề mặt", color: "#75ca9a" },
] as const;
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });
const hour = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

export function ReplaySeries({ runId, basin, hours, selected, onSelect, localTime }: {
  runId: string;
  basin: string;
  hours: number;
  selected: number;
  onSelect: (index: number) => void;
  localTime: (stamp: string) => string;
}) {
  const key = runId + "/" + basin;
  const [state, setState] = useState<{ key: string; data?: ReplayBasinSeries; error?: string } | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    loadReplayBasin(runId, basin, controller.signal)
      .then((data) => {
        if (!controller.signal.aborted) setState({ key, data });
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setState({ key, error: error instanceof Error ? error.message : "Chưa đọc được chuỗi hồi cứu." });
        }
      });
    return () => controller.abort();
  }, [key, basin, runId]);

  const current = state?.key === key ? state : null;
  const samples = current?.data?.slots.map((slot) => ({
    slot, metric: slot.windows.find((value) => value.window_hours === hours),
  })) ?? [];
  const focus = samples.find(({ slot }) => slot.slot_index === selected);
  return <section className="replay-series" aria-label="Biểu đồ diễn biến hồi cứu">
    <h2>Diễn biến tại lưu vực {basin}</h2>
    <p className="muted">Cửa sổ {hours} giờ · Kết quả theo từng mốc replay · mm</p>
    {!current && <p role="status">Đang tải biểu đồ…</p>}
    {current?.error && <p className="error" role="alert">{current.error}</p>}
    {current?.data && <>
      <div className="series-legend">
        {signals.map(({ id, color, label }) => <span key={id}>
          <i aria-hidden="true" style={{ backgroundColor: color }} />{label}
        </span>)}
      </div>
      <Suspense fallback={<p role="status">Đang tải biểu đồ…</p>}>
        <ReplayChart times={samples.map(({ slot }) => slot.slot_time)} selected={selected}
          onSelect={(position) => onSelect(samples[position].slot.slot_index)}
          readings={signals.map(({ id, label, color }) => ({
            name: label, color, values: samples.map(({ metric }) => metric?.[id] ?? null),
          }))} />
      </Suspense>
      <div className="series-plot">
        {samples.map(({ slot, metric }) => <button
          key={slot.slot_index} type="button" aria-pressed={slot.slot_index === selected}
          aria-label={localTime(slot.slot_time) + (metric ? "" : " · Thiếu đánh giá " + hours + " giờ")}
          onClick={() => onSelect(slot.slot_index)}
        >
          <span>{hour.format(new Date(slot.slot_time))}{!metric && " · —"}</span>
        </button>)}
      </div>
      {focus && (focus.metric
        ? <p className="series-values">
          <strong>{localTime(focus.slot.slot_time)}</strong>
          {signals.map(({ id, label }) => <span key={id}>
            {label}{" "}{focus.metric?.[id] == null ? "Thiếu dữ liệu" : number.format(focus.metric[id]!) + " mm"}
          </span>)}
        </p>
        : <p className="muted" role="status">
          {focus.slot.release_id ? "Mốc này không có đánh giá cho cửa sổ đã chọn."
            : "Mốc này chưa có release hồi cứu."}
        </p>)}
    </>}
  </section>;
}
