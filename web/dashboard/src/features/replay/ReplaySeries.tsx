import { ChartNoAxesCombined, Maximize2, X } from "lucide-react";
import { lazy, Suspense, useEffect, useMemo, useRef, useState } from "react";

import { loadReplayBasin, type ReplayBasinSeries } from "../../api/client";
import "./series.css";

const ReplayChart = lazy(() => import("./ReplayChart"));
type Metric = ReplayBasinSeries["slots"][number]["windows"][number];
type Signal = {
  name: string;
  color: string;
  type: "line" | "bar";
  dashed?: boolean;
  value: (row: Metric) => number | null | undefined;
};
const views: { label: string; unit: string; signals: Signal[] }[] = [
  {
    label: "Mưa và dòng chảy",
    unit: "mm",
    signals: [
      { name: "Mưa tích lũy", color: "#42c6fc", type: "bar", value: (row) => row.rainfall_mm },
      { name: "Mưa dư SCS–CN", color: "#f4b460", type: "line", value: (row) => row.excess_rainfall_mm },
      { name: "Runoff bề mặt", color: "#4bdfbb", type: "line", value: (row) => row.runoff_mm },
      {
        name: "Ngưỡng mưa dư",
        color: "#f4b460",
        type: "line",
        dashed: true,
        value: (row) => row.thresholds_mm?.excess_rainfall_mm,
      },
      {
        name: "Ngưỡng runoff",
        color: "#4bdfbb",
        type: "line",
        dashed: true,
        value: (row) => row.thresholds_mm?.runoff_mm,
      },
    ],
  },
  {
    label: "Độ ẩm đất",
    unit: "m³/m³",
    signals: [
      { name: "Độ ẩm đầu đợt", color: "#4bdfbb", type: "line", value: (row) => row.soil_moisture_at_event_start },
    ],
  },
  {
    label: "Curve Number",
    unit: "",
    signals: [
      { name: "CN chọn", color: "#42c6fc", type: "line", value: (row) => row.cn_selected },
      { name: "CN nền", color: "#c5acf9", type: "line", dashed: true, value: (row) => row.cn_base },
    ],
  },
];
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });
const hour = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});

export function ReplaySeries({
  runId,
  basin,
  hours,
  selected,
  onSelect,
  localTime,
}: {
  runId: string;
  basin: string;
  hours: number;
  selected: number;
  onSelect: (index: number) => void;
  localTime: (stamp: string) => string;
}) {
  const key = runId + "/" + basin;
  const [state, setState] = useState<{ key: string; data?: ReplayBasinSeries; error?: string } | null>(null);
  const [mode, setMode] = useState(0);
  const dialog = useRef<HTMLDialogElement>(null);
  const [expanded, setExpanded] = useState(false);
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
  const view = views[mode];
  const samples = useMemo(
    () =>
      current?.data?.slots.map((slot) => ({
        slot,
        metric: slot.windows.find((value) => value.window_hours === hours),
      })) ?? [],
    [current, hours],
  );
  const times = useMemo(() => samples.map(({ slot }) => slot.slot_time), [samples]);
  const readings = useMemo(
    () =>
      view.signals.map(({ value, ...signal }) => ({
        ...signal,
        values: samples.map(({ metric }) => (metric ? (value(metric) ?? null) : null)),
      })),
    [samples, view],
  );
  const index = samples.findIndex(({ slot }) => slot.slot_index === selected);
  const focus = samples[index];
  const strip = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (expanded) dialog.current?.showModal();
    const row = strip.current;
    const button = row?.querySelector<HTMLButtonElement>('[aria-pressed="true"]');
    if (row && button) row.scrollLeft = button.offsetLeft - (row.clientWidth - button.offsetWidth) / 2;
  }, [expanded, index, samples]);

  const content = (
    <>
      <div className="plot-header">
        <ChartNoAxesCombined size={18} aria-hidden />
        <h2>{expanded ? "Diễn biến tại lưu vực " + basin : "Diễn biến hồi cứu"}</h2>
        <button
          type="button"
          aria-label={expanded ? "Đóng biểu đồ" : "Phóng to biểu đồ"}
          onClick={() => (expanded ? dialog.current?.close() : setExpanded(true))}
        >
          {expanded ? <X size={17} /> : <Maximize2 size={16} />}
        </button>
      </div>
      <p className="muted">Gold · Cửa sổ {hours} giờ · Giờ Việt Nam</p>
      <div className="plot-switch" role="group" aria-label="Chỉ số biểu đồ">
        {views.map(({ label }, i) => (
          <button
            key={label}
            type="button"
            aria-label={label}
            aria-pressed={mode === i}
            onClick={() => setMode(i)}
          >
            {!expanded && i === 2 ? "CN" : label}
          </button>
        ))}
      </div>
      <Suspense fallback={<p role="status">Đang tải biểu đồ…</p>}>
        <ReplayChart
          times={times}
          selected={index}
          unit={view.unit}
          onSelect={(position) => onSelect(samples[position].slot.slot_index)}
          readings={readings}
        />
      </Suspense>
      <div className="plot-slots" ref={strip}>
        {samples.map(({ slot, metric }) => (
          <button
            key={slot.slot_index}
            type="button"
            aria-pressed={slot.slot_index === selected}
            title={localTime(slot.slot_time)}
            aria-label={localTime(slot.slot_time) + (metric ? "" : " · Thiếu đánh giá " + hours + " giờ")}
            onClick={() => onSelect(slot.slot_index)}
          >
            {hour.format(new Date(slot.slot_time))}
            {!metric && " · —"}
          </button>
        ))}
      </div>
      {focus && <strong className="plot-time">{localTime(focus.slot.slot_time)}</strong>}
      {focus?.metric ? (
        <div className="plot-values">
          {readings.map(({ name, color, values, dashed }) => (
            <span key={name}>
              <i aria-hidden style={{ borderColor: color, borderStyle: dashed ? "dashed" : "solid" }} />
              {name}{" "}
              <b>
                {values[index] == null
                  ? "Thiếu dữ liệu"
                  : number.format(values[index]) + (view.unit && " " + view.unit)}
              </b>
            </span>
          ))}
        </div>
      ) : (
        <p className="muted" role="status">
          {focus?.slot.release_id
            ? "Mốc này không có đánh giá cho cửa sổ đã chọn."
            : "Mốc này chưa có release hồi cứu."}
        </p>
      )}
    </>
  );
  return (
    <section className="replay-series" aria-label="Biểu đồ diễn biến hồi cứu">
      {!current && <p role="status">Đang tải biểu đồ…</p>}
      {current?.error && (
        <p className="error" role="alert">
          {current.error}
        </p>
      )}
      {current?.data &&
        (expanded ? (
          <dialog
            className="plot-modal"
            aria-label="Diễn biến hồi cứu"
            ref={dialog}
            onClose={() => setExpanded(false)}
          >
            {content}
          </dialog>
        ) : (
          content
        ))}
    </section>
  );
}
