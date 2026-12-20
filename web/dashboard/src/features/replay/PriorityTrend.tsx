import { useEffect, useState } from "react";
import { get, type Priority, type ReplaySlot } from "../../api/client";
import { levels } from "../basins/priority";

type Slot = Pick<ReplaySlot, "slot_index" | "slot_time" | "data_status"> & {
  counts: Record<Priority, number> | null;
  previous_levels?: Record<string, Priority>;
};
const groups = Object.keys(levels) as Priority[];

export function usePriorityTrend(replayId?: string) {
  const [result, setResult] = useState<{ replayId: string; slots?: Slot[]; error?: boolean }>();
  useEffect(() => {
    if (!replayId) return;
    const controller = new AbortController();
    get<{ replay_run_id: string; slots: Slot[] }>(
      "replays/" + encodeURIComponent(replayId) + "/priority-trend", {}, controller.signal,
    ).then(result => {
      if (!controller.signal.aborted && result.replay_run_id === replayId)
        setResult({ replayId, slots: result.slots });
    }).catch(() => {
      if (!controller.signal.aborted) setResult({ replayId, error: true });
    });
    return () => controller.abort();
  }, [replayId]);
  return result?.replayId === replayId ? result : undefined;
}

export function PriorityTrend({ slots, error, index, select, localTime }: {
  slots?: Slot[];
  error?: boolean;
  index: number;
  select: (index: number) => void;
  localTime: (stamp: string) => string;
}) {
  const maxCount = Math.max(1, ...(slots ?? []).map(slot => slot.counts
    ? groups.reduce((total, key) => total + slot.counts![key], 0) : 0));
  return (
    <section className="overview-panel" aria-label="Biến động mức ưu tiên">
      <h2>Mức ưu tiên theo giờ · Toàn tỉnh</h2>
      {!slots && <p role="status">{error ? "Chưa đọc được chuỗi mức ưu tiên." : "Đang tải số đếm theo giờ…"}</p>}
      <div className="priority-trend">
        {slots?.map(slot => (
          <button key={slot.slot_index} onClick={() => select(slot.slot_index)}
            aria-pressed={slot.slot_index === index}
            title={localTime(slot.slot_time) + " · " + (slot.counts
              ? groups.map(key => levels[key].label + " " + slot.counts![key]).join(" · ") : "Thiếu dữ liệu")}>
            <span className="priority-bars">
              {slot.counts ? groups.map(key => (
                <i key={key} style={{ height: (100 * slot.counts![key] / maxCount) + "%", background: levels[key].color }} />
              )) : <small>—</small>}
            </span>
            <small>{localTime(slot.slot_time).slice(0, 5)}</small>
          </button>
        ))}
      </div>
    </section>
  );
}
