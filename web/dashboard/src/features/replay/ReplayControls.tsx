import { Pause, Play, SkipBack, SkipForward, CalendarDays } from "lucide-react";
import { useEffect, useRef, useState } from "react";

import type { ReplayRun, ReplayTimeline } from "../../api/client";

export function ReplayControls({
  timeline,
  runs,
  index,
  onIndex,
  onRun,
  loading,
  localTime,
  playReset,
}: {
  timeline: ReplayTimeline;
  runs: ReplayRun[];
  index: number;
  onIndex: (index: number) => void;
  onRun: (id: string) => void;
  loading: boolean;
  localTime: (stamp: string) => string;
  playReset: number;
}) {
  const [playing, setPlaying] = useState(false);
  const [delay, setDelay] = useState(2000);
  const scroll = useRef<HTMLDivElement>(null);
  const last = timeline.slots.length - 1;

  useEffect(() => setPlaying(false), [playReset]);

  useEffect(() => {
    const container = scroll.current;
    if (!container) return;
    function reveal() {
      const track = container?.firstElementChild;
      const current = track?.querySelector('[aria-pressed="true"]');
      if (!container || !current) return;
      const button = current.getBoundingClientRect();
      const area = container.getBoundingClientRect();
      if (button.left < area.left || button.right > area.right)
        container.scrollLeft += (button.left + button.right - area.left - area.right) / 2;
    }
    reveal();
    const observer = new ResizeObserver(reveal);
    observer.observe(container);
    return () => observer.disconnect();
  }, [index]);

  useEffect(() => {
    if (!playing || loading || index >= last) return;
    const timer = setTimeout(() => onIndex(index + 1), delay);
    return () => clearTimeout(timer);
  }, [playing, loading, index, last, delay, onIndex]);

  function play() {
    if (playing && index < last) {
      setPlaying(false);
      return;
    }
    if (index === last) onIndex(0);
    setPlaying(true);
  }

  function move(next: number) {
    setPlaying(false);
    onIndex(next);
  }

  const step = timeline.slots.length <= 12 ? 1 : Math.ceil(timeline.slots.length / 7);
  return (
    <section className="timeline" aria-label="Timeline phát lại">
      <div className="time-session">
        <CalendarDays />
        <div>
          <span>
            Mốc {index + 1}/{last + 1}
          </span>
          <select
            aria-label="Phiên hồi cứu"
            value={timeline.run.replay_run_id}
            onChange={(e) => {
              setPlaying(false);
              onRun(e.target.value);
            }}
          >
            {(runs.length ? runs : [timeline.run]).map((run, i) => (
              <option key={run.replay_run_id} value={run.replay_run_id}>
                {localTime(run.timeline_start).slice(6)} · Phiên {i + 1}
              </option>
            ))}
          </select>
        </div>
      </div>
      <div className="timeline-buttons">
        <button aria-label="Mốc trước" disabled={index === 0} onClick={() => move(index - 1)}>
          <SkipBack />
        </button>
        <button
          className="play-button"
          aria-label={playing && index < last ? "Tạm dừng" : "Phát"}
          disabled={last < 1}
          onClick={play}
        >
          {playing && index < last ? <Pause /> : <Play />}
        </button>
        <button aria-label="Mốc sau" disabled={index === last} onClick={() => move(index + 1)}>
          <SkipForward />
        </button>
      </div>
      <div className="timeline-scroll" ref={scroll}><div className={"timeline-track" + (step === 1 && last > 7 ? " all-hours" : "")}>
        <input
          type="range"
          aria-label="Tua timeline"
          min={0}
          max={last}
          disabled={!last}
          value={index}
          onChange={(e) => move(Number(e.target.value))}
          style={{
            background: "linear-gradient(to right, var(--accent) " + (100 * index) / (last || 1) + "%, #34475d 0)",
          }}
        />
        {timeline.slots.map((item, i) => {
          const label = localTime(item.slot_time);
          const midnight = i > 0 && label.slice(0, 5) === "00:00";
          const status =
            item.data_status === "OK"
              ? "Đã công bố"
              : item.data_status === "PARTIAL"
                ? "Một phần"
                : "Thiếu dữ liệu";
          return (
            <button
              key={item.slot_time}
              title={label + " · " + status}
              aria-label={"Tới " + label + " · " + status}
              aria-pressed={i === index}
              onClick={() => move(i)}
              className={"tick " + item.data_status + (midnight ? " midnight" : "")}
              style={{ left: (100 * i) / (last || 1) + "%" }}
            >
              {step === 1 || i === index || (Math.abs(i - index) >= step && (i === last || (i % step === 0 && last - i >= step)))
                ? label.slice(0, 5)
                : ""}
              {midnight && <small>{label.slice(6, 11)}</small>}
            </button>
          );
        })}
      </div></div>
      <select aria-label="Tốc độ phát" value={delay} onChange={(e) => setDelay(Number(e.target.value))}>
        <option value={4000}>0,5×</option>
        <option value={2000}>1×</option>
        <option value={1000}>2×</option>
      </select>
    </section>
  );
}
