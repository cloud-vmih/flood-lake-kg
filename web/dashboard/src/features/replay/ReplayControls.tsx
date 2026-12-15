import { useEffect, useState } from "react";

import type { ReplayRun, ReplayTimeline } from "../../api/client";

export function ReplayControls({ timeline, runs, index, onIndex, onRun, loading, localTime, playReset }: {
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
  const last = timeline.slots.length - 1;
  const slot = timeline.slots[index];

  useEffect(() => setPlaying(false), [playReset]);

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

  return <section className="timeline" aria-label="Timeline phát lại">
    <div className="timeline-heading">
      <div>
        <h2>Dòng thời gian hồi cứu</h2>
        <p className="muted">{localTime(slot.slot_time)} · {
          slot.data_status === "OK" ? "Có release" : "Chưa có release cho mốc này"
        }</p>
      </div>
      {runs.length > 1 && <label className="timeline-label">Phiên hồi cứu
        <select value={timeline.run.replay_run_id} onChange={(event) => {
          setPlaying(false);
          onRun(event.target.value);
        }}>
          {runs.map((run) => <option key={run.replay_run_id} value={run.replay_run_id}>
            {localTime(run.timeline_start) + " · " + run.replay_run_id.slice(-7)}
          </option>)}
        </select>
      </label>}
    </div>
    <div className="timeline-buttons">
      <button type="button" disabled={index === 0} onClick={() => move(index - 1)}>Mốc trước</button>
      <button type="button" className="play-button" disabled={last < 1} onClick={play}>
        {playing && index < last ? "Tạm dừng" : "Phát"}
      </button>
      <button type="button" disabled={index === last} onClick={() => move(index + 1)}>Mốc sau</button>
      <label className="timeline-label">Tốc độ
        <select value={delay} onChange={(event) => setDelay(Number(event.target.value))}>
          <option value={1000}>1 giây / mốc</option>
          <option value={2000}>2 giây / mốc</option>
          <option value={4000}>4 giây / mốc</option>
        </select>
      </label>
    </div>
    <label className="timeline-position"><span>Mốc {index + 1}/{timeline.slots.length}</span>
      <input type="range" aria-label="Tua timeline" min={0} max={last}
        value={index} onChange={(event) => move(Number(event.target.value))} />
    </label>
  </section>;
}
