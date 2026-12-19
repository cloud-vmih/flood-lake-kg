import { useState } from "react";
import { X } from "lucide-react";

import type { Scenario, Session, useSimulation } from "./useSimulation";

type Rain = Record<string, number[]>;
const sample = [0, 5, 30, 0, 0, 0, 0, 0, 0, 0];
const second = [0, 0, 0, 35, 0, 0, 0, 0, 0, 0];
function resize(row: number[], length: number) {
  return Array.from({ length }, (_, index) => row[index] ?? 0);
}

export function useScenario() {
  const [source, setSource] = useState<Scenario["source"]>("synthetic");
  const [rain, setRain] = useState<Rain>({});
  const [selected, select] = useState("");
  const [hours, setHours] = useState(10);
  function choose(id: string, editing: boolean) {
    select(id);
    if (editing && source === "synthetic" && id && !rain[id]) {
      const count = Object.keys(rain).length;
      setRain({ ...rain, [id]: resize(count === 0 ? sample : count === 1 ? second : [], hours) });
    }
  }
  function resizeRain(length: number) {
    setHours(length);
    setRain(Object.fromEntries(Object.entries(rain).map(([id, values]) => [id, resize(values, length)])));
  }
  function remove(id: string) {
    const next = { ...rain };
    delete next[id];
    setRain(next);
    if (id === selected) select(Object.keys(next)[0] ?? "");
  }
  return { source, setSource, rain, setRain, selected, choose, remove, hours, resizeRain };
}

export function ScenarioEditor({ draft, sim, gold }: {
  draft: ReturnType<typeof useScenario>;
  sim: ReturnType<typeof useSimulation>;
  gold: boolean;
}) {
  const { source, rain, selected, hours } = draft;
  const synthetic = source === "synthetic";
  const [saved, setSaved] = useState("");
  const [start, setStart] = useState(() => new Date(Date.now() + 7 * 3600000).toISOString().slice(0, 11) + "08:00");
  const [speed, setSpeed] = useState("10");
  const [confirmed, confirm] = useState(false);
  const [steps, setSteps] = useState<number[]>([3]);
  const row = synthetic && rain[selected];
  const ids = Object.keys(rain);
  const canCreate = !sim.busy && !!sim.token.trim() && (!synthetic || (ids.length > 0 && confirmed &&
    Object.values(rain).every(values => values.every(x => x >= 0 && Number.isFinite(x)))));
  return <>
    <form className="sim-open" onSubmit={event => { event.preventDefault(); void sim.open(saved.trim()); }}>
      <input aria-label="Mã phiên đã lưu" placeholder="Mã phiên đã lưu" value={saved}
        required pattern="sim-[a-zA-Z0-9\-]{1,64}" onChange={e => setSaved(e.target.value)} />
      <button disabled={sim.busy || !saved}>Mở phiên</button>
    </form>
    <form className="sim-fields" onSubmit={event => {
      event.preventDefault();
      if (!canCreate) return;
      void sim.create({
        start: new Date(start + "+07:00").toISOString(), hours, source, seconds_per_hour: Number(speed),
        rainfall_mm: synthetic ? rain : {}, dry_background: synthetic && confirmed,
        impact_steps: gold ? steps.filter(i => i <= hours).sort((a, b) => a - b) : [],
      });
    }}>
      <h2>Kịch bản mưa</h2>
      <label>Nguồn mưa
        <select value={source} onChange={e => {
          draft.setSource(e.target.value as Scenario["source"]);
          draft.choose("", false);
          confirm(false);
        }}>
          <option value="synthetic">Mưa tự tạo</option>
          <option value="pdir_copy">Bản sao PDIR-Now</option>
        </select>
      </label>
      <label>Giờ kết thúc đầu tiên · UTC+7
        <input type="datetime-local" value={start} step={3600} required onChange={e => setStart(e.target.value)} />
      </label>
      <div className="sim-pair">
        <label>Số giờ
          <select value={hours} onChange={e => draft.resizeRain(Number(e.target.value))}>
            {Array.from({ length: 24 }, (_, i) => <option key={i}>{i+1}</option>)}
          </select>
        </label>
        <label>Giây mỗi giờ
          <input type="number" min={1} max={600} required value={speed} onChange={e => setSpeed(e.target.value)} />
        </label>
      </div>
      {synthetic ? <>
        <p className="muted">Chọn lưu vực trên bản đồ. Hai lưu vực đầu có sẵn mẫu mưa để chỉnh sửa.</p>
        {ids.length > 0 && <div className="sim-chips">{ids.map(id =>
          <span key={id}>
            <button type="button" aria-pressed={selected === id} onClick={() => draft.choose(id, true)}>{id}</button>
            <button type="button" aria-label={"Bỏ lưu vực " + id} onClick={() => draft.remove(id)}><X size={13} /></button>
          </span>)}</div>}
        {row && <div className="sim-row">
          <strong>Mưa từng giờ · mm</strong>
          <button type="button" onClick={() => draft.setRain({ ...rain, [selected]: resize([], hours) })}>Đặt về 0</button>
        </div>}
      </> : <p className="muted">Dùng mưa PDIR-Now của toàn vùng. Giữ nguyên các giờ thiếu số liệu.</p>}
      {(row || gold) && <div className="sim-hours">
        {Array.from({ length: hours }, (_, i) => <div key={i}>
          <span>{start && String((Number(start.slice(11,13)) + i) % 24).padStart(2, "0")}h</span>
          {row && <input type="number" aria-label={"Mưa giờ " + (i + 1) + " (mm)"} min={0} step="any" required
            value={Number.isNaN(row[i]) ? "" : row[i]} onChange={e => {
              const next = [...row];
              next[i] = e.target.valueAsNumber;
              draft.setRain({ ...rain, [selected]: next });
            }} />}
          {gold && <input type="checkbox" aria-label={"Tính tác động giờ " + (i + 1)}
            checked={steps.includes(i+1)} onChange={e => setSteps(e.target.checked
              ? [...steps, i+1] : steps.filter(item => item !== i+1))} />}
        </div>)}
      </div>}
      <p className="muted">{gold ? "Đánh dấu các giờ cần tính tác động cho toàn vùng." : "Chưa bật tính tác động."}</p>
      {synthetic && <label className="sim-confirm">
        <input type="checkbox" checked={confirmed} onChange={e => confirm(e.target.checked)} />
        Xác nhận nền khô 48 giờ và mưa 0 mm ở lưu vực không được chọn.
      </label>}
      <button className="sim-primary" disabled={!canCreate}>Tạo phiên</button>
    </form>
  </>;
}

export function Preview({ session, selected, rain }: { session: Session; selected: string; rain?: number[] }) {
  const cn = session.cn_ii?.[selected];
  const t = session.thresholds;
  if (!t) return <p className="muted">Đang chờ ngưỡng và CN II của phiên.</p>;
  const loss = cn && t.initial_abstraction_ratio * (25400 / cn - 254);
  let total = 0;
  let dry = 0;
  const first = rain?.findIndex(value => {
    dry = value ? 0 : dry + 1;
    total = dry >= t.dry_gap_hours ? 0 : total + value;
    return loss != null && total > loss;
  });
  return <div className="sim-preview">
    <h3>Ngưỡng giả định</h3>
    <p>Mưa 1 / 3 / 6 giờ · {t.rain_1h_mm} / {t.rain_3h_mm} / {t.rain_6h_mm} mm</p>
    <p>Mưa dư 3 giờ · {t.excess_3h_mm} mm</p>
    {selected && (cn && loss != null ? <>
      <p>CN II · {cn.toFixed(1)} · Tổn thất đầu {loss.toFixed(2)} mm</p>
      {first != null && <p>{first < 0 ? "Chưa vượt tổn thất đầu." : "Có thể phát sinh mưa dư từ giờ thứ " + (first+1) + "."}</p>}
    </> : <p>Chưa có CN II cho lưu vực này.</p>)}
  </div>;
}
