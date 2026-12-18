import { ChevronLeft, ChevronRight, Radio } from "lucide-react";

const HOUR = 3_600_000;
const localInput = (time: number) => new Date(time + 7 * HOUR).toISOString().slice(0, 16);

export function LiveHistory({ target, now, setTarget, releaseMode }: {
  target: string;
  now: number;
  setTarget: (target: string) => void;
  releaseMode?: "retrospective" | "operational";
}) {
  const latestHour = Math.floor(now / HOUR) * HOUR;
  const selected = target ? Date.parse(target) : latestHour;
  const step = (direction: number) => {
    const next = selected + direction * HOUR;
    if (next <= latestHour) setTarget(new Date(next).toISOString());
  };
  return <section className="live-history" aria-label="Xem lại trong Trực tiếp">
    <button type="button" aria-label="Lùi một giờ" onClick={() => step(-1)}><ChevronLeft size={17} /></button>
    <label>
      {target ? "Mốc xem lại · UTC+7" : "Xem lại ngày giờ · UTC+7"}
      <input type="datetime-local" step={3600} max={localInput(latestHour)}
             value={target ? localInput(selected) : ""}
             onChange={(event) => {
               if (!event.target.value) return setTarget("");
               const value = Date.parse(event.target.value + "+07:00");
               if (Number.isFinite(value) && value <= latestHour)
                 setTarget(new Date(Math.floor(value / HOUR) * HOUR).toISOString());
             }} />
    </label>
    <button type="button" aria-label="Tiến một giờ" disabled={selected >= latestHour}
            onClick={() => step(1)}><ChevronRight size={17} /></button>
    {target && <>
      <button type="button" onClick={() => setTarget("")}><Radio size={16} /> Về hiện tại</button>
      <span className="muted">{releaseMode === "retrospective" ? "Tác động từ bản hồi cứu đã công bố"
        : releaseMode === "operational" ? "Tác động từ bản Live đã lưu" : "Chưa có tác động tại giờ này"}</span>
    </>}
  </section>;
}
