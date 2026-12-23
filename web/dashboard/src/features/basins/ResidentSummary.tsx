import { useState } from "react";
import { CircleAlert, CloudRain, Eye, Waves } from "lucide-react";
import type { BasinGeometry } from "../../api/client";
import { basinPriority, levels, residentPriorityLabels } from "./priority";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const rain = (mm?: number | null) => mm == null ? "—" : number.format(mm) + " mm";

export function ResidentSummary({ layer, count }: { layer?: BasinGeometry; count: number }) {
  const rows = layer?.features.map(f => f.properties) ?? [];
  const rainfall = rows.flatMap(r => r.rainfall_mm == null ? [] : [r.rainfall_mm]);
  const priorities = rows.map(basinPriority).filter(level => level !== "UNKNOWN");
  const tally = (level: string) => priorities.length ? priorities.filter(p => p === level).length : "—";
  const items = [
    [Waves, "Lưu vực theo dõi", count || "—", "Trong phạm vi nghiên cứu"],
    [CircleAlert, "Cần chú ý", tally("PRIORITY_REVIEW"), "Lưu vực cần rà soát"],
    [Eye, "Theo dõi", tally("MONITOR"), "Lưu vực cần theo dõi"],
    [CloudRain, "Mưa lớn nhất", rainfall.length ? rain(Math.max(...rainfall)) : "—", "Tích lũy trong 3 giờ"],
  ] as const;
  return <div className="public-stats">{items.map(([Icon, title, value, note]) =>
    <article key={title}><Icon /><div><h3>{title}</h3><strong>{value}</strong>
      <p>{value === "—" ? "Chưa có dữ liệu" : note}</p></div></article>)}</div>;
}

export function BasinList({ ids, layer, selected, choose }: {
  ids: string[]; layer?: BasinGeometry; selected: string; choose: (id: string) => void;
}) {
  const [limit, setLimit] = useState(6);
  const [query, setQuery] = useState("");
  const rows = new Map(layer?.features.map(f => [f.properties.basin_id, f.properties]));
  const matches = ids.filter(id => id.includes(query.trim())).sort((a,b) =>
    (rows.get(a)?.priority_rank ?? Infinity) - (rows.get(b)?.priority_rank ?? Infinity));
  return <section className="public-basins" aria-label="Lưu vực đang theo dõi">
    <header><h2>Lưu vực đang theo dõi</h2>
      <input type="search" aria-label="Tìm mã lưu vực" placeholder="Tìm mã lưu vực…" value={query}
        onChange={e => { setQuery(e.target.value); setLimit(6); }} /></header>
    <div>{matches.slice(0, limit).map(id => {
      const row = rows.get(id);
      const priority = basinPriority(row ?? {});
      return <button key={id} aria-pressed={id === selected} onClick={() => choose(id)}>
        <Waves size={18} /><span><strong>{id}</strong><small>Mưa 3 giờ · {rain(row?.rainfall_mm)}</small></span>
        <span className="public-badge" style={{borderColor: levels[priority].color}}>{residentPriorityLabels[priority]}</span>
      </button>;
    })}</div>
    {!matches.length && <p>Không tìm thấy lưu vực.</p>}
    {limit < matches.length && <button onClick={() => setLimit(limit+12)}>Xem thêm · {limit}/{matches.length}</button>}
  </section>;
}
