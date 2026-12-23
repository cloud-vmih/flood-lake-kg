import { useEffect, useState, type ReactNode } from "react";
import {
  Building2, ChartNoAxesColumn, ChevronDown, ChevronLeft, ChevronRight, ChevronsUpDown,
  ChevronUp, MapPin, Milestone, Mountain, Search, Users, Waves,
} from "lucide-react";
import { get } from "../../api/client";
import { folddiacritics } from "./geography";
import { categories } from "./mapData";
import rasters from "./rasters.json";
import "./sonla.css";

const topics = {
  population: { title: "Dân số", icon: Users, caption: "Dân số ước tính" },
  rivers: { title: "Sông, suối", icon: Waves, caption: "Đoạn sông, suối" },
  roads: { title: "Đường giao thông", icon: Milestone, caption: "Đoạn đường" },
  facilities: { title: "Công trình", icon: Building2, caption: "Công trình" },
};
type Section = keyof typeof topics;
const sections = Object.keys(topics) as Section[];
const roadNames: Record<string, string> = {
  motorway: "Cao tốc", trunk: "Đường trục chính", primary: "Đường chính", secondary: "Đường cấp hai",
  tertiary: "Đường cấp ba", residential: "Đường dân cư", unclassified: "Đường địa phương",
  service: "Đường phục vụ", track: "Đường đất / lối sản xuất", trunk_link: "Nhánh trục chính",
  primary_link: "Nhánh đường chính", secondary_link: "Nhánh cấp hai", tertiary_link: "Nhánh cấp ba",
};
type Row = { label: string; count?: number; length_km?: number; population_count?: number | null;
  coverage_fraction?: number | null; reference_year?: number };
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 }).format;
const people = (n: number) => number(Math.round(n));
const colors = ["#408cff", "#62c8f3", "#6275d7", "#43cab9", "#99aeca", "#efa65a", "#cb86df"];
const color = (i: number) => colors[i % colors.length];
const length = (rows: Row[]) => rows.reduce((sum, r) => sum + (r.length_km ?? 0), 0);
function total(rows: Row[], section: Section) {
  const values = rows.map(r => section === "population" ? r.population_count : r.count)
    .filter((v): v is number => v != null);
  return values.length ? people(values.reduce((a, b) => a + b, 0)) : "—";
}

const contours = Array.from({ length: 19 }, (_, i) => {
  const points = Array.from({ length: 121 }, (_, k) => {
    const a = k / 120 * Math.PI * 2;
    const r = (17 + i * 8.5) * (1 + .22 * Math.sin(3*a + i*.085) + .14 * Math.cos(5*a - i*.11) + .065 * Math.sin(9*a + i*.17));
    return [(281 + Math.cos(a)*r*1.65 + i*2).toFixed(1), (94 + Math.sin(a)*r*.66 - Math.cos(a)*r*.21).toFixed(1)].join(",");
  });
  return <polygon key={i} points={points.join(" ")} />;
});

function Topography() {
  return <svg className="sl-terrain" viewBox="0 0 480 220" preserveAspectRatio="xMidYMid slice" aria-hidden="true">
    <defs><pattern id="sl-grid" width="28" height="28" patternUnits="userSpaceOnUse">
      <path d="M28 0H0v28" fill="none" stroke="#5279a9" opacity=".32" />
    </pattern></defs>
    <rect width="480" height="220" fill="url(#sl-grid)" />
    <g fill="none" stroke="#4772a4" strokeWidth=".75" opacity=".71">{contours}</g>
    <path d="m137 97 24-12 16 5 17-11 15 2 11-18 24-1 15-12 18 13 22-5 22 16 23 3 7 14 18 7 6 17 24 13-13 14-23-2-9 16-22-4-13 11-19-7-20 4-15-20-24-6-11-15-22 2-13-11-21 4-10-9Z" fill="#3e82ce" fillOpacity=".2" stroke="#78b9f7" />
    <path d="M318 113h31l15-15h29" fill="none" stroke="#73afe7" strokeDasharray="3 3" />
    <circle cx="312" cy="113" r="10" fill="#399cfa" opacity=".35" /><circle cx="312" cy="113" r="4" fill="#9bd7ff" />
    <path d="M429 36v16m-8-8h16M113 148v12m-6-6h12" stroke="#6491bf" />
  </svg>;
}

function Bars({ title, rows, unit }: { title: string; rows: { name: string; value: number }[]; unit: string }) {
  const max = Math.max(1, ...rows.map(r => r.value));
  const step = 10 ** Math.floor(Math.log10(max));
  const ceiling = Math.ceil(max / step) * step;
  return <article className="sl-panel sl-bars">
    <h4>{title}<ChartNoAxesColumn size={19} /></h4>
    <p>{unit}</p>
    {rows.length ? <div className="sl-series">
      {rows.map(({ name, value }, i) => <div key={i}>
        <span>{name}</span><i><b style={{ width: value / ceiling * 100 + "%" }} /></i>
        <strong>{number(value)}</strong>
      </div>)}
      <div className="sl-axis"><span /> <div>{[0, 1, 2, 3, 4].map(i =>
        <span key={i}>{number(ceiling * i / 4 / (ceiling >= 10000 ? 1000 : 1))}{ceiling >= 10000 && i ? "k" : ""}</span>)}</div></div>
    </div> : <p>Không có dữ liệu để so sánh.</p>}
  </article>;
}

const columns = [
  ["label", "Xã, phường"], ["population_count", "Dân số"], ["coverage_fraction", "Độ phủ"],
] as const;
type SortKey = typeof columns[number][0];
function Population({ rows }: { rows: Row[] }) {
  const [query, search] = useState("");
  const [sort, setSort] = useState<{ key: SortKey; desc: boolean }>({ key: "population_count", desc: true });
  const [page, setPage] = useState(0);
  const term = folddiacritics(query.trim());
  const matches = rows.filter(r => folddiacritics(r.label).includes(term));
  const top = matches.flatMap(r => r.population_count == null ? [] : [{ name: r.label, value: Math.round(r.population_count) }])
    .sort((a,b) => b.value - a.value).slice(0, 6);
  const start = page * 6;
  const visible = matches.sort((a, b) => {
    const key = sort.key;
    if (a[key] == null || b[key] == null) return Number(a[key] == null) - Number(b[key] == null);
    return (key === "label" ? a.label.localeCompare(b.label, "vi") : a[key]! - b[key]!) * (sort.desc ? -1 : 1);
  }).slice(start, start + 6);
  return <div className="sl-pair">
    <article className="sl-panel">
      <div className="sl-toolbar"><h4>Dân số theo xã, phường</h4>
        <label><Search size={16} /><input type="search" aria-label="Tìm xã, phường" placeholder="Tìm xã, phường…"
          value={query} onChange={e => { search(e.target.value); setPage(0); }} /></label>
      </div>
      <table className="sl-pop"><thead><tr>{columns.map(([key, label]) => {
        const active = sort.key === key;
        const Arrow = active ? sort.desc ? ChevronDown : ChevronUp : ChevronsUpDown;
        return <th scope="col" key={key} aria-sort={active ? sort.desc ? "descending" : "ascending" : "none"}>
          <button onClick={() => { setSort({ key, desc: active ? !sort.desc : key !== "label" }); setPage(0); }}>
            {label}<Arrow size={14} /></button></th>;
      })}</tr></thead>
      <tbody>{visible.map((r,i) => <tr key={i}><th scope="row">{r.label}</th>
        <td>{r.population_count == null ? "—" : people(r.population_count)}</td>
        <td>{r.coverage_fraction == null ? "—" : <div className="sl-coverage">
          <i><b style={{width: r.coverage_fraction * 100 + "%"}} /></i>{number(r.coverage_fraction * 100)}%
        </div>}</td>
      </tr>)}
      {!visible.length && <tr><td colSpan={3}>Không tìm thấy xã, phường phù hợp.</td></tr>}</tbody></table>
      <div className="sl-pager"><span aria-live="polite">{matches.length ? (start + 1) + "–" + (start + visible.length) + " / " : ""}{matches.length} xã, phường</span>
        <button aria-label="Trang trước" disabled={!page} onClick={() => setPage(page-1)}><ChevronLeft /></button>
        <button aria-label="Trang sau" disabled={start+6 >= matches.length} onClick={() => setPage(page+1)}><ChevronRight /></button>
      </div>
    </article>
    <Bars rows={top} title="So sánh dân số" unit="Tối đa 6 xã, phường đông dân nhất trong kết quả (người)" />
  </div>;
}

function Distribution({ rows }: { rows: Row[] }) {
  const sum = rows.reduce((n, r) => n + (r.count ?? 0), 0);
  if (!sum) return null;
  let end = 0;
  const stops = rows.map((r, i) => {
    const start = end;
    end += (r.count ?? 0) / sum * 100;
    return color(i) + " " + start + "% " + end + "%";
  });
  return <article className="sl-panel sl-bars"><h4>Tỷ trọng công trình</h4>
    <div className="sl-distribution">
      <div className="sl-ring" style={{background: "conic-gradient(" + stops.join(",") + ")"}}>
        <div><strong>{number(sum)}</strong>Công trình</div>
      </div>
      <div>{rows.map((r,i) => <p key={i}><i style={{ background: color(i) }} />
        {r.label}<strong>{number((r.count ?? 0) / sum * 100)}%</strong></p>)}</div>
    </div>
  </article>;
}

function InventoryTable({ section, rows }: { section: Section; rows: Row[] }) {
  const assets = section === "facilities";
  return <article className="sl-panel">
    <h4>{assets ? "Công trình theo nhóm" : section === "roads" ? "Phân loại đường" : "Thống kê theo tên"}</h4>
    <table><thead><tr><th scope="col">{assets ? "Nhóm công trình" : section === "roads" ? "Loại đường" : "Tên"}</th>
      <th scope="col">{assets ? "Số lượng" : "Số đoạn"}</th>{!assets && <th scope="col">Dài (km)</th>}</tr></thead>
      <tbody>{rows.map((r,i) => <tr key={i}><th scope="row">
        {assets && <i style={{ background: color(i) }} />}{r.label}</th>
        <td>{r.count == null ? "—" : number(r.count)}</td>
        {!assets && <td>{r.length_km == null ? "—" : number(r.length_km)}</td>}</tr>)}</tbody>
      <tfoot><tr><th scope="row">Tổng</th><td>{total(rows, section)}</td>{!assets && <td>{number(length(rows))}</td>}</tr></tfoot>
    </table>
  </article>;
}

function details(section: Section, rows: Row[]) {
  if (section === "population") return <Population rows={rows} />;
  if (section === "rivers") return <article className="sl-panel sl-water">
    <Waves size={32} /><strong>{total(rows, section)}</strong>
    <h4>Đoạn sông, suối</h4><p>{number(length(rows))} km trong lưu vực</p>
    <svg viewBox="0 0 200 40" fill="none" aria-hidden="true"><path d="M0 23Q18 9 38 20T78 19T124 16T166 15T200 9M0 32Q18 18 38 29T78 28T124 25T166 24T200 18M0 14Q18 0 38 11T78 10T124 7T166 6T200 0" stroke="currentColor" /></svg>
    <details><summary>Chi tiết theo tên</summary><InventoryTable section={section} rows={rows} /></details>
  </article>;
  const labeled = rows.map(r => ({...r, label: section === "facilities"
    ? categories[r.label]?.title ?? r.label : roadNames[r.label] ?? r.label}));
  return <div className="sl-pair"><InventoryTable section={section} rows={labeled} />
    {section === "facilities" ? <Distribution rows={labeled} /> :
      <Bars title="So sánh chiều dài" unit="Chiều dài theo loại đường (km)"
        rows={labeled.flatMap(r => r.length_km == null ? [] : [{name: r.label, value: r.length_km}])} />}
  </div>;
}

type Props = { scope: string; onMap?: (section: Section | "elevation") => void; publicRead?: boolean };
export function SonLa(props: Props) {
  return <Atlas key={props.scope + "/" + props.publicRead} {...props} />;
}

function Atlas({scope, onMap, publicRead = false}: Props) {
  const [data, setData] = useState<Partial<Record<Section, Row[] | null>>>({});
  // Run one inventory query at a time to keep local Trino within its query timeout.
  const [queue, setQueue] = useState(sections);
  const next = queue[0];
  useEffect(() => {
    if (!next) return;
    const request = new AbortController();
    function finish(rows: Row[] | null) {
      if (request.signal.aborted) return;
      setData(previous => ({ ...previous, [next]: rows }));
      setQueue(previous => previous.slice(1));
    }
    get<{ rows: Row[] }>((publicRead ? "public/inventory/" : "map/inventory/") + next,
      { scope_id: scope }, request.signal).then(result => finish(result.rows), () => finish(null));
    return () => request.abort();
  }, [scope, publicRead, next]);

  const population = data.population;
  const notes = {
    population: (population?.[0]?.reference_year ? "WorldPop " + population[0].reference_year + " · " : "") + population?.length + " xã, phường",
    facilities: data.facilities?.length + " nhóm công trình",
    rivers: number(length(data.rivers ?? [])) + " km trong lưu vực",
    roads: number(length(data.roads ?? [])) + " km trong lưu vực",
  };
  const descriptions = {
    population: "Ước tính trên phần diện tích có dữ liệu. Độ phủ cho biết tỷ lệ diện tích được tính ở mỗi xã, phường.",
    rivers: "Mạng lưới nước mặt",
    roads: "Số đoạn và chiều dài theo loại đường",
    facilities: "Số lượng và tỷ trọng theo nhóm chức năng",
  };
  function topic(section: Section) {
    const rows = data[section];
    const {icon: Icon, title} = topics[section];
    let body: ReactNode;
    if (rows === undefined) body = <p role="status">Đang tải {title.toLowerCase()}…</p>;
    else if (rows === null) body = <p role="alert">Chưa đọc được dữ liệu Silver. <button onClick={() => {
      setData(previous => ({ ...previous, [section]: undefined }));
      setQueue(previous => [...previous, section]);
    }}>Thử lại</button></p>;
    else if (!rows.length) body = <p role="status">Chưa có dữ liệu đã công bố cho phạm vi này.</p>;
    else body = details(section, rows);
    return <section id={"sl-" + section} aria-labelledby={"sl-title-" + section}>
      <div className="sl-heading"><Icon /><div>
        <h3 id={"sl-title-" + section}>{title}</h3>
        <p>{descriptions[section]}</p></div>
        {onMap && section !== "population" && !!rows?.length &&
          <button onClick={() => onMap(section)}>Xem trên bản đồ</button>}
      </div>{body}
    </section>;
  }
  return <section className="sl-atlas" aria-label="Thông tin Sơn La">
    <div className="sl-content">
      <div className="sl-hero">
        <Topography />
        <div><span><MapPin size={16} />Tây Bắc Việt Nam</span>
          <h2>Tổng quan tỉnh Sơn La</h2>
          <p>Dân số, địa hình, sông suối, giao thông và công trình</p>
        </div>
      </div>
      <div className="sl-stats">{sections.map(id => {
        const { caption, icon: Icon } = topics[id];
        const rows = data[id];
        return <article key={id} className="sl-panel">
          <h3><Icon />{caption}</h3>
          <strong>{rows?.length ? total(rows, id) : "—"}</strong>
          <p>{rows === undefined ? "Đang tải…" : rows === null ? "Lỗi tải dữ liệu" : rows.length ? notes[id] : "Chưa có dữ liệu"}</p>
        </article>;
      })}</div>
      {topic("population")}
      <div className="sl-networks">{topic("rivers")}{topic("roads")}</div>
      {topic("facilities")}
      <section aria-labelledby="sl-title-elevation">
        <div className="sl-heading">
          <Mountain />
          <div><h3 id="sl-title-elevation">Độ cao địa hình</h3><p>Các dải độ cao tính theo mét trên mực nước biển.</p></div>
          {onMap && <button onClick={() => onMap("elevation")}>Xem độ cao trên bản đồ</button>}
        </div>
        <ul className="sl-panel sl-elevation" aria-label="Các dải độ cao">
          {rasters.elevation.map(band => <li key={band.label}>
            <i style={{ background: band.color }} aria-hidden="true" />{band.label} m
          </li>)}
        </ul>
      </section>
      <p className="sl-note">Sông, đường và công trình được thống kê trong các lưu vực nghiên cứu. Mỗi đoạn hoặc công trình chỉ được tính một lần. Hình địa hình chỉ mang tính minh họa.</p>
    </div>
  </section>;
}
