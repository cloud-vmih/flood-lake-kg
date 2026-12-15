import type { BasinGeometry, Priority } from "../../api/client";
import { basinPriority, levels } from "./priority";

export const mapMetrics = {
  priority: { label: "Mức ưu tiên", unit: "" },
  rainfall_mm: { label: "Mưa tích lũy", unit: "mm" },
  excess_rainfall_mm: { label: "Mưa dư SCS–CN", unit: "mm" },
  runoff_mm: { label: "Runoff bề mặt", unit: "mm" },
  soil_moisture_at_event_start: { label: "Độ ẩm đất đầu đợt", unit: "m³/m³" },
  cn_base: { label: "CN nền", unit: "" },
  cn_selected: { label: "CN theo đợt", unit: "" },
  rain_ratio: { label: "Mưa / P99", unit: "×" },
  population_estimate: { label: "Dân số ước tính trong release", unit: "người" },
} as const;
export type Metric = keyof typeof mapMetrics;
export type PriorityFilter = Priority | "ALL";
const priorities = Object.keys(levels) as Priority[];
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });

export function Overview({ geometry, selected, select, filter, onFilter, hours, published }: {
  geometry: BasinGeometry | null;
  selected: string;
  select: (value: string) => void;
  filter: PriorityFilter;
  onFilter: (value: PriorityFilter) => void;
  hours: number;
  published: boolean;
}) {
  const rows = geometry?.features.map((feature) => feature.properties) ?? [];
  const counts = { PRIORITY_REVIEW: 0, MONITOR: 0, NOT_FLAGGED: 0, UNKNOWN: 0 };
  for (const row of rows) counts[basinPriority(row)]++;
  const ranked = rows.filter((row) =>
    filter === "ALL" ? row.priority_rank != null || ["MONITOR", "PRIORITY_REVIEW"].includes(basinPriority(row))
      : basinPriority(row) === filter,
  ).sort((a, b) => (a.priority_rank ?? Infinity) - (b.priority_rank ?? Infinity)
    || a.basin_id.localeCompare(b.basin_id));
  const ratio = (value?: number | null) => value == null ? "—" : number.format(value) + " ×";
  return <section className="overview-panel" aria-label="Tổng quan lưu vực">
    <div className="panel-heading">
      <div><h2>Tổng quan lưu vực</h2>
        <p className="muted">{published ? "Cửa sổ " + hours + " giờ theo release đang xem" : "Chờ đánh giá Gold cho phạm vi này"}</p></div>
      <button type="button" aria-pressed={filter === "ALL"} onClick={() => onFilter("ALL")}>
        Tất cả · {geometry ? rows.length : "—"}
      </button>
    </div>
    <div className="kpi-grid">
      {priorities.map((level) => <button key={level} type="button" aria-pressed={filter === level}
        onClick={() => onFilter(filter === level ? "ALL" : level)}>
        <span><i style={{ background: levels[level].color }} />{levels[level].label}</span>
        <strong>{geometry ? counts[level] : "—"}</strong>
      </button>)}
    </div>
    {published && <p className="muted">
      Thiếu tín hiệu {rows.filter((row) => row.data_status === "PARTIAL").length}
      {" · Dùng CN dự phòng "}{rows.filter((row) => row.cn_fallback === true).length}
    </p>}
    {ranked.length > 0 && <div className="dashboard-table">
      <table>
        <thead><tr><th>Lưu vực</th><th>Mức ưu tiên</th><th>Hạng Gold</th><th>Mưa dư / ngưỡng</th>
          <th>Runoff / ngưỡng</th><th>CN / ARC</th><th>Trạng thái</th></tr></thead>
        <tbody>{ranked.map((row) => <tr key={row.basin_id} className={selected === row.basin_id ? "row-selected" : undefined}>
          <th><button type="button" onClick={() => select(row.basin_id)}>{row.basin_id}</button></th>
          <td>{levels[basinPriority(row)].label}</td><td>{row.priority_rank ?? "—"}</td>
          <td>{ratio(row.excess_ratio)}</td><td>{ratio(row.runoff_ratio)}</td>
          <td>{row.cn_selected == null ? "—" : number.format(row.cn_selected)} / {row.arc_class ?? "—"}</td>
          <td>{row.data_status === "PARTIAL" ? "Thiếu tín hiệu" : row.data_status === "OK" ? "Đủ dữ liệu" : "Chưa đánh giá"}</td>
        </tr>)}</tbody>
      </table>
    </div>}
  </section>;
}
