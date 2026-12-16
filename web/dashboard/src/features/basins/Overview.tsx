import { useMemo, useState, type CSSProperties } from "react";
import {
  AlertTriangle,
  ArrowUpRight,
  ChevronRight,
  CircleDashed,
  Eye,
  Layers3,
  ListFilter,
  Waves,
  X,
} from "lucide-react";
import type { BasinGeometry, BasinProperties, Priority } from "../../api/client";
import { basinPriority, levels } from "./priority";
import type { Place } from "./geography";
import { within } from "./geography";

export const mapMetrics = {
  priority: { label: "Mức ưu tiên", unit: "" },
  soil_moisture: { label: "Độ ẩm đất 0–7 cm", unit: "m³/m³" },
  landcover: { label: "Lớp phủ", unit: "" },
  elevation: { label: "Độ cao", unit: "m" },
  rainfall_mm: { label: "Mưa tích lũy", unit: "mm" },
  excess_rainfall_mm: { label: "Mưa dư SCS–CN", unit: "mm" },
  runoff_mm: { label: "Runoff bề mặt", unit: "mm" },
  soil_moisture_at_event_start: { label: "Độ ẩm đất đầu đợt", unit: "m³/m³" },
  cn_base: { label: "CN nền", unit: "" },
  cn_selected: { label: "CN theo đợt", unit: "" },
  excess_ratio: { label: "Mưa dư / ngưỡng", unit: "×" },
  runoff_ratio: { label: "Runoff / ngưỡng", unit: "×" },
  rain_ratio: { label: "Mưa / P99", unit: "×" },
  population_estimate: { label: "Dân số trong bản công bố", unit: "người" },
} as const;
export type Metric = keyof typeof mapMetrics;
export type PriorityFilter = Priority | "ALL";
export const priorities = Object.keys(levels) as Priority[];
const icons = {
  ALL: Layers3,
  PRIORITY_REVIEW: AlertTriangle,
  MONITOR: Eye,
  NOT_FLAGGED: Waves,
  UNKNOWN: CircleDashed,
};
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });
const ratio = (value?: number | null) => (value == null ? "—" : number.format(value) + "×");

export function Summary({
  geometry,
  filter,
  onFilter,
  published,
}: {
  geometry: BasinGeometry | null;
  filter: PriorityFilter;
  onFilter: (value: PriorityFilter) => void;
  published: boolean;
}) {
  const counts = {
    ALL: geometry?.features.length ?? 0,
    PRIORITY_REVIEW: 0,
    MONITOR: 0,
    NOT_FLAGGED: 0,
    UNKNOWN: 0,
  };
  for (const { properties } of geometry?.features ?? []) counts[basinPriority(properties)]++;
  return (
    <section className="kpi-grid" aria-label="Lọc theo mức ưu tiên">
      {(["ALL", ...priorities] as const).map((key) => {
        const Icon = icons[key];
        const share = counts.ALL ? counts[key] / counts.ALL : 0;
        const label = key === "ALL" ? "Tổng lưu vực" : levels[key].label;
        return (
          <button
            key={key}
            style={{ "--tone": key === "ALL" ? "var(--accent)" : levels[key].color } as CSSProperties}
            aria-pressed={filter === key}
            disabled={!published && key !== "ALL"}
            onClick={() => onFilter(key === filter ? "ALL" : key)}
          >
            <span className="kpi-icon">
              <Icon size={21} />
            </span>
            <span className="kpi-data">
              <span>{label}</span>
              <strong>{geometry && (published || key === "ALL") ? counts[key] : "—"}</strong>
              {key === "ALL" ? (
                <small>Sơn La</small>
              ) : (
                published &&
                counts.ALL > 0 && (
                  <small>{(share * 100).toLocaleString("vi-VN", { maximumFractionDigits: 1 })}%</small>
                )
              )}
            </span>
          </button>
        );
      })}
    </section>
  );
}

export function Overview({
  geometry,
  select,
  filter,
  hours,
  places,
}: {
  geometry: BasinGeometry;
  select: (value: string) => void;
  filter: PriorityFilter;
  hours: number;
  places: Place[];
}) {
  const [order, setOrder] = useState<"level" | "rainfall_mm" | "runoff_mm">("level");
  const [expanded, expand] = useState(false);
  const landmarks = useMemo(
    () =>
      new Map(
        geometry.features.map((feature) => {
          const g = feature.geometry;
          let west = Infinity,
            east = -Infinity,
            south = Infinity,
            north = -Infinity;
          for (const [outer] of g.type === "Polygon" ? [g.coordinates] : g.coordinates) {
            for (const [x, y] of outer) {
              west = Math.min(x, west);
              east = Math.max(x, east);
              south = Math.min(y, south);
              north = Math.max(y, north);
            }
          }
          const place = places.find((p) => {
            const [x, y] = p.geometry.coordinates;
            return x >= west && x <= east && y >= south && y <= north && within([x, y], feature);
          });
          return [feature.properties.basin_id, place?.properties.name] as const;
        }),
      ),
    [geometry, places],
  );
  const rows = geometry.features.filter(({ properties: r }) => filter === "ALL" || basinPriority(r) === filter);
  const group = (r: BasinProperties) => priorities.indexOf(basinPriority(r));
  rows.sort(
    ({ properties: a }, { properties: b }) =>
      (order === "level"
        ? group(a) - group(b) || (a.priority_rank ?? Infinity) - (b.priority_rank ?? Infinity)
        : (b[order] ?? -1) - (a[order] ?? -1)) || a.basin_id.localeCompare(b.basin_id),
  );
  const choose = (id: string) => {
    expand(false);
    select(id);
  };
  return (
    <section className="rank-panel">
      <div className="rank-heading">
        <div>
          <h2>{filter === "ALL" ? "Thứ hạng lưu vực" : levels[filter].label}</h2>
          <p className="muted">
            {rows.length} kết quả · Cửa sổ {hours} giờ
          </p>
        </div>
        <button
          className="square"
          title="Xem bảng chi tiết"
          aria-label="Xem bảng chi tiết"
          onClick={() => expand(true)}
        >
          <ArrowUpRight />
        </button>
      </div>
      <label className="sort">
        <ListFilter size={16} />
        Sắp xếp
        <select value={order} onChange={(e) => setOrder(e.target.value as typeof order)}>
          <option value="level">Mức ưu tiên và hạng</option>
          <option value="rainfall_mm">Mưa nhiều nhất</option>
          <option value="runoff_mm">Runoff lớn nhất</option>
        </select>
      </label>
      <div className="rank-captions">
        <span>Lưu vực</span>
        <span>Mưa {hours}h</span>
        <span>Tỷ số lớn nhất</span>
      </div>
      <div className="rank-list">
        {rows.map((row) => {
          const r = row.properties;
          const place = landmarks.get(r.basin_id);
          const level = levels[basinPriority(r)];
          return (
            <button
              key={r.basin_id}
              onClick={() => choose(r.basin_id)}
              style={{ "--tone": level.color } as CSSProperties}
            >
              <span title={"Lưu vực " + r.basin_id}>
                <strong>{place ?? r.basin_id}</strong>
                <small>
                  {level.label}
                  {place ? " · " + r.basin_id : ""}
                </small>
              </span>
              <span>{r.rainfall_mm == null ? "—" : number.format(r.rainfall_mm) + " mm"}</span>
              <b>{ratio(r.ranking_ratio)}</b>
              <ChevronRight size={15} />
            </button>
          );
        })}
        {!rows.length && <p className="muted">Không có lưu vực trong nhóm này.</p>}
      </div>
      <p className="rank-note">
        Tỷ số lớn nhất giữa mưa dư hoặc runoff và ngưỡng tương ứng. Xếp hạng theo từng nhóm đánh giá.
      </p>
      {expanded && (
        <dialog
          className="rank-dialog"
          ref={(node) => {
            if (node && !node.open) node.showModal();
          }}
          onClose={() => expand(false)}
        >
          <div className="rank-heading">
            <h2>Bảng lưu vực · {hours} giờ</h2>
            <button className="square" aria-label="Đóng bảng" onClick={() => expand(false)}>
              <X />
            </button>
          </div>
          <p className="muted">
            {rows.filter(({ properties: r }) => r.data_status === "PARTIAL").length} thiếu tín hiệu ·{" "}
            {rows.filter(({ properties: r }) => r.cn_fallback).length} dùng CN dự phòng
          </p>
          <table>
            <thead>
              <tr>
                <th>Lưu vực</th>
                <th>Mức ưu tiên</th>
                <th>Hạng</th>
                <th>Mưa dư / ngưỡng</th>
                <th>Runoff / ngưỡng</th>
                <th>CN / ARC</th>
                <th>Độ đầy đủ</th>
                <th>Lý do từ Gold</th>
              </tr>
            </thead>
            <tbody>
              {rows.map(({ properties: r }) => (
                <tr key={r.basin_id}>
                  <td>
                    <button onClick={() => choose(r.basin_id)}>{r.basin_id}</button>
                  </td>
                  <td>{levels[basinPriority(r)].label}</td>
                  <td>{r.priority_rank ?? "—"}</td>
                  <td>{ratio(r.excess_ratio)}</td>
                  <td>{ratio(r.runoff_ratio)}</td>
                  <td>
                    {r.cn_selected == null ? "—" : number.format(r.cn_selected)} / {r.arc_class ?? "—"}
                  </td>
                  <td>
                    {r.data_status === "PARTIAL"
                      ? "Thiếu tín hiệu"
                      : r.data_status === "OK"
                        ? "Đủ dữ liệu"
                        : "Chưa đánh giá"}
                  </td>
                  <td>{r.reason_codes?.join(", ") || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </dialog>
      )}
    </section>
  );
}
