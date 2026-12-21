import { useEffect, useState } from "react";
import { get } from "../../api/client";
import { categories } from "./mapData";

const sections = { population: "Dân số", rivers: "Sông, suối", roads: "Đường giao thông", facilities: "Công trình" } as const;
const roadNames: Record<string, string> = {
  motorway: "Cao tốc", trunk: "Đường trục chính", primary: "Đường chính", secondary: "Đường cấp hai",
  tertiary: "Đường cấp ba", residential: "Đường dân cư", unclassified: "Đường địa phương",
  service: "Đường phục vụ", track: "Đường đất / lối sản xuất",
};
type Section = keyof typeof sections;
type InventoryRow = { label: string; count?: number; length_km?: number; population_count?: number | null;
                      coverage_fraction?: number; reference_year?: number };
const format = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });

export function SonLa({ scope, onMap, publicRead = false }: { scope: string; onMap?: (section: Section) => void; publicRead?: boolean }) {
  const [section, choose] = useState<Section>("population");
  const [state, setState] = useState<{ key: string; rows?: InventoryRow[]; error?: boolean }>();
  const key = scope + "/" + section;
  useEffect(() => {
    const request = new AbortController();
    get<{ rows: InventoryRow[] }>((publicRead ? "public/inventory/" : "map/inventory/") + section, { scope_id: scope }, request.signal)
      .then((data) => { if (!request.signal.aborted) setState({ key, rows: data.rows }); })
      .catch(() => { if (!request.signal.aborted) setState({ key, error: true }); });
    return () => request.abort();
  }, [key, section, scope, publicRead]);
  const result = state?.key === key ? state : undefined;
  const rows = result?.rows ?? [];
  const population = section === "population";
  const distance = section === "rivers" || section === "roads";
  const total = rows.reduce((sum, row) => sum + (population ? row.population_count ?? 0 : row.count ?? 0), 0);
  return <section className="inventory-page" aria-label="Thông tin Sơn La">
    <header><h2>Thông tin Sơn La</h2></header>
    <div className="inventory-tabs" role="group" aria-label="Chủ đề Sơn La">
      {Object.entries(sections).map(([id, label]) =>
        <button key={id} aria-pressed={section === id} onClick={() => choose(id as Section)}>{label}</button>
      )}
    </div>
    {!result ? <p role="status">Đang tải {sections[section].toLowerCase()}…</p>
      : result.error ? <p role="alert">Chưa đọc được dữ liệu Silver.</p>
      : !rows.length ? <p role="status">Chưa có dữ liệu đã công bố cho phạm vi này.</p> : <>
        <div className="inventory-summary">
          <strong>{format.format(total)} {population ? "người ước tính" : distance ? "đoạn" : "công trình"}</strong>
          {distance && <span>{format.format(rows.reduce((sum, row) => sum + (row.length_km ?? 0), 0))} km trong lưu vực</span>}
          {population && <span>WorldPop {rows[0].reference_year} · {rows.length} xã, phường</span>}
          {!population && onMap && <button onClick={() => onMap(section)}>Xem trên bản đồ</button>}
        </div>
        <p className="muted">{population ? "Ước tính WorldPop trên phần có dữ liệu. Cột độ phủ cho biết tỷ lệ diện tích có dữ liệu của từng xã, phường."
          : "Thống kê trong phạm vi các lưu vực nghiên cứu. Cùng một đoạn hoặc công trình được đếm một lần."}</p>
        <div className="inventory-table">
          <table>
            <thead><tr><th>{population ? "Xã, phường" : "Nhóm / tên"}</th>
              <th>{population ? "Dân số ước tính" : "Số lượng"}</th>
              {(population || distance) && <th>{population ? "Độ phủ" : "Chiều dài trong lưu vực"}</th>}</tr></thead>
            <tbody>{rows.map((row) => <tr key={row.label}>
              <th scope="row">{section === "facilities" ? categories[row.label]?.title ?? row.label
                : section === "roads" ? roadNames[row.label] ?? row.label : row.label}</th>
              <td>{(population ? row.population_count : row.count) == null ? "—"
                : format.format((population ? row.population_count : row.count)!)}</td>
              {population && <td>{row.coverage_fraction == null ? "—" : format.format(row.coverage_fraction * 100) + "%"}</td>}
              {distance && <td>{format.format(row.length_km ?? 0)} km</td>}
            </tr>)}</tbody>
          </table>
        </div>
      </>}
  </section>;
}
