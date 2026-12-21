import { useMemo, useState } from "react";
import type { BasinDetail, BasinLayer, Priority } from "../../api/client";
import { folddiacritics, within, type Place } from "./geography";
import { basinPriority, levels } from "./priority";
import { themeTextColor } from "../../state/theme";
import type { PriorityFilter } from "./Overview";
import { accessLabels, type useOfficerRelease } from "./useOfficerRelease";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });

export function OfficerPanel({ layer, places, basin, impact, loadingImpact, impactError, localTime, filter,
                               onFilter, choose, openImpact, route, report, canExport, accessGroup, setAccessGroup, previousLevels }: {
  layer?: BasinLayer;
  places: Place[];
  basin: string;
  impact?: BasinDetail["impact"];
  loadingImpact: boolean;
  impactError?: string;
  localTime: (stamp: string) => string;
  filter: PriorityFilter;
  onFilter: (value: PriorityFilter) => void;
  choose: (id: string) => void;
  openImpact: () => void;
  route: () => void;
  report: ReturnType<typeof useOfficerRelease>;
  canExport: boolean;
  accessGroup: string;
  setAccessGroup: (group: string) => void;
  previousLevels?: Record<string, Priority>;
}) {
  const [query, setQuery] = useState("");
  const rows = useMemo(() => (layer?.features ?? []).map(feature => ({
    ...feature.properties,
    level: basinPriority(feature.properties),
    place: places.find(place => within(place.geometry.coordinates, feature))?.properties.name,
  })).sort((a, b) => (a.priority_rank ?? Infinity) - (b.priority_rank ?? Infinity) || a.basin_id.localeCompare(b.basin_id)), [layer, places]);
  const term = folddiacritics(query.trim());
  const filtered = rows.filter(row => (filter === "ALL" || row.level === filter) &&
    folddiacritics(`${row.basin_id} ${row.place ?? ""}`).includes(term));
  const selected = rows.find(row => row.basin_id === basin);
  const areas = report.data?.briefing?.rows ?? [];
  const priorityAreaCount = areas.filter(area => area.priority_count > 0).length;
  const panelAccess = report.data?.accessibility;
  const groups = [...new Set(panelAccess?.rows.map(row => row.destination_group + "/" + row.vehicle_profile_id))];
  const changed = previousLevels && rows.filter(row => previousLevels[row.basin_id] && previousLevels[row.basin_id] !== row.level);
  return <section className="role-panel officer-panel" aria-label="Tổng hợp nguy cơ và tác động">
    <header><h2>Tổng hợp nguy cơ và tác động</h2>
      {layer && <p className="muted">{localTime(layer.target_time)} · UTC+7 · Cửa sổ 3 giờ</p>}
    </header>
    {!layer ? <p role="status">Chưa có đánh giá còn hiệu lực cho mốc đang xem.</p> : <>
      <div className="role-filters">
        <label>Mức ưu tiên<select value={filter} onChange={event => onFilter(event.target.value as PriorityFilter)}>
          <option value="ALL">Tất cả lưu vực</option>
          {Object.entries(levels).map(([key, level]) => <option key={key} value={key}>{level.label}</option>)}
        </select></label>
        <label>Tìm trong danh sách<input type="search" value={query} placeholder="Địa danh hoặc mã lưu vực"
          onChange={event => setQuery(event.target.value)} /></label>
      </div>
      {changed && <p className="muted">{changed.length} lưu vực đổi mức so với mốc phát lại trước.</p>}
      {selected && <section className="role-card" aria-label="Phơi nhiễm của lưu vực đã chọn">
        <h3>{selected.place ?? "Lưu vực " + selected.basin_id}</h3>
        {selected.place && <p className="muted">Lưu vực {selected.basin_id}</p>}
        <p style={{ color: themeTextColor(levels[selected.level].color) }}>{levels[selected.level].label}</p>
        <dl className="role-metrics">
          {[
            ["Dân số có thể phơi nhiễm", impact?.population_estimate ?? selected.population_estimate, " người"],
            ["Công trình có thể phơi nhiễm", impact?.facility_count ?? selected.facility_count, ""],
            ["Điểm qua sông cần xem xét", impact?.crossing_count, ""],
            ["Đường có thể phơi nhiễm", impact?.road_length_m == null ? null : impact.road_length_m / 1000, " km"],
          ].map(([label, value, unit]) => <div key={label}><dt>{label}</dt>
            <dd>{typeof value === "number" ? number.format(value) + unit : "Chưa có số liệu"}</dd></div>)}
        </dl>
        {loadingImpact && <p role="status">Đang đọc chi tiết tác động…</p>}
        {impactError && <p role="status">Chưa đọc được chi tiết đường và điểm qua sông.</p>}
        <p className="muted">Số liệu phơi nhiễm tiềm năng theo đánh giá tại mốc đang xem.</p>
        <div className="role-actions">
          <button type="button" onClick={openImpact}>Xem tác động và KG</button>
          <button type="button" onClick={route}>So sánh tuyến sơ tán</button>
        </div>
      </section>}
      <details className="role-card">
        <summary>{areas.length ? priorityAreaCount + " xã, phường giao vùng ưu tiên" : "Xã, phường giao vùng cần rà soát"}</summary>
        {report.loading ? <p role="status">Đang đọc thống kê theo địa bàn…</p> : areas.length ? <>
          <p className="muted">Ranh hành chính snapshot {report.data?.briefing?.admin_snapshot}
            {report.data?.briefing?.admin_is_release_pinned ? " · Theo release" : " · Phiên bản hiện hành"}.</p>
          {canExport && report.download && <a href={report.download}>Tải thống kê theo xã, phường (CSV)</a>}
          <ul className="officer-basins" aria-label="Xã, phường theo mức ưu tiên">
            {areas.filter(area => !term || folddiacritics(area.name ?? area.admin_id).includes(term)).map(area => <li key={area.admin_id}>
              <button type="button" onClick={() => choose(area.priority_basin_ids?.[0] ?? area.basin_ids[0])}
                aria-pressed={area.basin_ids.includes(basin)}>
                <strong>{area.name ?? area.admin_id}</strong>
                <span>{area.priority_count} ưu tiên · {area.monitor_count} theo dõi · {area.unknown_count} thiếu dữ liệu</span>
              </button>
            </li>)}
          </ul>
        </> : <p>Chưa có thống kê giao lưu vực và xã, phường ở mốc này.</p>}
      </details>
      <details className="role-card" open={!!accessGroup}>
        <summary>Khả năng tiếp cận{groups.length ? " · " + groups.length + " nhóm đích" : ""}</summary>
        {groups.length ? <>
          <label>Nhóm đích trên bản đồ <select value={accessGroup} onChange={event => setAccessGroup(event.target.value)}>
            <option value="">Chọn nhóm đích</option>
            {groups.map(group => <option key={group} value={group}>{group.replace("healthcare", "Cơ sở y tế").replace("shelter", "Điểm trú ẩn")}</option>)}
          </select></label>
          {panelAccess?.rows.filter(row => row.destination_group + "/" + row.vehicle_profile_id === accessGroup).map(row =>
            <p key={row.access_status}>{accessLabels[row.access_status] ?? row.access_status} · <strong>{number.format(row.settlement_count)}</strong> điểm dân cư</p>)}
          {panelAccess?.map_truncated && <p className="muted">Bản đồ hiện một phần điểm. Số lượng trong bảng đọc từ toàn bộ kết quả của nhóm.</p>}
          {accessGroup && <p className="muted">Bản đồ ghim các điểm cần đối chiếu. Rê hoặc chạm vị trí để xem lý do theo kết quả cùng release.</p>}
        </> : <p>{report.loading ? "Đang đọc khả năng tiếp cận…" : "Chưa có kết quả khả năng tiếp cận cho release này."}</p>}
      </details>
      <p className="muted">{filtered.length} / {rows.length} lưu vực trong danh sách</p>
      {filtered.length ? <ul className="officer-basins">
        {filtered.map(row => <li key={row.basin_id}><button type="button" onClick={() => choose(row.basin_id)}
          aria-pressed={row.basin_id === basin}>
          <span><strong>{row.place ?? `Lưu vực ${row.basin_id}`}</strong>
            {row.place && <small>Lưu vực {row.basin_id}</small>}</span>
          <span style={{ color: themeTextColor(levels[row.level].color) }}>{levels[row.level].label}
            {previousLevels?.[row.basin_id] && previousLevels[row.basin_id] !== row.level && <small>Vừa đổi mức</small>}</span>
        </button></li>)}
      </ul> : <p>Không có lưu vực phù hợp với bộ lọc.</p>}
    </>}
  </section>;
}
