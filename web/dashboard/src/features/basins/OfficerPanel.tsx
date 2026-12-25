import { useEffect, useMemo, useState } from "react";
import { ChevronRight, Download, MapPin } from "lucide-react";
import { listEvents, type BasinDetail, type BasinLayer, type HistoricalEvent, type Priority } from "../../api/client";
import { themeTextColor } from "../../state/theme";
import { eventName } from "../replay/Events";
import { folddiacritics, within, type Place } from "./geography";
import type { PriorityFilter } from "./Overview";
import { basinPriority, levels } from "./priority";
import { accessColors, accessLabels, type AreaRow, type useOfficerRelease } from "./useOfficerRelease";
import "./officer.css";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const eventDate = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", day: "2-digit", month: "2-digit", year: "numeric",
});
const eventMonth = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", month: "2-digit", year: "numeric",
});
const floodTypes = new Set(["flash_flood", "flood", "inundation", "debris_flow", "river_flood"]);
const areaLevels = ["PRIORITY_REVIEW", "MONITOR", "NOT_FLAGGED", "UNKNOWN"] as const;
const groupNames: Record<string, string> = {
  healthcare: "Cơ sở y tế", shelter: "Điểm trú ẩn", evacuation_verified: "Điểm sơ tán đã xác minh",
};
const vehicleNames: Record<string, string> = { car: "Ô tô", motorcycle: "Xe máy", walk: "Đi bộ" };

function groupName(key: string) {
  const [group, vehicle] = key.split("/");
  return `${groupNames[group] ?? group} · ${vehicleNames[vehicle] ?? vehicle}`;
}

function formatEventTime(event: HistoricalEvent, localTime: (stamp: string) => string) {
  if (!event.start_time || event.time_precision === "unknown") return "Chưa rõ thời điểm";
  if (event.time_precision === "month") return eventMonth.format(new Date(event.start_time));
  if (event.time_precision === "day") return eventDate.format(new Date(event.start_time));
  if (event.time_precision === "range" && event.end_time) {
    return localTime(event.start_time) + " – " + localTime(event.end_time);
  }
  return localTime(event.start_time);
}

function FloodHistory({ scope, openEvent, localTime }: {
  scope: string;
  openEvent: (event: string) => void;
  localTime: (stamp: string) => string;
}) {
  const [state, setState] = useState<{ scope: string; events?: HistoricalEvent[]; error?: boolean }>();
  useEffect(() => {
    const controller = new AbortController();
    listEvents(scope, controller.signal)
      .then(({ events }) => {
        if (!controller.signal.aborted) {
          setState({ scope, events: events.filter(event => floodTypes.has(event.event_type)).slice(0, 5) });
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setState({ scope, error: true });
      });
    return () => controller.abort();
  }, [scope]);
  const current = state?.scope === scope ? state : undefined;
  return <section className="role-card officer-section" aria-label="Sự kiện lũ đã ghi nhận">
    <div className="officer-section-title">
      <h3>Sự kiện lũ đã ghi nhận</h3>
      <button type="button" className="officer-link" onClick={() => openEvent("")}>Xem danh mục <ChevronRight size={15} /></button>
    </div>
    {!current ? <p role="status">Đang tải hồ sơ sự kiện…</p> : current.error
      ? <p role="status">Chưa đọc được hồ sơ sự kiện.</p> : !current.events?.length
        ? <p className="muted">Chưa có hồ sơ lũ đã duyệt trong phạm vi này.</p>
        : <ul className="officer-basins">
          {current.events.map(event => <li key={event.flood_event_id}>
            <button type="button" onClick={() => openEvent(event.flood_event_id)}>
              <span><strong>{eventName(event)}</strong><small>{formatEventTime(event, localTime)}</small></span>
              <span>{event.basins} lưu vực<small>{event.footprint_verified ? "Đã xác minh phạm vi" : "Ghi nhận vị trí"}
                {event.replay_runs?.length ? " · Có phát lại" : ""}</small></span>
            </button>
          </li>)}
        </ul>}
  </section>;
}

function AreaBreakdown({ area }: { area: AreaRow }) {
  const countByLevel = {
    PRIORITY_REVIEW: area.priority_count,
    MONITOR: area.monitor_count,
    NOT_FLAGGED: area.not_flagged_count ?? Math.max(
      0, area.basin_ids.length - area.priority_count - area.monitor_count - area.unknown_count,
    ),
    UNKNOWN: area.unknown_count,
  };
  const total = Math.max(area.basin_ids.length, 1);
  return <div className="officer-area-breakdown">
    <div className="officer-status-bar" aria-hidden="true">
      {areaLevels.map(level => countByLevel[level] > 0 && <span key={level} style={{
        width: `${100 * countByLevel[level] / total}%`, background: levels[level].color,
      }} />)}
    </div>
    <small>{area.priority_count} ưu tiên · {area.monitor_count} theo dõi · {area.unknown_count} thiếu dữ liệu</small>
  </div>;
}

function AccessSummary({ report, accessGroup, setAccessGroup }: {
  report: ReturnType<typeof useOfficerRelease>;
  accessGroup: string;
  setAccessGroup: (group: string) => void;
}) {
  const panel = report.data?.accessibility;
  const groups = [...new Set(panel?.rows.map(row => row.destination_group + "/" + row.vehicle_profile_id))];
  const [selected, select] = useState("");
  const active = groups.includes(accessGroup) ? accessGroup : "";
  const group = active || (groups.includes(selected) ? selected : groups[0]);
  const rows = (panel?.rows ?? []).filter(row => row.destination_group + "/" + row.vehicle_profile_id === group)
    .sort((a, b) => Object.keys(accessLabels).indexOf(a.access_status) - Object.keys(accessLabels).indexOf(b.access_status));

  return <section className="role-card officer-section" aria-label="Khả năng tiếp cận">
    <h3>Khả năng tiếp cận</h3>
    <p>So sánh đường từ điểm dân cư đến cơ sở y tế, nơi trú ẩn hoặc điểm sơ tán trước và sau khi áp dụng gián đoạn trong bản đánh giá.</p>
    {groups.length ? <>
      <div className="officer-access-actions role-filters">
        <label>Nhóm đích <select value={group} onChange={event => {
          select(event.target.value);
          if (active) setAccessGroup(event.target.value);
        }}>
          {groups.map(value => <option key={value} value={value}>{groupName(value)}</option>)}
        </select></label>
        <button type="button" aria-pressed={Boolean(active)} onClick={() => setAccessGroup(active ? "" : group)}>
          <MapPin size={15} />{active ? "Ẩn điểm trên bản đồ" : "Hiện điểm trên bản đồ"}
        </button>
      </div>
      <dl className="officer-access-totals">
        {rows.map(row => <div key={row.access_status}>
          <dt><i style={{ background: accessColors[row.access_status] }} />
            {accessLabels[row.access_status] ?? row.access_status}</dt>
          <dd>{number.format(row.settlement_count)}</dd>
          {row.access_status === "DETOUR" && row.compared_eta_count && row.median_delta_travel_time_s != null
            ? <small>Chênh ETA trung vị {row.median_delta_travel_time_s > 0 ? "+" : ""}
              {number.format(row.median_delta_travel_time_s / 60)} phút ({row.compared_eta_count} điểm có đủ ETA)</small>
            : null}
        </div>)}
      </dl>
      <p className="muted">“Có thể mất tiếp cận” nghĩa là mạng cơ sở có đường đi nhưng bản gián đoạn không còn tuyến phù hợp. “Mạng nền đã thiếu kết nối” và “Chưa đủ căn cứ” cần rà soát riêng.</p>
      {panel?.map_truncated && <p className="muted">Bản đồ hiện một phần điểm. Thống kê vẫn đọc toàn bộ kết quả của nhóm.</p>}
    </> : <p className="muted">{report.loading ? "Đang đọc khả năng tiếp cận…" : "Chưa có kết quả khả năng tiếp cận cho mốc này."}</p>}
  </section>;
}

export function OfficerPanel({ layer, places, basin, impact, loadingImpact, impactError, localTime, filter,
                               onFilter, choose, openImpact, route, report, canExport, accessGroup, setAccessGroup,
                               previousLevels, scope, openEvent, communeBasins }: {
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
  scope: string;
  openEvent: (id: string) => void;
  communeBasins?: ReadonlySet<string>;
}) {
  const [query, setQuery] = useState("");
  const [areaId, selectArea] = useState("");
  const [tab, selectTab] = useState<"commune" | "basin">("commune");
  const rows = useMemo(() => (layer?.features ?? []).map(feature => ({
    ...feature.properties,
    level: basinPriority(feature.properties),
    place: places.find(place => within(place.geometry.coordinates, feature))?.properties.name,
  })).sort((a, b) => (a.priority_rank ?? Infinity) - (b.priority_rank ?? Infinity) ||
    a.basin_id.localeCompare(b.basin_id)), [layer, places]);
  const term = folddiacritics(query.trim());
  const scopeRows = communeBasins ? rows.filter(row => communeBasins.has(row.basin_id)) : rows;
  const filtered = scopeRows.filter(row => (filter === "ALL" || row.level === filter) &&
    folddiacritics(`${row.basin_id} ${row.place ?? ""}`).includes(term));
  const selected = rows.find(row => row.basin_id === basin);
  const areas = report.data?.briefing?.rows ?? [];
  const area = areas.find(row => row.admin_id === areaId && row.basin_ids.includes(basin))
    ?? areas.find(row => row.basin_ids.includes(basin));
  const foundAreas = areas.filter(row => {
    const fits = filter === "ALL" || (filter === "PRIORITY_REVIEW" && row.priority_count > 0) ||
      (filter === "MONITOR" && row.monitor_count > 0) || (filter === "UNKNOWN" && row.unknown_count > 0) ||
      (filter === "NOT_FLAGGED" && (row.not_flagged_count ??
        row.basin_ids.length - row.priority_count - row.monitor_count - row.unknown_count) > 0);
    return fits && folddiacritics(row.name ?? row.admin_id).includes(term);
  });
  const changed = previousLevels && rows.filter(row => previousLevels[row.basin_id] && previousLevels[row.basin_id] !== row.level);
  const priorityAreaCount = areas.filter(row => row.priority_count > 0).length;
  const monitoringAreas = areas.filter(row => row.priority_count === 0 && row.monitor_count > 0).length;
  const priorityCount = rows.filter(row => row.level === "PRIORITY_REVIEW").length;
  const unknownCount = rows.filter(row => row.level === "UNKNOWN").length;
  const exportReady = canExport && layer && report.download && areas.length > 0;

  function focusBasin(id: string) {
    if (filter !== "ALL" && rows.find(row => row.basin_id === id)?.level !== filter) onFilter("ALL");
    choose(id);
  }

  return <section className="role-panel officer-panel" aria-label="Tổng hợp nguy cơ và tác động">
    <header className="officer-header">
      <h2>Tổng hợp nguy cơ và tác động</h2>
      {layer && <p className="muted">{localTime(layer.target_time)} · UTC+7 · Cửa sổ 3 giờ</p>}
      {canExport && (exportReady
        ? <a className="officer-export" href={report.download} download><Download size={16} /> Xuất báo cáo theo xã/phường (CSV)</a>
        : <><button type="button" className="officer-export" disabled><Download size={16} /> Xuất báo cáo CSV</button>
          <small className="muted">Cần bản công bố có thống kê địa bàn để xuất báo cáo.</small></>)}
    </header>
    {!layer ? <p role="status">Chưa có đánh giá còn hiệu lực cho mốc đang xem. Chọn một mốc hồi cứu để xem báo cáo đã công bố.</p> : <>
      <dl className="role-metrics officer-kpis" aria-label="Thống kê toàn tỉnh">
        <div className="officer-kpi-review"><dt>Xã/phường giao vùng ưu tiên</dt>
          <dd>{areas.length ? number.format(priorityAreaCount) : "—"}</dd></div>
        <div className="officer-kpi-monitor"><dt>Xã/phường mức theo dõi</dt>
          <dd>{areas.length ? number.format(monitoringAreas) : "—"}</dd></div>
        <div className="officer-kpi-review"><dt>Lưu vực ưu tiên rà soát</dt><dd>{number.format(priorityCount)}</dd></div>
        <div><dt>Lưu vực thiếu dữ liệu</dt><dd>{number.format(unknownCount)}</dd></div>
      </dl>
      {changed && <p className="muted">{changed.length} lưu vực đổi mức so với mốc phát lại trước.</p>}
      <section className="role-card officer-section" aria-label="Thống kê địa bàn">
        <h3>Địa bàn cần xem xét</h3>
        <div className="window-tabs" role="group" aria-label="Đơn vị tổng hợp">
          <button type="button" aria-pressed={tab === "commune"} onClick={() => { selectTab("commune"); setQuery(""); }}>Xã/phường</button>
          <button type="button" aria-pressed={tab === "basin"} onClick={() => { selectTab("basin"); setQuery(""); }}>Lưu vực</button>
        </div>
        <div className="role-filters">
          <label>Mức ưu tiên<select value={filter} onChange={event => onFilter(event.target.value as PriorityFilter)}>
            <option value="ALL">Tất cả mức</option>
            {Object.entries(levels).map(([key, level]) => <option key={key} value={key}>{level.label}</option>)}
          </select></label>
          <label>Tìm trong danh sách<input type="search" value={query} placeholder={tab === "commune" ? "Tên xã/phường" : "Địa danh hoặc mã lưu vực"}
            onChange={event => setQuery(event.target.value)} /></label>
        </div>
        {tab === "commune" ? (
          report.loading ? <p role="status">Đang đọc thống kê theo địa bàn…</p> : !areas.length
            ? <p className="muted">Chưa có thống kê xã/phường ở mốc này.</p> : <>
              <p className="muted">{foundAreas.length}/{areas.length} xã/phường. Một lưu vực có thể giao nhiều xã. Các cột đếm lưu vực giao địa bàn.</p>
              {foundAreas.length ? <ul className="officer-basins officer-areas" aria-label="Xã, phường theo mức ưu tiên">
                {foundAreas.map(row => <li key={row.admin_id}>
                  <button type="button" onClick={() => {
                    const matches = row.basin_ids.find(id => rows.find(item => item.basin_id === id)?.level === filter);
                    const focus = matches ?? row.priority_basin_ids?.[0] ?? row.monitor_basin_ids?.[0] ?? row.basin_ids[0];
                    if (focus) { selectArea(row.admin_id); focusBasin(focus); }
                  }} aria-pressed={area?.admin_id === row.admin_id}>
                    <span><strong>{row.name ?? row.admin_id}</strong><AreaBreakdown area={row} /></span>
                    <ChevronRight size={16} aria-hidden="true" />
                  </button>
                </li>)}
              </ul> : <p>Không có xã/phường phù hợp với bộ lọc.</p>}
              {area && <div className="officer-area-focus">
                <strong>Lưu vực giao {area.name ?? area.admin_id}</strong>
                <div className="officer-area-basin-list">
                  {area.basin_ids.map(id => <button type="button" key={id} onClick={() => focusBasin(id)}
                    aria-pressed={id === basin}>{id}</button>)}
                </div>
              </div>}
              {report.data?.briefing?.admin_snapshot && <small className="muted">Địa giới {report.data.briefing.admin_is_release_pinned
                ? "theo bản công bố" : "phiên bản hiện hành"} · snapshot {report.data.briefing.admin_snapshot}</small>}
            </>
        ) : <>
          <p className="muted">{filtered.length}/{scopeRows.length} lưu vực phù hợp</p>
          {filtered.length ? <ul className="officer-basins" aria-label="Lưu vực theo mức ưu tiên">
            {filtered.map(row => <li key={row.basin_id}><button type="button" onClick={() => choose(row.basin_id)}
              aria-pressed={row.basin_id === basin}>
              <span><strong>{row.place ?? `Lưu vực ${row.basin_id}`}</strong>
                {row.place && <small>Lưu vực {row.basin_id}</small>}</span>
              <span style={{ color: themeTextColor(levels[row.level].color) }}>{levels[row.level].label}</span>
            </button></li>)}
          </ul> : <p>Không có lưu vực phù hợp với bộ lọc.</p>}
        </>}
      </section>
      {selected && <section className="role-card officer-section" aria-label="Phơi nhiễm của lưu vực đã chọn">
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
        <p className="muted">Số liệu phơi nhiễm tiềm năng ở mốc đang xem.</p>
        <div className="role-actions">
          <button type="button" onClick={openImpact}>Xem tác động và KG</button>
          <button type="button" onClick={route}>So sánh tuyến sơ tán</button>
        </div>
      </section>}
    </>}
    <AccessSummary report={report} accessGroup={accessGroup} setAccessGroup={setAccessGroup} />
    <FloodHistory scope={scope} openEvent={openEvent} localTime={localTime} />
  </section>;
}
