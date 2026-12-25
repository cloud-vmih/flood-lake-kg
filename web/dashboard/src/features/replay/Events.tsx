import { folddiacritics } from "../basins/geography";
import { ReviewInbox } from "./ReviewInbox";
import { useEffect, useState } from "react";
import { listEvents, loadEvent, type EventDetail, type HistoricalEvent } from "../../api/client";

const names: Record<string, string> = {
  flash_flood: "Lũ quét",
  flood: "Lũ",
  inundation: "Ngập",
  landslide: "Sạt lở",
  debris_flow: "Lũ bùn đá",
  river_flood: "Lũ sông",
};
const precisionLabels: Record<string, string> = {
  day: "Ghi nhận theo ngày",
  range: "Ghi nhận theo khoảng thời gian",
  exact: "Có giờ ghi nhận",
  month: "Ghi nhận theo tháng",
};
const basinRelations: Record<string, string> = {
  admin_reference: "Vị trí tham chiếu theo địa giới xã/phường",
  point_location: "Vị trí tham chiếu theo điểm ghi nhận",
  footprint_intersection: "Giao với vùng ảnh hưởng đã xác minh",
};
const timePrecision = (event: HistoricalEvent) => precisionLabels[event.time_precision] ?? "Chưa rõ thời điểm";

export function eventName(event: HistoricalEvent) {
  return names[event.event_type] ?? event.event_type;
}

export function Events({
  scope,
  initial,
  localTime,
  onReplay,
  onChoose,
  onBasin,
  publicView = false,
  publicRead = false,
  canReview = !publicView,
  internalSession = false,
  canPublish = true,
}: {
  scope: string;
  initial: string;
  localTime: (value: string) => string;
  onReplay: (id: string) => void;
  onChoose: (eventId: string) => void;
  onBasin?: (basinId: string) => void;
  publicView?: boolean;
  publicRead?: boolean;
  canReview?: boolean;
  internalSession?: boolean;
  canPublish?: boolean;
}) {
  const [review, reviewing] = useState(false);
  const [refresh, refreshEvents] = useState(0);
  const [catalog, setCatalog] = useState<HistoricalEvent[] | null>(null);
  const [query, setQuery] = useState("");
  const term = folddiacritics(query.trim());
  const [year, setYear] = useState("");
  const [kind, setKind] = useState("");
  const [onlyReplay, toggleReplay] = useState(false);
  const [truncated, setTruncated] = useState(false);
  const yearOf = (row: HistoricalEvent) => (row.start_time ? localTime(row.start_time).slice(-4) : "");
  const filtered = (catalog ?? []).filter(
    (row) =>
      (!term || folddiacritics([eventName(row), row.flood_event_id, row.admin_name, row.admin_id].join(" ")).includes(term)) &&
      (!year || yearOf(row) === year) &&
      (!kind || row.event_type === kind) &&
      (!onlyReplay || row.replay_runs?.length),
  );
  const [chosen, setSelected] = useState(initial);
  const selected =
    term || year || kind || onlyReplay
      ? (filtered.find((row) => row.flood_event_id === chosen)?.flood_event_id ??
        filtered[0]?.flood_event_id ??
        "")
      : chosen;
  function when(event: HistoricalEvent) {
    if (!event.start_time || event.time_precision === "unknown") return "Chưa rõ ngày";
    const start = localTime(event.start_time);
    if (event.time_precision === "month") return start.slice(-7);
    if (event.time_precision === "day") return start.slice(6);
    if (!event.end_time) return start;
    return event.time_precision === "range" && event.end_time
      ? start + " – " + localTime(event.end_time)
      : start;
  }
  const [state, setState] = useState<{ id: string; event?: EventDetail; error?: string } | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    setError("");
    const controller = new AbortController();
    listEvents(scope, controller.signal, publicRead)
      .then(({ events, truncated }) => {
        if (!controller.signal.aborted) {
          setCatalog(events);
          setTruncated(truncated);
          setSelected((current) => current || events[0]?.flood_event_id || "");
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setError("Chưa đọc được danh mục sự kiện.");
      });
    return () => controller.abort();
  }, [scope, refresh, publicRead]);
  useEffect(() => {
    if (!selected) return;
    const controller = new AbortController();
    loadEvent(scope, selected, "", controller.signal, publicRead)
      .then((event) => {
        if (!controller.signal.aborted) setState({ id: selected, event });
      })
      .catch(() => {
        if (!controller.signal.aborted)
          setState({ id: selected, error: "Chưa đọc được bằng chứng của sự kiện." });
      });
    return () => controller.abort();
  }, [scope, selected, refresh, publicRead]);
  const detail = state?.id === selected ? state.event : null;
  const record = catalog?.find((event) => event.flood_event_id === selected);
  if (review)
    return (
      <ReviewInbox
        internalSession={internalSession}
        canPublish={canPublish}
        close={() => {
          reviewing(false);
          refreshEvents((n) => n + 1);
        }}
        events={catalog ?? []}
      />
    );
  return (
    <section className="events-page" aria-label="Sự kiện lũ lịch sử">
      <div className="overview-panel">
        <h2>{publicView ? "Danh sách sự kiện" : "Sự kiện lũ lịch sử"}</h2>
        {canReview && <button className="review-open" onClick={() => reviewing(true)}>
          Duyệt bằng chứng
        </button>}
        <div className="event-filters">
          {publicView && <input type="search" aria-label="Tìm sự kiện" value={query}
            onChange={e => setQuery(e.target.value)} placeholder="Tìm loại lũ, xã/phường hoặc mã sự kiện…" />}
          <select aria-label="Năm xảy ra" value={year} onChange={(e) => setYear(e.target.value)}>
            <option value="">Mọi năm</option>
            {Array.from(new Set(catalog?.map(yearOf).filter(Boolean))).map((y) => (
              <option key={y}>{y}</option>
            ))}
          </select>
          <select aria-label="Loại sự kiện" value={kind} onChange={(e) => setKind(e.target.value)}>
            <option value="">Mọi loại sự kiện</option>
            {Array.from(new Set(catalog?.map((row) => row.event_type))).map((k) => (
              <option key={k} value={k}>
                {names[k] ?? k}
              </option>
            ))}
          </select>
          <label>
            <input type="checkbox" checked={onlyReplay} onChange={(e) => toggleReplay(e.target.checked)} /> Có
            bản phát lại
          </label>
        </div>
        {catalog && (
          <p className="muted">
            {filtered.length} kết quả{truncated ? " trong 50 hồ sơ gần nhất" : ""}
          </p>
        )}
        {catalog == null && !error && <p role="status">Đang tải danh mục…</p>}
        {error && <p role="alert">{error}</p>}
        {catalog?.length === 0 && <p>Chưa có sự kiện đã duyệt.</p>}
        <ul className="event-list">
          {filtered.map((event) => (
            <li key={event.flood_event_id}>
              <button
                type="button"
                aria-pressed={selected === event.flood_event_id}
                onClick={() => {
                  setSelected(event.flood_event_id);
                  onChoose(event.flood_event_id);
                }}
              >
                <strong>{eventName(event)}</strong>
                {publicView && <small className="event-id">{event.flood_event_id}</small>}
                <span>{event.admin_name || event.admin_id || "Chưa xác định xã/phường"}</span>
                <span>Thời gian xảy ra · {when(event)}{event.start_time && " (UTC+7)"}</span>
                <small>{timePrecision(event)}</small>
                <small>{event.basins} lưu vực liên quan</small>
                {event.replay_runs?.length ? " · Có phát lại" : ""}
              </button>
            </li>
          ))}
        </ul>
      </div>
      <div key={selected} className="overview-panel event-detail">
        <h2>{detail ? eventName(detail.event) : "Chi tiết sự kiện"}</h2>
        {selected && state?.id !== selected && <p role="status">Đang đọc bằng chứng…</p>}
        {state?.id === selected && state.error && <p role="alert">{state.error}</p>}
        {!selected && catalog && <p>Không có hồ sơ phù hợp. Hãy thay đổi bộ lọc.</p>}
        {detail && (
          <>
            <p className="event-date">Thời gian xảy ra · {when(detail.event)}{detail.event.start_time && " (UTC+7)"}</p>
            <p>{detail.event.admin_name || detail.event.admin_id || "Chưa xác định xã/phường"} · {timePrecision(detail.event)}</p>
            <p className="muted">
              {detail.event.footprint_verified
                ? "Đã xác minh phạm vi ảnh hưởng"
                : "Chưa xác minh ranh giới vùng ảnh hưởng"}
            </p>
            {detail.event_snapshot_id && !publicRead && <p className="muted">
              Phiên bản hồ sơ {detail.event.event_revision} · Snapshot Silver {detail.event_snapshot_id}
            </p>}
            {!!record?.replay_runs?.length && (
              <button type="button" onClick={() => onReplay(record.replay_runs![0])}>
                Mở phát lại trận này
              </button>
            )}
            <h3>Lưu vực liên quan ({detail.basins.length})</h3>
            {detail.basins.length > 0 ? <ul>
              {detail.basins.map((row) => (
                <li key={row.basin_id + row.relation_type}>
                  <a href={`/basins/${encodeURIComponent(row.basin_id)}`} onClick={(event) => {
                    if (!onBasin || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
                    event.preventDefault();
                    onBasin(row.basin_id);
                  }}>{row.basin_id}</a>
                  {" · "}{basinRelations[row.relation_type] ?? row.relation_type}
                  {row.confidence != null &&
                    " · Độ tin cậy " + row.confidence.toLocaleString("vi-VN", { maximumFractionDigits: 2 })}
                  {row.footprint_verified && row.affected_area_km2 != null
                    ? " · " + row.affected_area_km2.toLocaleString("vi-VN") + " km²"
                    : ""}
                </li>
              ))}
            </ul> : <p>Chưa có liên kết lưu vực cho phạm vi đang xem.</p>}
            <h3>Bằng chứng</h3>
            {detail.evidence.map((source, index) => (
              <article className="event-evidence" key={index}>
                <strong>{source.title || source.place_text || "Ghi nhận sự kiện"}</strong>
                {source.place_text && <p className="event-place">Địa bàn của bằng chứng · {source.place_text}</p>}
                {source.published_at && <p className="muted">Đăng bài · {localTime(source.published_at)} (UTC+7)</p>}
                {source.excerpt && <p>{source.excerpt}</p>}
                {source.source_url && (
                  <a href={source.source_url} target="_blank" rel="noreferrer">
                    Đọc nguồn
                  </a>
                )}
              </article>
            ))}
            {!publicView && <EventGraph
              key={detail.event.flood_event_id + detail.event.event_revision + scope}
              scope={scope}
              event={detail.event}
            />}
          </>
        )}
      </div>
    </section>
  );
}

type GraphResult =
  | {
      status: "OK";
      graph_version: string;
      documents: string[];
      basins: { basin_id: string; relation: string }[];
    }
  | { status: "PENDING" | "UNAVAILABLE" };

function EventGraph({ scope, event }: { scope: string; event: HistoricalEvent }) {
  const [graph, show] = useState<GraphResult | null>(null);
  const [busy, lock] = useState(false);
  async function open() {
    lock(true);
    try {
      const query = new URLSearchParams({ scope_id: scope, revision: String(event.event_revision) });
      const response = await fetch(
        "/api/v1/events/" + encodeURIComponent(event.flood_event_id) + "/graph?" + query,
      );
      if (!response.ok) throw Error();
      show(await response.json());
    } catch {
      show({ status: "UNAVAILABLE" });
    } finally {
      lock(false);
    }
  }
  return (
    <section>
      <button className="review-open" disabled={busy} onClick={open}>
        {busy ? "Đang truy vấn…" : "Xem liên kết trên đồ thị tri thức"}
      </button>
      {graph?.status === "PENDING" && <p>Đồ thị chưa đồng bộ phiên bản sự kiện này.</p>}
      {graph?.status === "UNAVAILABLE" && <p>Chưa kết nối được đồ thị. Thử lại sau.</p>}
      {graph?.status === "OK" && (
        <>
          <p className="muted" title={graph.graph_version}>
            KG · {graph.graph_version.slice(0, 12)} · Sự kiện phiên bản {event.event_revision}
          </p>
          <ul>
            {graph.documents.map((title) => (
              <li key={title}>
                {title} → đề cập → {eventName(event)}
              </li>
            ))}
            {graph.basins.map((b) => (
              <li key={b.basin_id + b.relation}>
                {eventName(event)} → {b.relation === "AFFECTS" ? "ảnh hưởng đã xác minh" : "đối chiếu vị trí"}{" "}
                → {b.basin_id}
              </li>
            ))}
          </ul>
          {!graph.documents.length && !graph.basins.length && <p>Chưa có liên kết.</p>}
        </>
      )}
    </section>
  );
}
