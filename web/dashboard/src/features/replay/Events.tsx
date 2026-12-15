import { useEffect, useState } from "react";
import { listEvents, loadEvent, type EventDetail, type HistoricalEvent } from "../../api/client";

const names: Record<string, string> = {
  flash_flood: "Lũ quét", flood: "Lũ", inundation: "Ngập", landslide: "Sạt lở",
  debris_flow: "Lũ bùn đá", river_flood: "Lũ sông",
};

export function eventName(event: HistoricalEvent) {
  return names[event.event_type] ?? event.event_type;
}

export function Events({ scope, initial, localTime, onReplay, onChoose }: {
  scope: string; initial: string; localTime: (value: string) => string;
  onReplay: (id: string) => void; onChoose: (eventId: string) => void;
}) {
  const [catalog, setCatalog] = useState<HistoricalEvent[] | null>(null);
  const [selected, setSelected] = useState(initial);
  const [state, setState] = useState<{ id: string; event?: EventDetail; error?: string } | null>(null);
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    listEvents(scope, controller.signal)
      .then(({ events }) => {
        if (!controller.signal.aborted) {
          setCatalog(events);
          setSelected((current) => current || events[0]?.flood_event_id || "");
        }
      })
      .catch(() => { if (!controller.signal.aborted) setError("Chưa đọc được danh mục sự kiện."); });
    return () => controller.abort();
  }, [scope]);
  useEffect(() => {
    if (!selected) return;
    const controller = new AbortController();
    loadEvent(scope, selected, "", controller.signal)
      .then((event) => { if (!controller.signal.aborted) setState({ id: selected, event }); })
      .catch(() => {
        if (!controller.signal.aborted) setState({ id: selected, error: "Chưa đọc được bằng chứng của sự kiện." });
      });
    return () => controller.abort();
  }, [scope, selected]);
  const detail = state?.id === selected ? state.event : null;
  const record = catalog?.find((event) => event.flood_event_id === selected);
  return <section className="events-page" aria-label="Sự kiện lũ lịch sử">
    <div className="overview-panel">
      <h2>Sự kiện lũ lịch sử</h2>
      {catalog == null && !error && <p role="status">Đang tải danh mục…</p>}
      {error && <p role="alert">{error}</p>}
      {catalog?.length === 0 && <p>Chưa có sự kiện đã duyệt.</p>}
      <ul className="event-list">{catalog?.map((event) => <li key={event.flood_event_id}>
        <button type="button" aria-pressed={selected === event.flood_event_id} onClick={() => {
          setSelected(event.flood_event_id);
          onChoose(event.flood_event_id);
        }}>
          <strong>{eventName(event)}</strong> · {event.start_time ? localTime(event.start_time) : "Chưa rõ ngày"}
          {event.replay_runs?.length ? " · Có phát lại" : ""}
        </button>
      </li>)}</ul>
    </div>
    <div className="overview-panel">
      <h2>{detail ? eventName(detail.event) : "Chi tiết sự kiện"}</h2>
      {selected && state?.id !== selected && <p role="status">Đang đọc bằng chứng…</p>}
      {state?.id === selected && state.error && <p role="alert">{state.error}</p>}
      {detail && <>
        <p>{detail.event.start_time ? localTime(detail.event.start_time) : "Thiếu giờ bắt đầu"}{" · "}
          {detail.event.end_time ? localTime(detail.event.end_time) : "Thiếu giờ kết thúc"}</p>
        <p className="muted">Độ chính xác thời gian: {detail.event.time_precision} · {
          detail.event.footprint_verified ? "Có footprint xác minh" : "Có thể chỉ xác định được địa danh"
        }</p>
        {!!record?.replay_runs?.length && <button type="button" onClick={() => onReplay(record.replay_runs![0])}>
          Mở phát lại trận này
        </button>}
        <h3>Bằng chứng</h3>
        {detail.evidence.map((source, index) => <article className="event-evidence" key={index}>
          <strong>{source.title || source.place_text || "Ghi nhận sự kiện"}</strong>
          {source.published_at && <p className="muted">Đăng lúc {localTime(source.published_at)}</p>}
          <p>{source.excerpt}</p>
          {source.source_url && <a href={source.source_url} target="_blank" rel="noreferrer">Đọc nguồn</a>}
        </article>)}
        <h3>Lưu vực liên quan ({detail.basins.length})</h3>
        <ul>{detail.basins.map((row) => <li key={row.basin_id + row.relation_type}>
          {row.basin_id} · {row.footprint_verified ? "Footprint xác minh" : "Đối chiếu vị trí"}
          {row.affected_area_km2 != null ? " · " + row.affected_area_km2.toLocaleString("vi-VN") + " km²" : ""}
        </li>)}</ul>
      </>}
    </div>
  </section>;
}
