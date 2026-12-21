import { useEffect, useState } from "react";
import type { HistoricalEvent } from "../../api/client";
import "./review.css";

type Item = {
  mention_id: string;
  document_id: string;
  document_version: string;
  evidence_text_hash: string;
  title: string;
  source_url?: string;
  evidence_text: string;
  content_text: string;
  event_type: string;
  start_time?: string;
  end_time?: string;
  admin_id?: string;
  suggested_admin_id?: string;
  suggestion_source?: "evidence" | "article";
  published_at?: string;
  time_precision: string;
  quality_rule_ids: string[];
  place_text?: string;
  damage_value?: number;
  casualties?: number;
  affected_population?: number;
};
type Inbox = {
  items: Item[];
  more: boolean;
  communes: { id: string; name: string }[];
  history: { mention_id: string; reviewed_at: string; reviewer: string; action: string; note: string }[];
};
const path = "/api/v1/flood-reviews";
const local = (v?: string) => (v ? new Date(Date.parse(v) + 7 * 3600000).toISOString().slice(0, 16) : "");
const types: Record<string, string> = {
  flash_flood: "Lũ quét",
  flood: "Lũ",
  river_flood: "Lũ sông",
  inundation: "Ngập",
};
const numeric = (v: FormDataEntryValue | null) => (v ? Number(v) : null);
const reason: Record<string, string> = {
  mention_time_unknown: "Chưa rõ giờ",
  mention_place_ambiguous: "Cần xác định xã",
  mention_units_ambiguous: "Cần kiểm tra thiệt hại",
  news_independent_review_pending: "Tin báo chưa xác minh",
};

type Publication = {
  state: "empty" | "ready" | "queued" | "running" | "paused" | "failed" | "success";
  batch?: string;
  run_id?: string;
};

const statusText: Record<Publication["state"], string> = {
  empty: "Chưa có quyết định nào được lưu.",
  ready: "Áp dụng các quyết định đã lưu vào Silver, gồm cả các đoạn bị loại.",
  paused: "DAG flood_news_collection đang tạm dừng. Bật lại trong Airflow rồi kiểm tra trạng thái.",
  queued: "Đang chờ Airflow chạy hai bước Silver…",
  running: "Silver đang xử lý. Các quyết định lưu thêm sẽ dành cho lượt sau.",
  success: "Silver đã xử lý xong. Quay lại Sự kiện lịch sử để xem hồ sơ đã cập nhật.",
  failed: "Lượt công bố thất bại. Các quyết định vẫn được lưu. Bạn có thể thử lại.",
};

function PublishReviews({ token, busy }: { token: string; busy: boolean }) {
  const [publication, setPublication] = useState<Publication>();
  const [error, setError] = useState("");
  const [sending, send] = useState(false);
  const [check, refresh] = useState(0);
  const running = publication?.state === "queued" || publication?.state === "running";
  const canPublish = publication?.state === "ready" || publication?.state === "failed";

  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    async function status() {
      try {
        const response = await fetch(path + "/publication", {
          headers: { Authorization: "Bearer " + token },
          cache: "no-store",
          signal: controller.signal,
        });
        const data = await response.json();
        if (!response.ok) throw new Error(data.detail || "Chưa đọc được trạng thái công bố.");
        if (controller.signal.aborted) return;
        setPublication(data);
        setError("");
        if (data.state === "queued" || data.state === "running") timer = window.setTimeout(status, 15000);
      } catch (e) {
        if (!controller.signal.aborted) setError(e instanceof Error ? e.message : "Lỗi kết nối.");
      }
    }
    void status();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [token, check]);

  async function publish() {
    if (!canPublish || busy || sending || !publication?.batch) return;
    send(true);
    try {
      const response = await fetch(path + "/publication", {
        method: "POST",
        headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
        body: JSON.stringify({
          batch: publication.batch,
          retry_of: publication.state === "failed" ? publication.run_id : undefined,
        }),
      });
      const result = await response.json();
      if (!response.ok)
        throw new Error(
          typeof result.detail === "string" ? result.detail : "Không gửi được yêu cầu công bố.",
        );
      setPublication(result);
      setError("");
      if (result.state === "queued" || result.state === "running") refresh((n) => n + 1);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Kiểm tra lại kết nối Airflow.");
    } finally {
      send(false);
    }
  }

  return (
    <div className="review-publish">
      <button className="accept" disabled={busy || sending || !canPublish || !!error} onClick={publish}>
        {sending
          ? "Đang gửi yêu cầu…"
          : publication?.state === "failed"
            ? "Thử công bố lại"
            : "Công bố các quyết định đã duyệt"}
      </button>
      <p role="status">
        {error || (publication ? statusText[publication.state] : "Đang kiểm tra trạng thái…")}
      </p>
      {publication?.run_id && (
        <small title={publication.run_id}>
          Lượt chạy {publication.run_id.slice(0, 16)}…{publication.run_id.slice(-4)}
        </small>
      )}
      {(error || running || publication?.state === "paused") && (
        <button disabled={sending} onClick={() => refresh((n) => n + 1)}>
          Kiểm tra lại
        </button>
      )}
    </div>
  );
}

export function ReviewInbox({ close, events, internalSession = false, canPublish = true }: {
  close: () => void; events: HistoricalEvent[]; internalSession?: boolean; canPublish?: boolean;
}) {
  const [token, key] = useState("");
  const [reviewer, by] = useState("");
  const [queue, set] = useState<Inbox>();
  const [index, select] = useState(0);
  const [offset, skip] = useState(0);
  const [message, notice] = useState("");
  const [busy, lock] = useState(false);
  const item = queue?.items[index];
  const headers = { ...(internalSession ? {} : { Authorization: "Bearer " + token.trim() }), "Content-Type": "application/json" };
  async function load(position: number) {
    lock(true);
    notice("");
    try {
      const response = await fetch(path + "?offset=" + position, { headers, cache: "no-store" });
      if (!response.ok)
        throw new Error(
          response.status === 403 ? "Kiểm tra quyền duyệt." : "Chưa đọc được dữ liệu Silver. Thử lại sau.",
        );
      set(await response.json());
      skip(position);
      select(0);
    } catch (e) {
      notice(e instanceof Error ? e.message : "Lỗi kết nối.");
    } finally {
      lock(false);
    }
  }
  async function save(form: HTMLFormElement, approve: boolean, quick = false) {
    if (!item || !queue || busy) return;
    const data = new FormData(form);
    const note = String(data.get("note") || "").trim();
    if ((!approve || note) && note.length < 3) {
      notice("Hãy ghi căn cứ ít nhất 3 ký tự khi loại đoạn trích hoặc để lại ghi chú.");
      return;
    }
    const { mention_id, document_id, document_version, evidence_text_hash } = item;
    const dayOnly = data.get("precision") === "day";
    const payload = {
      mention_id,
      document_id,
      document_version,
      evidence_text_hash,
      reviewer: internalSession ? "Tài khoản nội bộ" : reviewer.trim(),
      note,
      action: approve ? "approve" : "reject",
      ...(approve
        ? {
            admin_id: data.get("admin_id"),
            event_type: data.get("event_type"),
            precision: dayOnly ? "day" : data.get("end") ? "range" : "exact",
            start_time: data.get("start") + (dayOnly ? "T00:00:00+07:00" : ":00+07:00"),
            end_time: !dayOnly && data.get("end") ? data.get("end") + ":00+07:00" : null,
            merge_into: data.get("merge_into") || null,
            ...Object.fromEntries(
              ["latitude", "longitude", "casualties", "affected_population", "damage_value"].map((k) => [
                k,
                numeric(data.get(k)),
              ]),
            ),
          }
        : {}),
    };
    if (
      !quick &&
      !window.confirm(
        (approve ? "Xác nhận sự kiện" : "Loại đoạn trích") +
          "? Quyết định được lưu cố định cho phiên bản này.",
      )
    )
      return;
    lock(true);
    notice("");
    try {
      const response = await fetch(path, { method: "POST", headers, body: JSON.stringify(payload) });
      const result = await response.json();
      if (!response.ok) {
        notice(
          typeof result.detail === "string"
            ? result.detail
            : "Kiểm tra khoảng thời gian, tọa độ và các số liệu.",
        );
        return;
      }
      set({ ...queue, items: queue.items.filter((r) => r !== item), history: [result, ...queue.history] });
      select(0);
      notice("Đã lưu quyết định. Bạn có thể duyệt tiếp rồi công bố cả nhóm một lần.");
    } catch {
      notice("Chưa xác nhận được kết quả. Tải lại hàng đợi để kiểm tra.");
    } finally {
      lock(false);
    }
  }
  return (
    <section className="events-page review" aria-label="Duyệt bằng chứng lũ">
      <div className="overview-panel">
        <button onClick={close} disabled={busy}>
          ← Sự kiện lịch sử
        </button>
        <h2>Duyệt bằng chứng</h2>
        {!queue ? (
          <form
            onSubmit={(e) => {
              e.preventDefault();
              void load(0);
            }}
          >
            {!internalSession && <><label>
              Người duyệt
              <input required minLength={2} value={reviewer} onChange={(e) => by(e.target.value)} />
            </label>
            <label>
              Mã duyệt
              <input
                required
                type="password"
                autoComplete="off"
                value={token}
                onChange={(e) => key(e.target.value)}
              />
            </label></>}
            <button className="accept" disabled={busy || !internalSession && (reviewer.trim().length < 2 || !token.trim())}>
              Mở hàng đợi
            </button>
          </form>
        ) : (
          <>
            <p className="muted">
              {internalSession ? "Phiên nội bộ" : reviewer} · {queue.items.length} đoạn trích trên trang
            </p>
            {canPublish && <PublishReviews key={queue.history[0]?.mention_id ?? "new"} token={token.trim()} busy={busy} />}
            <div className="review-actions">
              <button disabled={busy || !offset} onClick={() => load(offset - 20)}>
                Trước
              </button>
              <button disabled={busy} onClick={() => load(0)}>
                Làm mới
              </button>
              <button disabled={busy || !queue.more} onClick={() => load(offset + queue.items.length)}>
                Sau
              </button>
            </div>
            <ul className="event-list">
              {queue.items.map((r, i) => (
                <li key={r.mention_id}>
                  <button
                    disabled={busy}
                    aria-pressed={index === i}
                    onClick={() => {
                      select(i);
                      notice("");
                    }}
                  >
                    <strong>{r.title || r.place_text || "Hồ sơ lịch sử"}</strong>
                    <small>{r.evidence_text.slice(0, 105)}…</small>
                  </button>
                </li>
              ))}
            </ul>
            <details>
              <summary>Quyết định gần đây ({queue.history.length})</summary>
              {queue.history.map((r) => (
                <article key={r.mention_id}>
                  <b>{r.action === "approve" ? "Duyệt" : "Loại"}</b> · {r.reviewer}
                  <p>
                    {local(r.reviewed_at).replace("T", " ")} · {r.mention_id.slice(0, 10)}
                  </p>
                  {r.note}
                </article>
              ))}
            </details>
          </>
        )}
        {busy && <p role="status">Đang xử lý…</p>}
        {message && (
          <p className="review-message" role="status">
            {message}
          </p>
        )}
      </div>
      <div className="overview-panel" key={item?.mention_id}>
        {!item ? (
          <>
            <h2>
              {queue ? "Chưa có đoạn trích chờ duyệt trên trang này" : "Kiểm tra trước khi đưa vào hồ sơ lũ"}
            </h2>
            <p className="muted">
              Đối chiếu bài gốc với thời gian và địa điểm xảy ra lũ. Ngày đăng bài có thể khác ngày xảy ra sự
              kiện. Xã chỉ là phạm vi tham chiếu.
            </p>
          </>
        ) : (
          <>
            <h2>{item.title || "Bằng chứng lịch sử"}</h2>
            <p className="muted">
              {item.published_at && "Đăng " + local(item.published_at).replace("T", " ") + " · "}
              {item.source_url && (
                <a target="_blank" rel="noreferrer" href={item.source_url}>
                  Đọc bài gốc ↗
                </a>
              )}
            </p>
            <blockquote>{item.evidence_text}</blockquote>
            <p>{item.quality_rule_ids?.map((code) => reason[code] || code).join(" · ")}</p>
            <details>
              <summary>Nội dung nguồn</summary>
              <p className="article">{item.content_text}</p>
            </details>
            <ReviewForm item={item} communes={queue!.communes} events={events} save={save} busy={busy} />
          </>
        )}
      </div>
    </section>
  );
}

function ReviewForm({
  item,
  communes,
  events,
  save,
  busy,
}: {
  item: Item;
  communes: Inbox["communes"];
  events: HistoricalEvent[];
  save: (form: HTMLFormElement, approve: boolean, quick?: boolean) => Promise<void>;
  busy: boolean;
}) {
  const [edited, setEdited] = useState(false);
  const known = ["exact", "range", "day"].includes(item.time_precision);
  const start = known ? local(item.start_time) : "";
  const end = known ? local(item.end_time) : "";
  const [precision, setPrecision] = useState(item.time_precision === "day" ? "day" : "range");
  const [date, setDate] = useState(start.slice(0, 10));
  const [hour, setHour] = useState(item.time_precision === "day" ? "" : start);
  const commune = communes.find((c) => c.id === (item.admin_id || item.suggested_admin_id));
  const day = precision === "day";
  const validTime =
    item.time_precision === "day"
      ? start.endsWith("T00:00") &&
        (!end || Date.parse(item.end_time!) - Date.parse(item.start_time!) === 86400000)
      : end
        ? start < end
        : item.time_precision === "exact";
  // The current commune catalogue takes effect on 1 July 2025.
  const quick =
    !edited &&
    commune &&
    types[item.event_type] &&
    start &&
    validTime &&
    start >= "2025-07-01" &&
    item.suggestion_source !== "article" &&
    (item.quality_rule_ids ?? []).every((code) =>
      ["mention_place_ambiguous", "news_independent_review_pending"].includes(code),
    );
  return (
    <form
      onChange={() => setEdited(true)}
      onSubmit={(e) => {
        e.preventDefault();
        void save(e.currentTarget, true);
      }}
    >
      {commune && item.suggested_admin_id && (
        <p className="muted">
          Gợi ý từ{" "}
          {item.suggestion_source === "article" ? "toàn bài, cần đối chiếu với đoạn trích" : "đoạn trích"} ·{" "}
          <strong>{commune.name}</strong> (địa giới 2025)
        </p>
      )}
      {quick && (
        <div className="review-quick">
          <strong>
            {types[item.event_type]} · {commune.name} ·{" "}
            {day
              ? date
              : start.replace("T", " ") + (end ? " đến " + end.replace("T", " ") : " · chưa rõ giờ kết thúc")}
          </strong>
          <small>Kiểm tra thông tin và số liệu bên dưới. Duyệt nhanh sẽ lưu ngay, chưa thể hoàn tác.</small>
          <button
            type="button"
            className="accept"
            disabled={busy}
            onClick={(e) => {
              const form = e.currentTarget.form!;
              if (form.reportValidity()) void save(form, true, true);
            }}
          >
            Duyệt nhanh
          </button>
        </div>
      )}
      <div className="review-fields">
        <label>
          Loại sự kiện
          <select name="event_type" required defaultValue={types[item.event_type] ? item.event_type : ""}>
            <option value="">Chọn loại sự kiện</option>
            {Object.entries(types).map(([v, t]) => (
              <option key={v} value={v}>
                {t}
              </option>
            ))}
          </select>
        </label>
        <label>
          Xã / phường
          <select name="admin_id" required defaultValue={commune?.id || ""}>
            <option value="">Chọn địa giới Sơn La 2025</option>
            {communes.map((c) => (
              <option key={c.id} value={c.id}>
                {c.name}
              </option>
            ))}
          </select>
        </label>
        <label>
          Độ chính xác
          <select
            name="precision"
            value={precision}
            onChange={(e) => {
              if (e.target.value === "day") setDate(hour.slice(0, 10) || date);
              setPrecision(e.target.value);
            }}
          >
            <option value="day">Chỉ biết ngày</option>
            <option value="range">Biết giờ bắt đầu</option>
          </select>
        </label>
        {day ? (
          <label>
            Ngày xảy ra (UTC+7)
            <input required type="date" name="start" value={date} onChange={(e) => setDate(e.target.value)} />
          </label>
        ) : (
          <>
            <label>
              Bắt đầu (UTC+7)
              <input
                required
                type="datetime-local"
                name="start"
                value={hour}
                onChange={(e) => setHour(e.target.value)}
              />
            </label>
            <label>
              Kết thúc (UTC+7) · có thể bỏ trống
              <input
                type="datetime-local"
                name="end"
                defaultValue={item.time_precision === "day" ? "" : end}
              />
            </label>
          </>
        )}
        <label>
          Gộp vào sự kiện
          <select name="merge_into">
            <option value="">Tự đối chiếu theo xã, loại và thời gian</option>
            {events.map((e) => (
              <option key={e.flood_event_id} value={e.flood_event_id}>
                {local(e.start_time || "").slice(0, 10)} · {types[e.event_type]} ·{" "}
                {communes.find((c) => c.id === e.admin_id)?.name || e.admin_id} ·{" "}
                {e.flood_event_id.slice(0, 6)}
              </option>
            ))}
          </select>
        </label>
      </div>
      <p className="muted">
        {day
          ? "Ngày được tính từ 00:00 đến trước 00:00 hôm sau. "
          : "Nếu chưa rõ giờ kết thúc, hãy để trống. "}
        Địa giới dùng bản Sơn La 2025. Với tin cũ, hãy đối chiếu xã hiện nay trước khi duyệt. Chỉ nhập tọa độ
        khi có bằng chứng. Điểm được kiểm tra trong xã và đối chiếu với lưu vực khi xử lý Silver. Để trống số
        liệu chưa xác định.
      </p>
      <div className="review-fields">
        <label>
          Kinh độ
          <input name="longitude" type="number" step="any" min="102" max="106" />
        </label>
        <label>
          Vĩ độ
          <input name="latitude" type="number" step="any" min="20" max="23" />
        </label>
        <label>
          Số người tử vong
          <input name="casualties" type="number" min="0" defaultValue={item.casualties ?? ""} />
        </label>
        <label>
          Số người ảnh hưởng
          <input
            name="affected_population"
            type="number"
            min="0"
            defaultValue={item.affected_population ?? ""}
          />
        </label>
        <label>
          Thiệt hại (đồng)
          <input name="damage_value" type="number" min="0" defaultValue={item.damage_value ?? ""} />
        </label>
        <label>
          Căn cứ quyết định · bắt buộc khi loại
          <input name="note" minLength={3} maxLength={800} />
        </label>
      </div>
      <div className="review-actions">
        <button disabled={busy} type="button" onClick={(e) => void save(e.currentTarget.form!, false)}>
          Loại đoạn trích
        </button>
        <button disabled={busy} className="accept">
          Xác nhận sự kiện
        </button>
      </div>
    </form>
  );
}
