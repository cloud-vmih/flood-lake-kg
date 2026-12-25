import { useCallback, useEffect, useState } from "react";
import type { HistoricalEvent } from "../../api/client";
import "./review.css";

type DateSuggestion = {
  start_time: string;
  end_time: string;
  precision: "day" | "range";
  quote: string;
  same_commune: boolean;
};
type ArticleGroup = "easy" | "check" | "missing";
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
  evidence_count?: number;
  date_suggestions?: DateSuggestion[];
  date_prefilled?: boolean;
  has_commune?: boolean;
  has_date?: boolean;
  has_type?: boolean;
  observed?: boolean;
  is_easy?: boolean;
  lacks_fields?: boolean;
  article_group?: ArticleGroup;
  article_pending?: number;
  article_easy?: number;
  article_missing?: number;
};
type QueueView = ArticleGroup | "all";
type ReviewDecision = {
  mention_id: string;
  reviewed_at: string;
  reviewer: string;
  action: "approve" | "reject";
  note?: string;
  title?: string | null;
  excerpt?: string | null;
  event_type?: string | null;
  admin_id?: string | null;
  admin_name?: string | null;
  start_time?: string | null;
  end_time?: string | null;
  precision?: string | null;
  silver_status?: "pending" | "indexed" | "published" | "unavailable";
  merge_into?: string | null;
  flood_event_id?: string | null;
  event_revision?: number | null;
};
type Inbox = {
  items: Item[];
  more: boolean;
  communes: { id: string; name: string }[];
  history: ReviewDecision[];
};
const path = "/api/v1/flood-reviews";
const local = (value?: string | null) => {
  const timestamp = Date.parse(value ?? "");
  return Number.isFinite(timestamp) ? new Date(timestamp + 7 * 3600000).toISOString().slice(0, 16) : "";
};
const types: Record<string, string> = {
  flash_flood: "Lũ quét",
  flood: "Lũ",
  river_flood: "Lũ sông",
  inundation: "Ngập",
};
const numeric = (v: FormDataEntryValue | null) => (v ? Number(v) : null);
const reason: Record<string, string> = {
  mention_time_unknown: "Chưa rõ ngày xảy ra",
  mention_place_ambiguous: "Cần xác định xã",
  mention_units_ambiguous: "Cần kiểm tra thiệt hại",
  news_independent_review_pending: "Tin báo chưa xác minh",
};
const articleLabels: Record<QueueView, string> = {
  easy: "Dễ duyệt · xử lý trước",
  check: "Cần đối chiếu",
  missing: "Thiếu nhiều dữ kiện",
  all: "Tất cả",
};
const articleKey = (item: Item) => `${item.document_id ?? item.mention_id}/${item.document_version ?? ""}`;
const groupOrder: ArticleGroup[] = ["easy", "check", "missing"];

function remainingItems(items: Item[], saved: Set<string>, view: QueueView): Item[] {
  const removed = new Map<string, { total: number; easy: number; missing: number }>();
  for (const row of items) {
    if (!saved.has(row.mention_id)) continue;
    const key = articleKey(row);
    const count = removed.get(key) ?? { total: 0, easy: 0, missing: 0 };
    count.total++;
    if (row.is_easy) count.easy++;
    if (row.lacks_fields) count.missing++;
    removed.set(key, count);
  }
  return items.flatMap((row) => {
    if (saved.has(row.mention_id)) return [];
    const count = removed.get(articleKey(row));
    if (!count || row.article_pending === undefined) return [row];
    const pending = row.article_pending - count.total;
    const easy = (row.article_easy ?? 0) - count.easy;
    const missing = (row.article_missing ?? 0) - count.missing;
    const group: ArticleGroup = easy > 0 ? "easy" : missing === pending ? "missing" : "check";
    if (view !== "all" && view !== group) return [];
    return [{ ...row, article_group: group, article_pending: pending, article_easy: easy, article_missing: missing }];
  });
}

function reviewNeeds(item: Item) {
  if (item.is_easy) return "Đủ xã, ngày và loại lũ";
  const needs = [];
  if (item.has_commune === false) needs.push(item.suggested_admin_id ? "Xác nhận xã gợi ý" : "Thiếu xã");
  if (item.has_date === false) needs.push(item.date_suggestions?.length ? "Xác nhận ngày gợi ý" : "Thiếu ngày xảy ra");
  if (item.has_type === false) needs.push("Thiếu loại lũ");
  if (item.observed === false) needs.push("Xác minh lũ đã xảy ra");
  if (item.quality_rule_ids?.includes("mention_units_ambiguous")) needs.push("Kiểm tra số liệu thiệt hại");
  return needs.length ? needs.join(" · ") : item.is_easy === false ? "Kiểm tra thời gian, địa giới hoặc cảnh báo" : "";
}

function readyApproval(item: Item, communes: Inbox["communes"]) {
  const commune = communes.find((entry) => entry.id === (item.admin_id || item.suggested_admin_id));
  const start = local(item.start_time);
  const end = local(item.end_time);
  const day = item.time_precision === "day";
  const validTime = day
    ? start.endsWith("T00:00") && (!end || Date.parse(item.end_time!) - Date.parse(item.start_time!) === 86400000)
    : ["range", "exact"].includes(item.time_precision) && (end ? start < end : item.time_precision === "exact");
  if (
    !commune || !types[item.event_type] || !validTime || start < "2025-07-01" ||
    item.suggestion_source === "article" ||
    !(item.quality_rule_ids ?? []).every((code) =>
      ["mention_place_ambiguous", "news_independent_review_pending"].includes(code),
    )
  ) return null;
  return { commune, start, end, day };
}

function evidenceBinding(item: Item) {
  const { mention_id, document_id, document_version, evidence_text_hash } = item;
  return { mention_id, document_id, document_version, evidence_text_hash };
}

function savedDecision(decision: ReviewDecision, row: Item, communes: Inbox["communes"]): ReviewDecision {
  const admin = decision.admin_id || row.admin_id;
  return {
    ...decision,
    title: row.title,
    excerpt: row.evidence_text,
    admin_name: communes.find(({ id }) => id === admin)?.name,
    admin_id: admin,
    event_type: decision.event_type || row.event_type,
    start_time: decision.start_time || row.start_time,
    end_time: decision.action === "approve" ? decision.end_time : row.end_time,
    precision: decision.action === "approve" ? decision.precision : row.time_precision,
    silver_status: "pending",
  };
}

type Publication = {
  state: "empty" | "ready" | "queued" | "running" | "paused" | "failed" | "success" | "unavailable";
  batch?: string;
  latest_batch?: string;
  run_id?: string;
  dag_id?: string;
  dag_status?: "active" | "paused" | "missing";
  scheduler?: { state: "ready" | "inactive" | "unknown"; heartbeat_at?: string | null };
  spark_status?: "ready" | "unavailable" | "not_configured";
  queued_at?: string | null;
  wait_seconds?: number | null;
  can_submit?: boolean;
  tasks?: { task_id: string; state: string | null; try_number: number }[];
  task_status?: "available" | "unavailable";
  silver_status?: "pending" | "published" | "unavailable" | "failed";
};

const statusText: Record<Publication["state"], string> = {
  empty: "Chưa có quyết định nào được lưu.",
  ready: "Áp dụng các quyết định đã lưu vào Silver, gồm cả các đoạn bị loại.",
  paused: "Bật lại DAG trong Airflow rồi kiểm tra trạng thái.",
  queued: "Đang chờ Airflow chạy hai bước Silver…",
  running: "Silver đang xử lý. Các quyết định lưu thêm sẽ dành cho lượt sau.",
  success: "Lượt công bố đã hoàn tất.",
  failed: "Lượt công bố thất bại. Các quyết định vẫn được lưu. Bạn có thể thử lại.",
  unavailable: "Chưa tìm thấy DAG công bố trên Airflow.",
};
const taskLabels: Record<string, string> = {
  running: "Đang chạy",
  queued: "Đang xếp hàng",
  scheduled: "Đã lên lịch",
  failed: "Thất bại",
  upstream_failed: "Bước trước thất bại",
  up_for_retry: "Đang chờ thử lại",
};

function PublishReviews({ token, busy, change, onPublished }: {
  token: string; busy: boolean; change: string; onPublished: (signal: AbortSignal) => void;
}) {
  const [publication, setPublication] = useState<Publication>();
  const [error, setError] = useState("");
  const [sending, send] = useState(false);
  const [check, refresh] = useState(0);
  const [tracked, track] = useState("");
  const running = publication?.state === "queued" || publication?.state === "running";
  const canPublish = publication?.can_submit ?? (publication?.state === "ready" || publication?.state === "failed");
  const newerBatch = publication?.latest_batch && publication.latest_batch !== publication.batch;

  useEffect(() => {
    if (sending) return;
    const controller = new AbortController();
    let timer: number | undefined;
    async function status() {
      try {
        const query = tracked ? "?" + new URLSearchParams({ batch: tracked }) : "";
        const response = await fetch(path + "/publication" + query, {
          headers: { Authorization: "Bearer " + token },
          cache: "no-store",
          signal: controller.signal,
        });
        const data = await response.json();
        if (!response.ok) throw new Error(data.detail || "Chưa đọc được trạng thái công bố.");
        if (controller.signal.aborted) return;
        setPublication(data);
        setError("");
        if (!tracked && data.run_id && data.batch && ["queued", "running", "failed"].includes(data.state)) {
          track(data.batch);
          return;
        }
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
  }, [token, check, change, tracked, sending]);

  const publishedRun = publication?.silver_status === "published" ? publication.run_id : undefined;
  useEffect(() => {
    if (!publishedRun) return;
    const controller = new AbortController();
    onPublished(controller.signal);
    return () => controller.abort();
  }, [publishedRun, onPublished]);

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
      if (result.run_id && result.batch) track(result.batch);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Kiểm tra lại kết nối Airflow.");
    } finally {
      send(false);
    }
  }

  return (
    <div className="review-publish">
      {publication?.dag_status && <dl className="review-publish-status">
        <dt>DAG {publication.dag_id}</dt>
        <dd>{{ active: "Đang bật", paused: "Đang tạm dừng", missing: "Chưa tìm thấy" }[publication.dag_status]}</dd>
        <dt>Airflow Scheduler</dt>
        <dd>{publication.scheduler?.state === "ready" ? "Đang hoạt động" : publication.scheduler?.state === "inactive"
          ? "Không có heartbeat mới · Lượt đã gửi sẽ chờ Scheduler" : "Chưa xác nhận được trạng thái"}
          {publication.scheduler?.heartbeat_at && <small>Heartbeat gần nhất {local(publication.scheduler.heartbeat_at).replace("T", " ")} (UTC+7)</small>}
        </dd>
        <dt>Spark</dt>
        <dd>{publication.spark_status === "ready" ? "Sẵn sàng" : publication.spark_status === "unavailable"
          ? "Chưa sẵn sàng · Kiểm tra nhóm công bố sự kiện" : "Chưa cấu hình kiểm tra"}</dd>
      </dl>}
      <button className="accept" disabled={busy || sending || !canPublish || !!error} onClick={publish}>
        {sending
          ? "Đang gửi yêu cầu…"
          : publication?.state === "failed"
            ? "Thử công bố lại"
            : "Công bố các quyết định đã duyệt"}
      </button>
      <p role="status">
        {error || (publication ? publication.state === "running" && publication.scheduler?.state === "inactive"
          ? "Airflow còn ghi nhận lượt đang chạy. Scheduler chưa gửi heartbeat mới."
          : statusText[publication.state] : "Đang kiểm tra trạng thái…")}
      </p>
      {publication?.run_id && (
        <dl className="review-publish-status">
          <dt>Mã lượt chạy</dt><dd>{publication.run_id}</dd>
          {publication.queued_at && <>
            <dt>Vào hàng đợi</dt><dd>{local(publication.queued_at).replace("T", " ")} (UTC+7)</dd>
          </>}
          {publication.wait_seconds != null && <>
            <dt>Thời gian chờ</dt>
            <dd>{Math.floor(publication.wait_seconds / 60)} phút {publication.wait_seconds % 60} giây</dd>
          </>}
          <dt>Silver</dt><dd>{publication.silver_status === "published" ? "Đã công bố" : publication.silver_status === "unavailable"
            ? "Chưa xác nhận đầu ra" : publication.silver_status === "failed" ? "Chưa công bố · Lượt đã thất bại" : "Đang chờ công bố"}</dd>
        </dl>
      )}
      {publication?.task_status === "unavailable" && <p>Chưa đọc được trạng thái các bước trên Airflow.</p>}
      {publication?.tasks?.some((task) => task.state && taskLabels[task.state]) && <ul>
        {publication.tasks.filter((task) => task.state && taskLabels[task.state]).map((task) => (
          <li key={task.task_id}>{task.task_id} · {taskLabels[task.state!]}{task.try_number > 0 && ` · Lần ${task.try_number}`}</li>
        ))}
      </ul>}
      {newerBatch && !running && (
        <button disabled={sending || busy} onClick={() => { track(""); refresh((n) => n + 1); }}>
          Kiểm tra lô quyết định mới
        </button>
      )}
      {(error || running || publication?.dag_status && publication.can_submit === false) && (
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
  const [view, setView] = useState<QueueView>("easy");
  const [selected, setSelected] = useState<string[]>([]);
  const [index, select] = useState(0);
  const [offset, skip] = useState(0);
  const [message, notice] = useState("");
  const [busy, lock] = useState(false);
  const item = queue?.items[index];
  const articles = new Map<string, { row: Item; position: number }[]>();
  for (const [position, row] of (queue?.items ?? []).entries()) {
    const key = articleKey(row);
    const entries = articles.get(key) ?? [];
    entries.push({ row, position });
    articles.set(key, entries);
  }
  const grouped = Array.from(articles.entries()).sort(([, first], [, second]) =>
    groupOrder.indexOf(first[0].row.article_group ?? "easy") -
    groupOrder.indexOf(second[0].row.article_group ?? "easy"),
  );
  const operatorName = internalSession ? "Tài khoản nội bộ" : reviewer.trim();
  const headers = { ...(internalSession ? {} : { Authorization: "Bearer " + token.trim() }), "Content-Type": "application/json" };
  const refreshHistory = useCallback(async (signal: AbortSignal) => {
    try {
      const headers: Record<string, string> = internalSession ? {} : { Authorization: "Bearer " + token.trim() };
      const response = await fetch(path + "?view=all", { headers, cache: "no-store", signal });
      if (!response.ok || signal.aborted) return;
      const result: Inbox = await response.json();
      if (signal.aborted) return;
      set((previous) => {
        if (!previous) return previous;
        const refreshed = new Set(result.history.map((row) => row.mention_id));
        const additions = previous.history.filter((row) => !refreshed.has(row.mention_id));
        return { ...previous, history: [...additions, ...result.history].slice(0, 50) };
      });
    } catch {
      // The operator can refresh the inbox if the audit is temporarily unavailable.
    }
  }, [internalSession, token]);
  async function load(position: number, filter = view) {
    lock(true);
    notice("");
    try {
      const params = new URLSearchParams({ offset: String(position), view: filter });
      const response = await fetch(path + "?" + params, { headers, cache: "no-store" });
      if (!response.ok)
        throw new Error(
          response.status === 403 ? "Kiểm tra quyền duyệt." : "Chưa đọc được dữ liệu Silver. Thử lại sau.",
        );
      set(await response.json());
      setView(filter);
      setSelected([]);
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
    const dayOnly = data.get("precision") === "day";
    const payload = {
      ...evidenceBinding(item),
      reviewer: operatorName,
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
      const items = remainingItems(queue.items, new Set([item.mention_id]), view);
      set({ ...queue, items, history: [savedDecision(result, item, queue.communes), ...queue.history].slice(0, 50) });
      setSelected(selected.filter((id) => items.some((row) => row.mention_id === id)));
      select(0);
      notice("Đã lưu quyết định. Bạn có thể duyệt tiếp rồi công bố cả nhóm một lần.");
    } catch {
      notice("Chưa xác nhận được kết quả. Tải lại hàng đợi để kiểm tra.");
    } finally {
      lock(false);
    }
  }
  async function saveSelected() {
    if (!queue || busy || !selected.length) return;
    const choices = queue.items.flatMap((row) => {
      const ready = row.is_easy !== false && row.admin_id && selected.includes(row.mention_id) &&
        readyApproval(row, queue.communes);
      if (!ready) return [];
      return [{
        ...evidenceBinding(row),
        reviewer: operatorName,
        action: "approve",
        admin_id: ready.commune.id,
        event_type: row.event_type,
        precision: ready.day ? "day" : ready.end ? "range" : "exact",
        start_time: row.start_time,
        end_time: ready.day ? null : row.end_time,
        casualties: row.casualties,
        affected_population: row.affected_population,
        damage_value: row.damage_value,
      }];
    });
    if (!choices.length || !window.confirm(
      `Duyệt ${choices.length} đoạn đã chọn theo thông tin hiển thị? Các quyết định sẽ được lưu cố định.`,
    )) return;
    lock(true);
    notice("");
    const saved: Inbox["history"] = [];
    try {
      for (const choice of choices) {
        const response = await fetch(path, { method: "POST", headers, body: JSON.stringify(choice) });
        if (response.ok) {
          const row = queue.items.find((item) => item.mention_id === choice.mention_id)!;
          saved.unshift(savedDecision(await response.json(), row, queue.communes));
        }
        else if (response.status !== 409 && response.status !== 422) break;
      }
    } catch {
      // The request may have reached the API. Keep unconfirmed items available for a refresh.
    }
    const ids = new Set(saved.map((row) => row.mention_id));
    const items = remainingItems(queue.items, ids, view);
    set({
      ...queue,
      items,
      history: [...saved, ...queue.history].slice(0, 50),
    });
    setSelected(selected.filter((id) => items.some((row) => row.mention_id === id)));
    select(0);
    notice(saved.length !== choices.length
      ? `Đã lưu ${saved.length}/${choices.length} quyết định. Làm mới hàng đợi để kiểm tra các mục còn lại.`
      : `Đã lưu ${saved.length} quyết định. Bạn có thể công bố cả nhóm một lần.`);
    lock(false);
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
              {internalSession ? "Phiên nội bộ" : reviewer} · Chờ duyệt · {articles.size} bài · {queue.items.length} đoạn trên trang
            </p>
            {canPublish && <PublishReviews change={queue.history[0]?.mention_id ?? "new"} token={token.trim()} busy={busy}
              onPublished={refreshHistory} />}
            <label>
              Lọc bài chờ duyệt
              <select
                value={view}
                disabled={busy}
                onChange={(e) => void load(0, e.target.value as QueueView)}
              >
                {(["easy", "check", "missing", "all"] as const).map((filter) => (
                  <option key={filter} value={filter}>{articleLabels[filter]}</option>
                ))}
              </select>
            </label>
            <div className="review-actions">
              <button disabled={busy || !offset} onClick={() => load(Math.max(0, offset - 20))}>
                Trước
              </button>
              <button disabled={busy} onClick={() => load(0)}>
                Làm mới
              </button>
              <button disabled={busy || !queue.more} onClick={() => load(offset + queue.items.length)}>
                Sau
              </button>
            </div>
            {selected.length > 0 && (
              <button className="accept" disabled={busy} onClick={() => void saveSelected()}>
                Duyệt {selected.length} đoạn đã chọn
              </button>
            )}
            <ul className="review-articles">
              {grouped.map(([key, entries]) => {
                const article = entries[0].row;
                return (
                  <li key={key}>
                    <h3>{article.title || article.place_text || "Hồ sơ lịch sử"}</h3>
                    {article.article_group && (
                      <p className="review-article-summary">
                        <strong>{articleLabels[article.article_group]}</strong> · {article.article_pending} đoạn chờ
                        {!!article.article_easy && ` · ${article.article_easy} dễ duyệt`}
                        {!!article.article_missing && ` · ${article.article_missing} thiếu nhiều dữ kiện`}
                      </p>
                    )}
                    <ul className="event-list">
                      {entries.map(({ row: r, position: i }) => {
                        const ready = r.is_easy !== false && r.admin_id && readyApproval(r, queue.communes);
                        const needs = reviewNeeds(r);
                        return (
                          <li key={r.mention_id}>
                            <button
                              disabled={busy}
                              aria-pressed={index === i}
                              aria-label={`${r.title || "Đoạn trích"} · ${r.evidence_text}`}
                              onClick={() => {
                                select(i);
                                notice("");
                              }}
                            >
                              <span>{ready || r.evidence_text.length <= 105
                                ? r.evidence_text
                                : r.evidence_text.slice(0, 105) + "…"}</span>
                              {needs && <small>{needs}</small>}
                            </button>
                            {ready && (
                              <label className="review-batch-choice">
                                <input
                                  type="checkbox"
                                  checked={selected.includes(r.mention_id)}
                                  disabled={busy}
                                  onChange={(e) => setSelected(e.target.checked
                                    ? [...selected, r.mention_id]
                                    : selected.filter((id) => id !== r.mention_id))}
                                />
                                <span>
                                  {types[r.event_type]} · {ready.commune.name} · {ready.day
                                    ? ready.start.slice(0, 10)
                                    : [ready.start, ready.end].filter(Boolean).map((time) => time.replace("T", " ")).join(" đến ")}
                                  {r.casualties != null && ` · ${r.casualties} người tử vong`}
                                  {r.affected_population != null && ` · ${r.affected_population} người bị ảnh hưởng`}
                                  {r.damage_value != null && ` · ${r.damage_value.toLocaleString("vi-VN")} VND`}
                                </span>
                              </label>
                            )}
                          </li>
                        );
                      })}
                    </ul>
                  </li>
                );
              })}
            </ul>
            <details>
              <summary>Quyết định gần đây ({queue.history.length})</summary>
              {queue.history.map((r) => (
                <article className="review-history" key={r.mention_id}>
                  <h3>{r.title || "Chưa tìm thấy tiêu đề nguồn"}</h3>
                  <strong>{r.action === "reject" ? "Đã loại" : r.silver_status === "published" ? "Đã công bố" : "Đã duyệt"}</strong>
                  {r.silver_status === "unavailable" ? " · Chưa xác nhận trạng thái trong Silver" :
                    r.action === "approve" && r.silver_status === "indexed" ? " · Đã áp dụng vào Silver, chờ hồ sơ sự kiện" :
                    r.action === "approve" && r.silver_status === "pending" ? " · Chờ công bố" :
                    r.action === "reject" && r.silver_status === "indexed" ? " · Đã áp dụng vào Silver" : ""}
                  <p>{types[r.event_type ?? ""] || r.event_type || "Chưa rõ loại lũ"} · {r.admin_name || r.admin_id || "Chưa xác định xã/phường"}</p>
                  <p>Thời gian xảy ra · {r.start_time ? (r.precision === "day" ? local(r.start_time).slice(0, 10)
                    : [local(r.start_time), local(r.end_time)].filter(Boolean).join(" đến ").replaceAll("T", " ")) + " (UTC+7)" : "Chưa rõ"}</p>
                  {r.excerpt && <blockquote>{r.excerpt}</blockquote>}
                  <p>Người duyệt · {r.reviewer}{r.reviewed_at && ` · ${local(r.reviewed_at).replace("T", " ")} (UTC+7)`}</p>
                  {r.flood_event_id ? <a href={`/events/${encodeURIComponent(r.flood_event_id)}`}>
                    Hồ sơ {r.flood_event_id}{r.event_revision != null && ` · Phiên bản ${r.event_revision}`}
                  </a> : r.merge_into && <p>Hồ sơ đề nghị ghép · {r.merge_into}</p>}
                  {r.note && <p>{r.note}</p>}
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
              {queue ? "Chưa có bài phù hợp trên trang này" : "Kiểm tra trước khi đưa vào hồ sơ lũ"}
            </h2>
            {queue && view !== "all" && (
              <button disabled={busy} onClick={() => load(0, "all")}>Xem tất cả đoạn chờ duyệt</button>
            )}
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
            {(item.evidence_count ?? 0) > 1 && (
              <p className="muted">{item.evidence_count} lần xuất hiện nguyên văn trong cùng phiên bản bài.</p>
            )}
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
  const suggestedDate = !known && item.date_prefilled ? item.date_suggestions?.[0] : undefined;
  const start = local(known ? item.start_time : suggestedDate?.start_time);
  const end = local(known ? item.end_time : suggestedDate?.end_time);
  const initialDay = (suggestedDate?.precision ?? item.time_precision) === "day";
  const [precision, setPrecision] = useState(initialDay ? "day" : "range");
  const [date, setDate] = useState(start.slice(0, 10));
  const [hour, setHour] = useState(initialDay ? "" : start);
  const [endHour, setEndHour] = useState(initialDay ? "" : end);
  const commune = communes.find((c) => c.id === (item.admin_id || item.suggested_admin_id));
  const day = precision === "day";
  const quick = !edited && readyApproval(item, communes);
  function applyDate(suggestion: DateSuggestion) {
    const proposedStart = local(suggestion.start_time);
    setPrecision(suggestion.precision);
    setDate(proposedStart.slice(0, 10));
    setHour(suggestion.precision === "range" ? proposedStart : "");
    setEndHour(suggestion.precision === "range" ? local(suggestion.end_time) : "");
    setEdited(true);
  }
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
      {!!item.date_suggestions?.length && (
        <details open={!!suggestedDate}>
          <summary>Ngày gợi ý từ bài báo ({item.date_suggestions.length})</summary>
          {suggestedDate && !edited && (
            <p className="muted">Đã điền ngày hoặc khoảng ngày từ câu nguồn cùng xã. Hãy kiểm tra trước khi xác nhận.</p>
          )}
          {item.date_suggestions.map((suggestion) => {
            const firstDay = local(suggestion.start_time).slice(0, 10);
            const lastDay = local(new Date(Date.parse(suggestion.end_time) - 1).toISOString()).slice(0, 10);
            const days = firstDay === lastDay ? firstDay : `${firstDay} đến ${lastDay}`;
            return (
              <article key={`${suggestion.start_time}/${suggestion.end_time}`}>
                <p>{suggestion.quote}</p>
                <button type="button" disabled={busy} onClick={() => applyDate(suggestion)}>
                  Dùng ngày {days}
                </button>
                {suggestion.same_commune && <small> · Cùng xã với đoạn trích</small>}
              </article>
            );
          })}
        </details>
      )}
      {quick && (
        <div className="review-quick">
          <strong>
            {types[item.event_type]} · {quick.commune.name} ·{" "}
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
                value={endHour}
                onChange={(e) => setEndHour(e.target.value)}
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
          : "Khoảng ngày từ bài báo dùng mốc 00:00 ở hai biên. Nếu biết giờ bắt đầu nhưng chưa rõ giờ kết thúc, hãy để trống giờ kết thúc. "}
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
