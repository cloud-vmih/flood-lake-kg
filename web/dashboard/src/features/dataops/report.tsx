import { useEffect, useState } from "react";
import { get } from "../../api/client";

export const groups: Record<string, string> = {
  weather: "Thời tiết", events: "Sự kiện lũ", assessment: "Đánh giá và tác động", replay: "Replay và KG",
};

const statuses: Record<string, [string, string]> = {
  OK: ["Sẵn sàng", "good"], READY: ["Sẵn sàng", "good"], PUBLISHED: ["Đã công bố", "good"],
  SUCCESS: ["Thành công", "good"], SUCCEEDED: ["Thành công", "good"], PASSED: ["Đạt", "good"],
  SUCCEEDED_WITH_WARNING: ["Có cảnh báo", "warning"], DEGRADED: ["Suy giảm", "warning"],
  STALE: ["Trạng thái cũ", "warning"], UNVERIFIED: ["Chưa xác minh", "warning"],
  RUNNING: ["Đang chạy", "active"], QUEUED: ["Đang xếp hàng", "active"],
  SCHEDULED: ["Đã lập lịch", "active"], UP_FOR_RETRY: ["Chờ thử lại", "warning"],
  DEFERRED: ["Đang chờ", "warning"], UP_FOR_RESCHEDULE: ["Chờ xếp lịch lại", "warning"],
  FAILED: ["Thất bại", "error"], UPSTREAM_FAILED: ["Lỗi bước trước", "error"], ERROR: ["Lỗi", "error"],
  UNAVAILABLE: ["Không kết nối được", "error"], ACCESS_DENIED: ["Tài khoản Airflow thiếu quyền", "error"],
  NO_DATA: ["Chưa có dữ liệu", "muted"], NOT_CONFIGURED: ["Chưa cấu hình", "muted"],
  UNKNOWN: ["Chưa xác định", "muted"], SKIPPED: ["Đã bỏ qua", "muted"], REMOVED: ["Đã gỡ", "muted"],
};

const timeFormat = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short",
});
export const number = new Intl.NumberFormat("vi-VN");

export function when(stamp?: string | null) {
  const time = stamp ? new Date(stamp) : null;
  return time && Number.isFinite(time.getTime()) ? timeFormat.format(time) : "—";
}

export function Status({ value }: { value: string }) {
  const [label, tone] = statuses[value.toUpperCase()] ?? statuses.UNKNOWN;
  return <span className={`dataops-status ${tone}`}><i aria-hidden="true" />{label}</span>;
}

type FetchState<T> = { key: string; report?: T; error?: boolean; loading: boolean };

export function useReport<T>(path: string | null, params: Record<string, string>, revision: number, interval?: number) {
  const query = new URLSearchParams(params).toString();
  const key = `${path}?${query}`;
  const [state, setState] = useState<FetchState<T>>();
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function read() {
      setState((previous) => ({ key, report: previous?.key === key ? previous.report : undefined, loading: true }));
      try {
        const report = await get<T>(path!, Object.fromEntries(new URLSearchParams(query)), controller.signal);
        if (!controller.signal.aborted) setState({ key, report, loading: false });
      } catch {
        if (!controller.signal.aborted) {
          setState((previous) => ({
            key, report: previous?.key === key ? previous.report : undefined, error: true, loading: false,
          }));
        }
      } finally {
        if (interval && !controller.signal.aborted) timer = setTimeout(read, interval);
      }
    }
    void read();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [path, key, query, revision, interval]);
  return state?.key === key ? state : { loading: Boolean(path), report: undefined, error: false };
}

export function ReportState({ loading, error }: { loading: boolean; error?: boolean }) {
  return <>
    {loading && <p role="status">Đang đọc dữ liệu…</p>}
    {error && <p role="alert">Chưa đọc được dữ liệu. Kiểm tra kết nối hoặc quyền truy cập rồi thử lại.</p>}
  </>;
}

export function Pages({ offset, step, hasMore, onChange }: {
  offset: number; step: number; hasMore: boolean; onChange: (next: number) => void;
}) {
  if (!offset && !hasMore) return null;
  return <div className="dataops-pages">
    <button type="button" disabled={!offset} onClick={() => onChange(offset - step)}>Trang trước</button>
    <button type="button" disabled={!hasMore || offset + step > 5000} onClick={() => onChange(offset + step)}>
      Trang sau
    </button>
  </div>;
}
