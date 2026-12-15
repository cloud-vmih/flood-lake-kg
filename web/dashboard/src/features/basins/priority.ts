import type { Priority } from "../../api/client";

export const levels = {
  PRIORITY_REVIEW: { label: "Ưu tiên rà soát", color: "#ec8061" },
  MONITOR: { label: "Theo dõi", color: "#e6bb60" },
  NOT_FLAGGED: { label: "Không gắn cờ", color: "#57b9a4" },
  UNKNOWN: { label: "Thiếu dữ liệu", color: "#647d8d" },
} satisfies Record<Priority, { label: string; color: string }>;

export function basinPriority(row: { priority_level?: string | null; data_status?: string | null }): Priority {
  if (
    row.priority_level === "MONITOR"
    && (row.data_status === "OK" || row.data_status === "PARTIAL")
  ) return "MONITOR";
  if (row.data_status === "OK" && row.priority_level === "PRIORITY_REVIEW") return "PRIORITY_REVIEW";
  if (row.data_status === "OK" && row.priority_level === "NOT_FLAGGED") return "NOT_FLAGGED";
  return "UNKNOWN";
}
