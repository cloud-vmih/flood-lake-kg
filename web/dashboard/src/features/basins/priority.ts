import type { Priority } from "../../api/client";

export const levels = {
  PRIORITY_REVIEW: { label: "Ưu tiên rà soát", color: "#ff706a" },
  MONITOR: { label: "Theo dõi", color: "#ffc455" },
  NOT_FLAGGED: { label: "Không gắn cờ", color: "#36c7a1" },
  UNKNOWN: { label: "Thiếu dữ liệu", color: "#849ab6" },
} satisfies Record<Priority, { label: string; color: string }>;

export const residentPriorityLabels = {
  PRIORITY_REVIEW: "Cần chú ý",
  MONITOR: "Theo dõi",
  NOT_FLAGGED: "Chưa thấy tín hiệu vượt ngưỡng",
  UNKNOWN: "Chưa đủ dữ liệu",
};

export function basinPriority(row: { priority_level?: string | null; data_status?: string | null }): Priority {
  if (row.priority_level === "MONITOR" && (row.data_status === "OK" || row.data_status === "PARTIAL"))
    return "MONITOR";
  if (row.data_status === "OK" && row.priority_level === "PRIORITY_REVIEW") return "PRIORITY_REVIEW";
  if (row.data_status === "OK" && row.priority_level === "NOT_FLAGGED") return "NOT_FLAGGED";
  return "UNKNOWN";
}

export const trialLevels = {
  PRIORITY_REVIEW: levels.PRIORITY_REVIEW,
  MONITOR: levels.MONITOR,
  NOT_FLAGGED: levels.NOT_FLAGGED,
  UNCLASSIFIED: { label: "Chưa phân loại", color: "#ad91d1" },
  NO_DATA: levels.UNKNOWN,
  OUT_OF_SEASON: { label: "Chưa có ngưỡng áp dụng", color: "#546374" },
};

export function mapPriority(row: { trial_level?: string; priority_level?: string | null; data_status?: string | null }) {
  const trial = row.trial_level as keyof typeof trialLevels | undefined;
  return trial && Object.hasOwn(trialLevels, trial) ? trial : basinPriority(row);
}

export function mapPriorityLabel(row: Parameters<typeof mapPriority>[0]) {
  const key = mapPriority(row);
  return key === "UNKNOWN" ? levels.UNKNOWN.label : trialLevels[key].label;
}
