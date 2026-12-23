export interface ForecastComparison {
  status: string;
  threshold_mm: number | null;
  exceeds: boolean | null;
}

export const outlookStatus: Record<string, string> = {
  NO_REFERENCE: "Chưa có ngưỡng tham chiếu phù hợp.",
  BASIN_VERSION_MISMATCH: "Phiên bản lưu vực chưa khớp bộ ngưỡng.",
  OUT_OF_SEASON: "Mốc này nằm ngoài mùa hiệu chỉnh tháng 6–9.",
  NO_FORECAST_CYCLE: "Thiếu lượt phát hành dự báo hợp lệ.",
  INSUFFICIENT_COVERAGE: "Dự báo chưa đủ độ phủ.",
  NO_DATA: "Thiếu dữ liệu dự báo cho cửa sổ đánh giá.",
};
