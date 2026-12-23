import type { CSSProperties } from "react";
import type { BasinProperties } from "../../api/client";
import type { GridWeather } from "./liveWeather";
import { basinPriority, levels, residentPriorityLabels } from "./priority";

const rainSources = { gsmap_now: "GSMaP NOW", pdir_now: "PDIR‑Now" };
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });

export function ResidentPanel({ onWeather, basin, area, assessment, loading, stale, live, projected, effectiveTime,
                                now, localTime }: {
  onWeather: () => void;
  basin: string;
  area?: string;
  assessment?: BasinProperties;
  loading: boolean;
  stale: boolean;
  live: GridWeather | null;
  projected: boolean;
  effectiveTime?: string;
  now: number;
  localTime: (stamp: string) => string;
}) {
  const priority = assessment ? basinPriority(assessment) : null;
  const rain = (live?.sources ?? []).flatMap(({ source, windows, status }) => {
    if (source !== "gsmap_now" && source !== "pdir_now") return [];
    return windows.flatMap(({ window_start, window_end, value_mm }) =>
      value_mm != null && Date.parse(window_end) <= now
        ? [{ source, status, start: window_start, end: window_end, value: value_mm }]
        : []);
  }).sort((a, b) => Date.parse(b.end) - Date.parse(a.end) ||
    a.source.localeCompare(b.source))[0];

  return (
    <section className="resident-result" aria-label="Tra cứu nguy cơ theo địa bàn">
      <div className="resident-result-details" aria-live="polite">
        <h2>{area ?? "Khu vực đã chọn"}</h2>
        {priority ? (
          <p className="resident-priority" style={{ "--level-color": levels[priority].color } as CSSProperties}>
            <strong>{residentPriorityLabels[priority]}</strong>
            {effectiveTime && <span>{projected ? "Dự báo lúc " : "Đánh giá lúc "}{localTime(effectiveTime)}</span>}
          </p>
        ) : (
          <p>{loading ? "Đang tải đánh giá nguy cơ…"
            : projected ? "Chưa có dự báo nguy cơ lũ đã công bố."
            : stale ? "Bản đánh giá gần nhất đã quá hạn."
            : "Chưa có đánh giá nguy cơ lũ mới."}</p>
        )}
        {rain ? <p className="resident-rain-reading">
          <strong>Mưa vệ tinh gần nhất · {number.format(rain.value)} mm</strong>
          <span>{localTime(rain.start)} – {localTime(rain.end)}{rain.status === "PROVISIONAL" && " · Tạm tính"}</span>
        </p> : assessment?.rainfall_mm != null ? (
          <p>Mưa trong 3 giờ đánh giá · <strong>{number.format(assessment.rainfall_mm)} mm</strong></p>
        ) : <p className="muted">Chưa có số liệu mưa cho khu vực này.</p>}
        <small className="muted">Lưu vực {basin}{assessment?.basin_area_km2 != null && " · " + number.format(assessment.basin_area_km2) + " km²"}{rain && " · " + rainSources[rain.source]}</small>
      </div>
      <button type="button" onClick={onWeather}>Xem dữ liệu thời tiết →</button>
    </section>
  );
}
