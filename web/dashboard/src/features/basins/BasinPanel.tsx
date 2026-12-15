import { useEffect, useState } from "react";

import { loadBasin, type Assessment, type BasinDetail, type BasinProperties, type ReleaseTarget } from "../../api/client";
import { basinPriority, levels } from "./priority";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });
const WINDOW_HOURS = [1, 3, 6];
const sources: Record<string, string> = {
  era5_land: "ERA5-Land", gsmap: "GSMaP", pdir_now: "PDIR-Now", gfs_surface: "NOAA GFS", ifs_openmeteo: "IFS",
};
const signals = [
  ["rainfall", "Mưa"], ["excess_rainfall", "Mưa dư"], ["runoff", "Runoff"],
] as const;

function measurement(value: number | null | undefined, unit = ""): string {
  return value == null ? "—" : number.format(value) + (unit ? " " + unit : "");
}

function WeatherEvidence({ assessment }: { assessment: Assessment }) {
  const coverage = assessment.coverage_by_signal;
  const names = assessment.weather_sources;
  if (!coverage && !names) return null;
  return <details>
    <summary>Nguồn và độ phủ thời tiết</summary>
    <ul>{signals.map(([key, label]) => {
      const item = coverage?.[key];
      const contributors = key === "runoff" ? names?.runoff : names?.rainfall;
      return <li key={key}>
        {label} · {contributors?.length ? contributors.map((source) => sources[source] ?? source).join(", ") : "Thiếu nguồn"}
        {item && (" · " + item.valid_hours + "/" + item.expected_hours + " giờ hợp lệ")}
        {item?.basin_area_time_fraction != null && " · Phủ " + measurement(item.basin_area_time_fraction * 100, "%")}
      </li>;
    })}</ul>
  </details>;
}

export function BasinPanel({ basin, target, mode, hours, setHours, properties }: {
  basin: string;
  target: ReleaseTarget | null;
  mode: "operational" | "retrospective";
  hours: number;
  setHours: (hours: number) => void;
  properties?: BasinProperties;
}) {
  const releaseId = target?.release_id;
  const timestamp = target?.target_time;
  const key = JSON.stringify([releaseId, timestamp, basin]);
  const [result, setResult] = useState<{ key: string; detail?: BasinDetail; error?: string } | null>(null);
  useEffect(() => {
    if (!releaseId || !timestamp || !basin) return;
    const controller = new AbortController();
    loadBasin({ release_id: releaseId, target_time: timestamp }, basin, controller.signal)
      .then((detail) => {
        if (!controller.signal.aborted) setResult({ key, detail });
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setResult({ key, error: error instanceof Error ? error.message : "Không đọc được lưu vực." });
        }
      });
    return () => controller.abort();
  }, [key, basin, releaseId, timestamp]);

  const current = result?.key === key ? result : null;
  const detail = current?.detail;
  const assessment = detail?.assessments.find((row) => row.window_hours === hours);
  const impact = detail?.impact;
  return (
    <aside className="basin-panel" aria-label="Chi tiết lưu vực">
      <p className="eyebrow">LƯU VỰC HYDROBASINS L12</p>
      <h2>{basin ? "Lưu vực " + basin : "Chi tiết lưu vực"}</h2>
      {!basin && <p className="muted">
        {target || mode === "operational" ? "Chọn một lưu vực trên bản đồ hoặc trong danh sách."
          : "Thông tin đánh giá sẽ hiện khi có release cho mốc này."}
      </p>}
      {basin && !target && <p className="muted" role="status">Mốc này chưa có đánh giá đã công bố.</p>}
      {properties && <dl className="measurements">
        <div><dt>Diện tích lưu vực</dt><dd>{measurement(properties.basin_area_km2, "km²")}</dd></div>
        <div><dt>Diện tích thượng nguồn</dt><dd>{measurement(properties.upstream_area_km2, "km²")}</dd></div>
        {properties.next_down_id && <div><dt>Lưu vực hạ lưu</dt><dd>{properties.next_down_id}</dd></div>}
      </dl>}
      {basin && target && !current && <p className="muted" role="status">Đang tải số liệu lưu vực…</p>}
      {current?.error && <p className="error" role="alert">{current.error}</p>}
      {(detail || (basin && mode === "retrospective")) &&
        <div className="window-tabs" role="group" aria-label="Cửa sổ đánh giá">
          {WINDOW_HOURS.map((value) => <button key={value} type="button"
            aria-pressed={value === hours} onClick={() => setHours(value)}
          >{value} giờ</button>)}
        </div>}
      {detail && <>
        {assessment ? <>
          <p className="priority" style={{ color: levels[basinPriority(assessment)].color }}>
            {levels[basinPriority(assessment)].label}
          </p>
          {assessment.priority_rank != null && <p className="muted">
            Hạng {assessment.priority_rank} trong cửa sổ {hours} giờ
            {assessment.ranking_ratio != null && " · Tỷ số cao nhất " + measurement(assessment.ranking_ratio, "×")}
          </p>}
          <dl className="measurements">
            <div><dt>Mưa tích lũy</dt><dd>{measurement(assessment.rainfall_mm, "mm")}</dd></div>
            <div><dt>Mưa dư SCS–CN</dt><dd>{measurement(assessment.excess_rainfall_mm, "mm")}</dd></div>
            <div><dt>Runoff bề mặt</dt><dd>{measurement(assessment.runoff_mm, "mm")}</dd></div>
            <div><dt>Curve Number</dt><dd>{measurement(assessment.cn_selected)}</dd></div>
            <div><dt>CN nền</dt><dd>{measurement(assessment.cn_base)}</dd></div>
            <div><dt>Nhóm ẩm trước mưa (ARC)</dt><dd>{assessment.arc_class ?? "—"}</dd></div>
            <div><dt>Độ ẩm đất đầu đợt</dt><dd>{measurement(assessment.soil_moisture_at_event_start, "m³/m³")}</dd></div>
            <div><dt>Tỷ số mưa / P99</dt><dd>{measurement(assessment.rain_ratio, "×")}</dd></div>
            <div><dt>Tỷ số mưa dư / ngưỡng</dt><dd>{measurement(assessment.excess_ratio, "×")}</dd></div>
            <div><dt>Tỷ số runoff / ngưỡng</dt><dd>{measurement(assessment.runoff_ratio, "×")}</dd></div>
          </dl>
          {assessment.cn_fallback && <p className="muted">Dùng giá trị CN dự phòng cho cửa sổ này.</p>}
          <details>
            <summary>Ngưỡng và mốc tham chiếu</summary>
            <dl className="measurements">
              <div><dt>P99 mưa</dt><dd>{measurement(assessment.rain_reference_mm, "mm")}</dd></div>
              <div><dt>Ngưỡng mưa dư</dt><dd>{measurement(assessment.thresholds_mm?.excess_rainfall_mm, "mm")}</dd></div>
              <div><dt>Ngưỡng runoff</dt><dd>{measurement(assessment.thresholds_mm?.runoff_mm, "mm")}</dd></div>
            </dl>
            <p className="muted">Phiên bản bộ ngưỡng {assessment.threshold_version ?? "chưa có"}.</p>
          </details>
          {assessment.calibration_status === "experimental" && <p className="muted">
            Bộ ngưỡng thử nghiệm.
          </p>}
          <WeatherEvidence assessment={assessment} />
          {assessment.reason_codes.length > 0 && <details>
            <summary>Lý do và chất lượng dữ liệu</summary>
            <ul>{assessment.reason_codes.map((code) => <li key={code}>{code}</li>)}</ul>
          </details>}
        </> : <p className="muted" role="status">Release này chưa có đánh giá {hours} giờ.</p>}
        {impact && <section className="impacts">
          <h3>Tác động tiềm năng</h3>
          <p className="muted">
            {impact.impact_status === "POTENTIAL_EXPOSURE" ? "Có tín hiệu phơi nhiễm."
              : impact.impact_status === "NOT_FLAGGED" ? "Chưa gắn cờ phơi nhiễm tại mốc này."
                : "Chưa đủ dữ liệu để xác định phơi nhiễm."}
          </p>
          <dl className="measurements">
            <div><dt>Dân số ước tính</dt><dd>{measurement(impact.population_estimate, "người")}</dd></div>
            <div><dt>Công trình ghi nhận</dt><dd>{measurement(impact.facility_count)}</dd></div>
            <div><dt>Vị trí qua sông</dt><dd>{measurement(impact.crossing_count)}</dd></div>
            <div><dt>Chiều dài đường</dt><dd>{measurement(
              impact.road_length_m == null ? null : impact.road_length_m / 1000, "km",
            )}</dd></div>
          </dl>
          {mode === "retrospective" && <p className="muted">Dân cư và hạ tầng theo phiên bản được ghim trong release hồi cứu.</p>}
        </section>}
      </>}
    </aside>
  );
}
