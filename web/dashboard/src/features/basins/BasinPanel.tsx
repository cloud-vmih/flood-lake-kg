import { useEffect, useState } from "react";

import { loadBasin, type BasinDetail, type ReleaseTarget } from "../../api/client";
import { basinPriority, levels } from "./priority";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 2 });
const WINDOW_HOURS = [1, 3, 6];

function measurement(value: number | null | undefined, unit = ""): string {
  return value == null ? "—" : number.format(value) + (unit ? " " + unit : "");
}

export function BasinPanel({ basin, target, mode }: {
  basin: string;
  target: ReleaseTarget | null;
  mode: "operational" | "retrospective";
}) {
  const releaseId = target?.release_id;
  const timestamp = target?.target_time;
  const key = JSON.stringify([releaseId, timestamp, basin]);
  const [hours, setHours] = useState(3);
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
        {target ? "Chọn một lưu vực trên bản đồ hoặc trong danh sách." : "Thông tin sẽ hiện khi có release đã công bố."}
      </p>}
      {basin && !current && <p className="muted" role="status">Đang tải số liệu lưu vực…</p>}
      {current?.error && <p className="error" role="alert">{current.error}</p>}
      {detail && <>
        <div className="window-tabs" role="group" aria-label="Cửa sổ đánh giá">
          {WINDOW_HOURS.map((value) => <button key={value} type="button"
            aria-pressed={value === hours} onClick={() => setHours(value)}
          >{value} giờ</button>)}
        </div>
        {assessment ? <>
          <p className="priority" style={{ color: levels[basinPriority(assessment)].color }}>
            {levels[basinPriority(assessment)].label}
          </p>
          <dl className="measurements">
            <div><dt>Mưa tích lũy</dt><dd>{measurement(assessment.rainfall_mm, "mm")}</dd></div>
            <div><dt>Mưa dư SCS–CN</dt><dd>{measurement(assessment.excess_rainfall_mm, "mm")}</dd></div>
            <div><dt>Runoff bề mặt</dt><dd>{measurement(assessment.runoff_mm, "mm")}</dd></div>
            <div><dt>Curve Number</dt><dd>{measurement(assessment.cn_selected)}</dd></div>
            <div><dt>Tỷ số mưa / P99</dt><dd>{measurement(assessment.rain_ratio, "×")}</dd></div>
            <div><dt>Tỷ số mưa dư / ngưỡng</dt><dd>{measurement(assessment.excess_ratio, "×")}</dd></div>
            <div><dt>Tỷ số runoff / ngưỡng</dt><dd>{measurement(assessment.runoff_ratio, "×")}</dd></div>
          </dl>
          {assessment.calibration_status === "experimental" && <p className="muted">
            Bộ ngưỡng thử nghiệm.
          </p>}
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
