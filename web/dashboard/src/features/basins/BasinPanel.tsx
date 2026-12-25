import { Layers3, ScanLine } from "lucide-react";
import { useEffect, useState } from "react";

import {
  loadBasin,
  type Assessment,
  type BasinDetail,
  type BasinProperties,
  type ReleaseTarget,
} from "../../api/client";
import { basinPriority, levels } from "./priority";
import { themeTextColor } from "../../state/theme";

import "./analysis.css";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });
const WINDOW_HOURS = [1, 3, 6];
const sources: Record<string, string> = {
  era5_land: "ERA5-Land",
  gsmap: "GSMaP",
  pdir_now: "PDIR-Now",
  gfs_surface: "NOAA GFS",
  ifs_openmeteo: "IFS",
};
const signals = [
  ["rainfall", "Mưa"],
  ["excess_rainfall", "Mưa dư"],
  ["runoff", "Dòng chảy mặt"],
] as const;

function measurement(value: number | null | undefined, unit = ""): string {
  return value == null ? "—" : number.format(value) + (unit ? " " + unit : "");
}

const reasons: Record<string, string> = {
  EXCESS_WINDOW_INCOMPLETE: "Thiếu dữ liệu mưa dư trong cửa sổ.",
  RUNOFF_WINDOW_INCOMPLETE: "Thiếu dữ liệu dòng chảy mặt trong cửa sổ.",
  RAINFALL_WINDOW_INCOMPLETE: "Thiếu dữ liệu mưa trong cửa sổ.",
  THRESHOLD_UNCALIBRATED: "Ngưỡng chưa hiệu chỉnh.",
  RAINFALL_REFERENCE_UNAVAILABLE: "Chưa có mốc P99 cho lượng mưa.",
  POLICY_A_INPUT_INCOMPLETE: "Chưa đủ hai tín hiệu để đối chiếu ngưỡng.",
  STORM_WARMUP_UNCONFIRMED: "Chưa xác nhận được thời điểm bắt đầu đợt mưa.",
  PDIR_NOW_FALLBACK: "Dùng mưa PDIR-Now dự phòng.",
};
const exposureStatus: Record<string, string> = {
  POTENTIAL_EXPOSURE: "Có tín hiệu phơi nhiễm tiềm năng.",
  VERIFIED_FOOTPRINT_EXPOSURE: "Có đối tượng giao với phạm vi sự kiện đã xác minh.",
  REVIEW_DOWNSTREAM: "Cần rà soát do có tín hiệu ở thượng nguồn.",
  NOT_FLAGGED: "Chưa gắn cờ phơi nhiễm tại mốc này.",
};
const clock = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh",
  dateStyle: "short",
  timeStyle: "short",
});

function Signals({ row }: { row: Assessment }) {
  const entries = [
    {
      label: "Mưa tích lũy",
      value: row.rainfall_mm,
      ratio: row.rain_ratio,
      reference: row.rain_reference_mm,
      color: "#42c6fc",
    },
    {
      label: "Mưa dư SCS–CN",
      value: row.excess_rainfall_mm,
      ratio: row.excess_ratio,
      reference: row.thresholds_mm?.excess_rainfall_mm,
      color: "#f4b460",
    },
    {
      label: "Dòng chảy mặt",
      value: row.runoff_mm,
      ratio: row.runoff_ratio,
      reference: row.thresholds_mm?.runoff_mm,
      color: "#4bdfbb",
    },
  ];
  const scale = Math.max(1.25, ...entries.map((item) => item.ratio ?? 0));
  return (
    <div className="basin-signals">
      {entries.map(({ value, label, ratio, reference, color }, i) => (
        <div key={label}>
          <div className="signal-label">
            <i style={{ background: color }} />
            {label}
            <strong>{measurement(value, "mm")}</strong>
          </div>
          {ratio != null && value != null && (
            <div className="signal-track" aria-hidden>
              <span style={{ width: (100 * ratio) / scale + "%", background: color }} />
              <i style={{ left: 100 / scale + "%" }} />
            </div>
          )}
          <div className="signal-reference">
            <span>
              {i ? "Ngưỡng" : "Mốc P99"} {measurement(reference, "mm")}
            </span>
            {ratio != null && value != null && <span style={{ color: themeTextColor(color) }}>{measurement(ratio, "×")}</span>}
          </div>
        </div>
      ))}
    </div>
  );
}

function WeatherEvidence({ assessment }: { assessment: Assessment }) {
  const coverage = assessment.coverage_by_signal;
  const names = assessment.weather_sources;
  if (!coverage && !names) return null;
  return (
    <details>
      <summary>Nguồn và độ phủ thời tiết</summary>
      <ul>
        {signals.map(([key, label]) => {
          const item = coverage?.[key];
          const contributors = key === "runoff" ? names?.runoff : names?.rainfall;
          return (
            <li key={key}>
              {label} ·{" "}
              {contributors?.length
                ? contributors.map((source) => sources[source] ?? source).join(", ")
                : "Thiếu nguồn"}
              {item && " · " + item.valid_hours + "/" + item.expected_hours + " giờ hợp lệ"}
              {item?.basin_area_time_fraction != null &&
                " · Phủ " + measurement(item.basin_area_time_fraction * 100, "%")}
            </li>
          );
        })}
      </ul>
    </details>
  );
}

export function useBasinDetail(target: ReleaseTarget | null, basin: string, active: boolean) {
  const releaseId = active ? target?.release_id : undefined;
  const timestamp = active ? target?.target_time : undefined;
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
  return { detail: current?.detail, error: current?.error, loading: Boolean(releaseId && basin && !current) };
}

export function BasinPanel({
  basin, target, mode, hours, setHours, properties, details,
}: {
  basin: string;
  target: ReleaseTarget | null;
  mode: "operational" | "retrospective";
  hours: number;
  setHours: (hours: number) => void;
  properties?: BasinProperties;
  details: ReturnType<typeof useBasinDetail>;
}) {
  const { detail, loading, error } = details;
  const assessment = detail?.assessments.find((row) => row.window_hours === hours);
  const impact = detail?.impact;
  return (
    <aside className="basin-panel" aria-label="Chi tiết lưu vực">
      <p className="eyebrow basin-origin">
        <Layers3 size={14} aria-hidden /> HYDROBASINS · CẤP 12
      </p>
      <h2>{basin ? "Lưu vực " + basin : "Chi tiết lưu vực"}</h2>
      {!basin && (
        <div className="basin-prompt">
          <ScanLine aria-hidden size={34} strokeWidth={1.4} />
          <p className="muted">
            {target || mode === "operational"
              ? "Chọn một lưu vực trên bản đồ hoặc trong danh sách."
              : "Chưa có bản đánh giá cho thời điểm này."}
          </p>
        </div>
      )}
      {properties && !target && <BasinArea properties={properties} />}
      {basin && !target && (
        <p className="muted" role="status">
          Mốc này chưa có đánh giá đã công bố.
        </p>
      )}
      {loading && (
        <p className="muted" role="status">
          Đang tải số liệu lưu vực…
        </p>
      )}
      {error && (
        <p className="error" role="alert">
          {error}
        </p>
      )}
      {detail && (
        <p className="basin-stamp">
          {clock.format(new Date(detail.target_time))} · {detail.status === "STALE" ? "Quá hạn" : "Đã công bố"}
        </p>
      )}
      {(detail || (basin && mode === "retrospective")) && (
        <div className="window-tabs" role="group" aria-label="Cửa sổ đánh giá">
          {WINDOW_HOURS.map((value) => (
            <button key={value} type="button" aria-pressed={value === hours} onClick={() => setHours(value)}>
              {value} giờ
            </button>
          ))}
        </div>
      )}
      {detail && (
        <>
          {assessment ? (
            <>
              <div className="basin-priority">
                <strong style={{ color: themeTextColor(levels[basinPriority(assessment)].color) }}>
                  {levels[basinPriority(assessment)].label}
                </strong>
                {assessment.priority_rank != null && <span>Hạng {assessment.priority_rank}</span>}
              </div>
              {assessment.data_status === "PARTIAL" && (
                <p className="basin-note">
                  Chỉ có một phần dữ liệu (PARTIAL).
                </p>
              )}
              <Signals row={assessment} />
              {hours !== 3 && (assessment.thresholds_mm?.excess_rainfall_mm == null ||
                assessment.thresholds_mm?.runoff_mm == null) && (
                <p className="basin-note">Chưa có ngưỡng tham chiếu mưa dư/runoff cho cửa sổ này.</p>
              )}
              <dl className="basin-cn">
                <div>
                  <dt>CN nền</dt>
                  <dd>{measurement(assessment.cn_base)}</dd>
                </div>
                <div>
                  <dt>CN chọn</dt>
                  <dd>{measurement(assessment.cn_selected)}</dd>
                </div>
                <div>
                  <dt>ARC</dt>
                  <dd>{assessment.arc_class ?? "—"}</dd>
                </div>
              </dl>
              <p className="basin-soil">
                Độ ẩm đất đầu đợt <b>{measurement(assessment.soil_moisture_at_event_start, "m³/m³")}</b>
              </p>
              {assessment.cn_fallback && <p className="muted">Dùng giá trị CN dự phòng cho cửa sổ này.</p>}
              {assessment.calibration_status === "experimental" && (
                <p className="basin-note">Bộ ngưỡng thử nghiệm.</p>
              )}
              <details>
                <summary>Ngưỡng và mốc tham chiếu</summary>
                <dl className="measurements">
                  <div>
                    <dt>Tỷ số xếp hạng</dt>
                    <dd>{measurement(assessment.ranking_ratio, "×")}</dd>
                  </div>
                </dl>
                <p>
                  Vạch trắng đánh dấu mức 1×. Mưa tích lũy so với P99. Mưa dư và dòng chảy mặt (runoff) có ngưỡng
                  riêng.
                </p>
                <p className="muted">Phiên bản bộ ngưỡng {assessment.threshold_version ?? "chưa có"}.</p>
              </details>
              <WeatherEvidence assessment={assessment} />
              {assessment.reason_codes.length > 0 && (
                <details>
                  <summary>Lý do và chất lượng dữ liệu</summary>
                  <ul>
                    {assessment.reason_codes.map((code) => (
                      <li key={code} title={code}>
                        {reasons[code] ?? code}
                      </li>
                    ))}
                  </ul>
                </details>
              )}
            </>
          ) : (
            <p className="muted" role="status">
              Bản công bố này chưa có đánh giá {hours} giờ.
            </p>
          )}
          {impact && (
            <details>
              <summary>Tác động tiềm năng</summary>
              <p className="muted">
                {exposureStatus[impact.impact_status] ?? "Chưa đủ dữ liệu để xác định phơi nhiễm."}
              </p>
              <dl className="measurements">
                <div>
                  <dt>Dân số ước tính</dt>
                  <dd>{measurement(impact.population_estimate, "người")}</dd>
                </div>
                <div>
                  <dt>Công trình ghi nhận</dt>
                  <dd>{measurement(impact.facility_count)}</dd>
                </div>
                <div>
                  <dt>Vị trí qua sông</dt>
                  <dd>{measurement(impact.crossing_count)}</dd>
                </div>
                <div>
                  <dt>Chiều dài đường</dt>
                  <dd>{measurement(impact.road_length_m == null ? null : impact.road_length_m / 1000, "km")}</dd>
                </div>
              </dl>
              {mode === "retrospective" && (
                <p className="muted">Dân cư và hạ tầng theo phiên bản đã công bố cho mốc này.</p>
              )}
            </details>
          )}
          {properties && (
            <details>
              <summary>Đặc điểm lưu vực</summary>
              <BasinArea properties={properties} />
            </details>
          )}
        </>
      )}
    </aside>
  );
}

function BasinArea({ properties }: { properties: BasinProperties }) {
  return (
    <dl className="measurements">
      <div>
        <dt>Diện tích lưu vực</dt>
        <dd>{measurement(properties.basin_area_km2, "km²")}</dd>
      </div>
      <div>
        <dt>Diện tích thượng nguồn</dt>
        <dd>{measurement(properties.upstream_area_km2, "km²")}</dd>
      </div>
      {properties.next_down_id && (
        <div>
          <dt>Lưu vực hạ lưu</dt>
          <dd>{properties.next_down_id}</dd>
        </div>
      )}
    </dl>
  );
}
