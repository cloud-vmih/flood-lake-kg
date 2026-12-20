import { CloudRain, Waves } from "lucide-react";
import { LiveThresholdTrial } from "./LiveThresholdTrial";
import { forecastEnd, forecastHours, hasForecastHour, type GridWeather } from "./liveWeather";

function age(end: string, now: number) {
  const minutes = Math.floor((now - Date.parse(end)) / 60000);
  if (minutes < 1) return "Vừa kết thúc";
  const hours = Math.floor(minutes / 60);
  return (hours ? hours + " giờ " : "") + (minutes % 60 || !hours ? (minutes % 60) + " phút " : "") + "trước";
}
export function LivePanel({
  now,
  live,
  scope,
  selected,
  horizon,
  setHorizon,
  localTime,
  demoTarget,
  historyAt,
  showTrialDetail = true,
}: {
  now: number;
  live: GridWeather | null;
  scope: string;
  selected: string;
  horizon: number;
  setHorizon: (n: number) => void;
  localTime: (s: string) => string;
  demoTarget?: string;
  historyAt?: string;
  showTrialDetail?: boolean;
}) {
  const forecastTime = forecastEnd(now, horizon);
  return (
    <section className="live-panel" aria-label="Thời tiết theo lưu vực">
      <h2>Thời tiết {selected ? "· " + selected : "theo lưu vực"}</h2>
      {!selected && <p className="muted">Chọn một lưu vực trên bản đồ để xem giá trị và độ phủ.</p>}
      {!historyAt && live?.sources.some(({ source }) => source === "ifs_precip" || source === "gfs_surface") && (
        <label className="sort">
          Giờ dự báo
          <select
            aria-label="Giờ kết thúc cửa sổ dự báo"
            value={horizon}
            onChange={(e) => setHorizon(Number(e.target.value))}
          >
            {forecastHours.map((n) => (
              <option key={n} value={n}>
                {localTime(new Date(forecastEnd(now, n)).toISOString())}
                {!hasForecastHour(live, forecastEnd(now, n), undefined, !!selected) && " · Chưa có dữ liệu"}
              </option>
            ))}
          </select>
        </label>
      )}
      {(!live || live.loading) && (
        <p role="status" className="muted">
          Đang tải thời tiết{selected ? " cho lưu vực " + selected : ""}…
        </p>
      )}
      {live?.silver_unavailable && <p role="alert">Chưa đọc được Silver. Chỉ hiển thị các nguồn tạm tính.</p>}
      {live?.unavailable && <p role="alert">Mất kết nối dữ liệu thời tiết. Hệ thống sẽ thử lại.</p>}
      {!!live?.expired?.length && (
        <p role="status">
          Bản tạm đã hết hạn · {live.expired.map((key) => key.toUpperCase().replaceAll("_", " ")).join(", ")}
        </p>
      )}
      {live && !live.loading && !live.unavailable && !live.expired?.length && !live.sources.length && selected && (
        <p className="muted">
          Chưa có số liệu khả dụng ở mốc này.{!historyAt && " Silver chỉ tra cứu 24 giờ gần nhất và tối đa 12 giờ dự báo."}
        </p>
      )}
      {live?.sources.map((source) => {
        const forecast = source.source === "gfs_surface" || source.source === "ifs_precip";
        const reading = forecast && !historyAt
          ? source.windows.find((row) => Date.parse(row.window_end) === forecastTime)
          : source.windows.at(-1);
        const lastEnd = source.windows.at(-1)?.window_end;
        const name = {
          gfs_surface: "Runoff dự báo GFS",
          ifs_precip: "Mưa dự báo IFS",
          pdir_now: "Mưa PDIR‑Now",
          gsmap_now: "Mưa GSMaP NOW",
          gsmap_standard: "Mưa GSMaP Standard",
          era5_rain: "Mưa ERA5-Land",
          era5_runoff: "Runoff bề mặt ERA5-Land",
        }[source.source];
        return (
          <p key={source.source} className="reading">
            {source.source === "gfs_surface" || source.source === "era5_runoff" ? <Waves /> : <CloudRain />}
            {name}
            {!reading ? (
              forecast ? (
                <>
                  {" · Thiếu mốc dự báo đã chọn"}
                  {lastEnd && (
                    <small>
                      {Date.parse(lastEnd) <= now ? "Dự báo đã hết hạn lúc " : "Dự báo đến "}
                      {localTime(lastEnd)}
                    </small>
                  )}
                </>
              ) : (
                " · Thiếu dữ liệu"
              )
            ) : (
              <>
                {selected &&
                  (reading.value_mm == null
                    ? " · Thiếu dữ liệu"
                    : " · " + reading.value_mm.toLocaleString("vi-VN", { maximumFractionDigits: 3 }) + " mm")}
                {source.status === "PROVISIONAL" ? " · Tạm tính" : " · Silver"}
                <small>
                  {localTime(reading.window_start)} – {localTime(reading.window_end)}
                </small>
                {!forecast && !historyAt && <small className="reading-age">Kết thúc {age(reading.window_end, now)}</small>}
                <small>
                  {selected && reading.coverage != null && "Phủ " + Math.round(reading.coverage * 100) + "% "}
                  {forecast && source.model_run_time && " · Lượt dự báo " + localTime(source.model_run_time)}
                </small>
                <small>
                  {source.available_at && "Có từ " + localTime(source.available_at)}
                  {source.expires_at && " · Hết hạn " + localTime(source.expires_at)}
                </small>
              </>
            )}
          </p>
        );
      })}
      {showTrialDetail && (!historyAt || demoTarget) && <LiveThresholdTrial scope={scope} basin={selected} localTime={localTime}
                          revision={live?.assessmentRevision} demoTarget={demoTarget} />}
    </section>
  );
}
