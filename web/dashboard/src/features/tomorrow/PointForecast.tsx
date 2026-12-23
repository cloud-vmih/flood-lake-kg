import { lazy, Suspense, useEffect, useState, type FormEvent } from "react";
import { outlookStatus, type ForecastComparison } from "../basins/forecastOutlook";

const ForecastChart = lazy(() => import("./ForecastChart"));
const minute = 60_000;
const root = "/api/v1/live/";
const when = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short",
});
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });

interface Point {
  basin_id: string;
  location_id: string;
  scope_id: string;
}
interface Forecast {
  provisional_id: string;
  retrieved_at: string;
  expires_at: string;
  forecast: { valid_start: string; rain_rate_mm_h: number | null }[];
}
interface Reading {
  status: "LOADING" | "PROVISIONAL" | "STALE" | "NO_DATA" | "UNAVAILABLE";
  forecast: Forecast | null;
  outlook?: ForecastComparison & {
    window_start: string;
    window_end: string;
    rainfall_mm: number | null;
    valid_minutes: number;
  };
}

function PointReading({ point, controls, token, setToken }: {
  point: Point;
  controls: boolean;
  token: string;
  setToken: (value: string) => void;
}) {
  const [reading, setReading] = useState<Reading>({ status: "LOADING", forecast: null });
  const [pending, setPending] = useState(false);
  const [session, setSession] = useState<"started" | "denied" | "error" | null>(null);
  const { scope_id, basin_id, location_id } = point;

  useEffect(() => {
    const query = new URLSearchParams({ scope_id, location_id });
    let active = true;
    let request: AbortController | undefined;
    async function read() {
      request?.abort();
      const controller = new AbortController();
      request = controller;
      try {
        const response = await fetch(root + "provisional?" + query, { signal: controller.signal });
        if (!response.ok) throw new Error("Forecast unavailable");
        const data = await response.json() as Reading;
        if (active && !controller.signal.aborted) setReading((previous) =>
          data.forecast && previous.forecast?.provisional_id === data.forecast.provisional_id ? previous : data);
      } catch {
        if (active && !controller.signal.aborted) setReading({ status: "UNAVAILABLE", forecast: null });
      }
    }
    const stream = new EventSource(root + "events?" + query);
    stream.onopen = () => void read();
    stream.addEventListener("provisional.updated", () => void read());
    stream.addEventListener("provisional.status", () => void read());
    void read();
    const interval = window.setInterval(() => void read(), minute / 4);
    return () => { active = false; request?.abort(); stream.close(); window.clearInterval(interval); };
  }, [scope_id, location_id]);

  useEffect(() => {
    if (!reading.forecast) return;
    const expires = Date.parse(reading.forecast.expires_at);
    const timer = window.setTimeout(() => setReading({ status: "STALE", forecast: null }),
      Math.max(0, expires - Date.now()));
    return () => window.clearTimeout(timer);
  }, [reading.forecast]);

  async function start(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (pending) return;
    setPending(true);
    setSession(null);
    try {
      const response = await fetch(root + "sessions", {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: "Bearer " + token },
        body: JSON.stringify({ basin_id, location_id }),
      });
      setSession(response.ok ? "started" : response.status === 403 ? "denied" : "error");
    } catch {
      setSession("error");
    } finally {
      setPending(false);
    }
  }

  const forecast = reading.forecast;
  const outlook = reading.outlook;
  const rates = forecast?.forecast.flatMap((row) => row.rain_rate_mm_h === null ? [] : [row.rain_rate_mm_h]) ?? [];
  return <>
    {controls && <form className="point-forecast-controls" onSubmit={start}>
      <label>Mã điều khiển<input type="password" autoComplete="off" required
        value={token} onChange={(event) => setToken(event.target.value)} /></label>
      <button type="submit" disabled={pending}>{pending ? "Đang mở phiên…" : "Xem dự báo"}</button>
    </form>}
    {session === "denied" && <p role="alert">Mã điều khiển không đúng.</p>}
    {session === "error" && <p role="alert">Chưa mở được phiên theo dõi.</p>}
    {session === "started" && <p role="status">Đang theo dõi điểm {location_id}.</p>}
    {!forecast && <p className="muted" role="status">{
      reading.status === "LOADING" ? "Đang tải dự báo…"
        : reading.status === "UNAVAILABLE" ? "Chưa kết nối được dữ liệu Tomorrow.io."
        : reading.status === "STALE" ? "Bản dự báo đã hết hạn."
        : session === "started" ? "Đang chờ bản dự báo còn hiệu lực."
        : "Chưa có dự báo còn hiệu lực cho điểm này."
    }</p>}
    {forecast && <>
      <dl className="point-forecast-summary">
        <div><dt>Thu nhận</dt><dd>{when.format(new Date(forecast.retrieved_at))}</dd></div>
        <div><dt>Hết hạn</dt><dd>{when.format(new Date(forecast.expires_at))}</dd></div>
        <div><dt>Mốc có dữ liệu</dt><dd>{rates.length}/{forecast.forecast.length}</dd></div>
        <div><dt>Cường độ cao nhất</dt><dd>{rates.length ? number.format(Math.max(...rates)) + " mm/h" : "—"}</dd></div>
      </dl>
      {outlook && <section className="forecast-screening" aria-label="Sàng lọc mưa tại điểm">
        <strong>Sàng lọc mưa 1 giờ tại điểm · Thử nghiệm</strong>
        <p>{when.format(new Date(outlook.window_start))} – {when.format(new Date(outlook.window_end))}
          {" · "}{outlook.valid_minutes}/60 phút có dữ liệu
          {outlook.rainfall_mm != null && " · " + number.format(outlook.rainfall_mm) + " mm"}</p>
        <p>{outlook.threshold_mm != null
          ? `${outlook.exceeds ? "Chạm hoặc vượt" : "Dưới"} ngưỡng mưa tham chiếu PDIR ${number.format(outlook.threshold_mm)} mm.`
          : outlookStatus[outlook.status]}</p>
      </section>}
      <Suspense fallback={<p className="muted">Đang tải biểu đồ…</p>}><ForecastChart forecast={forecast} /></Suspense>
    </>}
  </>;
}

export function PointForecast({ basin, onSelectBasin }: {
  basin: string;
  onSelectBasin: (basin: string) => void;
}) {
  const [points, setPoints] = useState<Point[] | null>(null);
  const [availability, setAvailability] = useState<"denied" | "unavailable" | null>(null);
  const [retry, setRetry] = useState(0);
  const [controls, setControls] = useState(false);
  const [location, setLocation] = useState("");
  const [token, setToken] = useState("");
  useEffect(() => {
    const request = new AbortController();
    async function read() {
      try {
        const response = await fetch(root + "points", { signal: request.signal });
        if (response.status === 401 || response.status === 403) {
          setAvailability("denied");
          return;
        }
        if (!response.ok) throw new Error("Points unavailable");
        const data = await response.json() as { points: Point[] };
        if (!Array.isArray(data.points)) throw new Error("Missing points");
        setPoints(data.points);
        setAvailability(null);
      } catch {
        if (!request.signal.aborted) setAvailability("unavailable");
        return;
      }
      try {
        const permissions = await fetch(root + "session-controls", { signal: request.signal });
        if (permissions.ok) setControls((await permissions.json()).enabled === true);
      } catch {
        if (!request.signal.aborted) setControls(false);
      }
    }
    void read();
    return () => request.abort();
  }, [retry]);

  const basinIds = [...new Set((points ?? []).map(({ basin_id }) => basin_id))];
  const available = (points ?? []).filter(({ basin_id }) => basin_id === basin);
  const point = available.find(({ location_id }) => location_id === location) ?? available[0];
  return <section className="point-forecast" aria-labelledby="point-forecast-title">
    <h2 id="point-forecast-title">Dự báo mưa theo phút</h2>
    <p className="muted">Tomorrow.io · Dự báo tại điểm</p>
    {!points && <p role="status">{availability === "denied" ? "Tài khoản chưa có quyền xem dự báo tại điểm."
      : availability ? "Chưa kết nối được dịch vụ Tomorrow.io." : "Đang tải điểm theo dõi…"}</p>}
    {availability === "unavailable" && <button onClick={() => { setAvailability(null); setRetry(value => value + 1); }}>Thử kết nối lại</button>}
    {points && <>
      <div className="point-forecast-controls">
        <label>Lưu vực lấy dự báo<select value={basin} onChange={(event) => onSelectBasin(event.target.value)}>
          <option value="">Chọn lưu vực</option>
          {basin && !basinIds.includes(basin) && <option value={basin}>{basin}</option>}
          {basinIds.map((id) => <option key={id} value={id}>{id}</option>)}
        </select></label>
        {point && <label>Điểm theo dõi<select value={point.location_id} onChange={(event) => setLocation(event.target.value)}>
          {available.map(({ location_id }) => <option key={location_id} value={location_id}>{location_id}</option>)}
        </select></label>}
      </div>
      {basin && !point && <p role="status">Lưu vực này chưa có điểm theo dõi.</p>}
      {point && <PointReading key={point.basin_id + "/" + point.location_id}
        point={point} controls={controls} token={token} setToken={setToken} />}
    </>}
  </section>;
}
