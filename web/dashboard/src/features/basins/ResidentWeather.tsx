import { CloudRain, Droplets, Thermometer, Wind } from "lucide-react";
import { useEffect, useState } from "react";
import type { BasinProperties } from "../../api/client";
import type { Position } from "geojson";

const currentFields = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"] as const;
const hourlyFields = [...currentFields, "precipitation", "precipitation_probability"] as const;
type Current = { time: number } & Partial<Record<typeof currentFields[number], number | null>>;
type Hourly = { time: number[] } & Partial<Record<typeof hourlyFields[number], (number | null)[]>>;
type Weather = { current?: Current; hourly?: Hourly };
const cache = new Map<string, { data: Weather; expires: number }>();
const format = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const metrics = [
  ["temperature_2m", "Nhiệt độ", "°C"], ["relative_humidity_2m", "Độ ẩm không khí", "%"],
  ["wind_speed_10m", "Tốc độ gió", "km/h"],
] as const;

function measurement(value: number | null | undefined, unit: string) {
  return value == null ? "—" : `${format.format(value)} ${unit}`;
}

export function ResidentWeather({ point, name, assessment, live, now, localTime }: {
  point?: Position;
  name?: string;
  assessment?: BasinProperties;
  live: boolean;
  now: number;
  localTime: (value: string) => string;
}) {
  const longitude = point?.[0]?.toFixed(4);
  const latitude = point?.[1]?.toFixed(4);
  const key = live && longitude && latitude ? latitude + "," + longitude : "";
  const [state, setState] = useState<{ key: string; data?: Weather; error?: boolean }>();
  const [period, setPeriod] = useState(6);
  const [refresh, retry] = useState(0);
  const result = state?.key === key ? state : undefined;
  useEffect(() => {
    if (!key || !longitude || !latitude) return;
    const cached = cache.get(key);
    if (cached && cached.expires > Date.now()) {
      setState({ key, data: cached.data });
      return;
    }
    const controller = new AbortController();
    const query = new URLSearchParams({
      longitude, latitude, current: currentFields.join(","), hourly: hourlyFields.join(","),
      timeformat: "unixtime", forecast_hours: "25",
    });
    fetch("https://api.open-meteo.com/v1/forecast?" + query, {
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(12000)]),
    })
      .then((response) => {
        if (!response.ok) throw new Error("Weather provider unavailable");
        return response.json() as Promise<Weather>;
      })
      .then((data) => {
        if (controller.signal.aborted) return;
        if (!data.current && !Array.isArray(data.hourly?.time)) throw new Error("Weather data missing");
        cache.set(key, { data, expires: Date.now() + 10 * 60000 });
        setState({ key, data });
      })
      .catch(() => { if (!controller.signal.aborted) setState({ key, error: true }); });
    return () => controller.abort();
  }, [key, latitude, longitude, refresh]);
  const { current, hourly } = result?.data ?? {};
  const hours = hourly?.time.flatMap((time, index) => time * 1000 > now ? [{ time, index }] : []).slice(0, 24) ?? [];
  const local = (seconds: number) => localTime(new Date(seconds * 1000).toISOString());

  const forecast = hours.slice(0, period).map(({ time, index }) => ({
    time, amount: hourly?.precipitation?.[index], probability: hourly?.precipitation_probability?.[index],
    temperature: hourly?.temperature_2m?.[index],
  }));
  const amounts = forecast.flatMap(row => row.amount == null ? [] : [row.amount]);
  const max = Math.max(0, ...amounts);
  return <section className="role-panel weather-details" aria-label="Thời tiết địa phương">
    <header><h2>Thời tiết địa phương</h2>{name && <p className="muted">{name}</p>}</header>
    {assessment && <section className="role-card">
      <h3>Dữ liệu lưu vực tại mốc đang xem</h3>
      <dl className="role-metrics">
        <div><dt>Mưa tích lũy 3 giờ</dt><dd>{measurement(assessment.rainfall_mm, "mm")}</dd></div>
        <div><dt>Dòng chảy mặt 3 giờ</dt><dd>{measurement(assessment.runoff_mm, "mm")}</dd></div>
        <div><dt>Độ ẩm đất trước đợt mưa</dt><dd>{measurement(assessment.soil_moisture_at_event_start, "m³/m³")}</dd></div>
      </dl>
    </section>}
    {!live ? <p>Dự báo thời tiết tại điểm có trong chế độ Trực tiếp.</p> : !key
      ? <p>Chọn địa danh hoặc lưu vực trên bản đồ để xem thời tiết.</p>
      : !result ? <p role="status">Đang tải thời tiết…</p> : result.error ? <div role="status" className="role-actions">
        <p>Chưa tải được thời tiết tại điểm này.</p>
        <button type="button" onClick={() => { setState(undefined); retry(n => n + 1); }}>Thử lại</button>
      </div> : <>
        {current && <section className="weather-now">
          <h3>Thời tiết hiện tại</h3><p>{local(current.time)} · UTC+7</p>
          <dl className="role-metrics">
            {metrics.map(([id, label, unit], i) => {
              const Icon = [Thermometer, Droplets, Wind][i];
              return <div key={id}><dt><Icon />{label}</dt><dd>{measurement(current[id], unit)}</dd></div>;
            })}
            <div><dt><CloudRain />Xác suất mưa giờ tới</dt><dd>{measurement(forecast[0]?.probability, "%")}</dd></div>
          </dl>
        </section>}
        {!!forecast.length && <section className="role-card">
          <h3>Dự báo theo giờ</h3>
          <div className="weather-hours">{forecast.slice(0,6).map(row =>
            <article key={row.time}><time>{local(row.time).slice(0,5)}</time>
              <strong>{measurement(row.temperature, "°C")}</strong>
              <span>{measurement(row.probability, "%")}</span>
            </article>)}</div>
          <h3>Lượng mưa dự báo (mm)</h3>
          <div className="role-actions">{[6,24].map(n => <button key={n} aria-pressed={period === n}
            onClick={() => setPeriod(n)}>{n} giờ tới</button>)}</div>
          <div className="weather-chart" role="list" aria-label="Biểu đồ lượng mưa">
            {forecast.map(({time, amount}, i) => {
              const label = local(time) + " · " + (amount == null ? "Thiếu dữ liệu" : measurement(amount, "mm"));
              return <div role="listitem" key={time} aria-label={label} title={label}>
                <div>{amount == null ? "—" : <i style={{ height: amount / (max || 1) * 100 + "%" }} />}</div>
                <small>{i % (period / 6) === 0 && local(time).slice(0,2) + "h"}</small>
              </div>;
            })}
          </div>
          <p className="muted">Mưa lớn nhất · {amounts.length
            ? measurement(max, "mm") : "Chưa có dữ liệu"}</p>
        </section>}
        <section className="role-card"><h3>Dự báo đến 24 giờ tới</h3>
          {hours.length && hourly ? <div className="role-table"><table>
            <thead><tr><th scope="col">Đến giờ (UTC+7)</th><th scope="col">Mưa</th><th scope="col">Xác suất mưa</th>
              <th scope="col">Nhiệt độ</th><th scope="col">Độ ẩm không khí</th><th scope="col">Gió</th></tr></thead>
            <tbody>{hours.map(({ time, index }) => <tr key={time}>
              <th scope="row">{local(time)}</th>
              <td>{measurement(hourly.precipitation?.[index], "mm")}</td>
              <td>{measurement(hourly.precipitation_probability?.[index], "%")}</td>
              {metrics.map(([id, , unit]) => <td key={id}>{measurement(hourly[id]?.[index], unit)}</td>)}
            </tr>)}</tbody>
          </table></div> : <p>Chưa có dự báo theo giờ.</p>}
        </section>
        <p className="muted">Cột mưa dùng tổng giáng thủy quy đổi. Lượng và xác suất tính cho giờ kết thúc ở mốc ghi trên bảng. Nguồn mô hình thời tiết tại điểm tham chiếu · <a href="https://open-meteo.com/en/docs" target="_blank" rel="noreferrer">Open-Meteo</a>.</p>
      </>}
  </section>;
}
