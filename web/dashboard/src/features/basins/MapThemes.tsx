import { Building2, CloudRain, Droplets, Mountain, ShieldAlert, Trees, Waves } from "lucide-react";
import { mapMetrics, type Metric } from "./Overview";
import {
  categories,
  isRaster,
  colorScale,
  valueLabel,
  sourceNames,
  type Facilities,
  type useThematicMap,
} from "./mapData";
import rasters from "./rasters.json";
import { levels } from "./priority";
import { rainBandLabel, rainColors, rainMissing, rainStops } from "./rainPalette";
import "./mapLayers.css";

export const themes = [
  ["priority", "Nguy cơ", ShieldAlert],
  ["rainfall_mm", "Lượng mưa", CloudRain],
  ["runoff_mm", "Dòng chảy mặt", Waves],
  ["soil_moisture", "Độ ẩm", Droplets],
  ["landcover", "Lớp phủ", Trees],
  ["elevation", "Độ cao", Mountain],
] as const;

export function MapThemes({
  metric,
  setMetric,
  assets,
  toggle,
  trial,
  toggleTrial,
}: {
  metric: Metric;
  setMetric: (k: Metric) => void;
  assets: boolean;
  toggle: () => void;
  trial?: boolean;
  toggleTrial?: () => void;
}) {
  return (
    <div className="theme-tabs" role="group" aria-label="Bản đồ chuyên đề">
      {themes.filter(([key]) => key !== "priority" && key !== "rainfall_mm").map(([key, label, Icon]) => (
        <button key={key} aria-pressed={metric === key} onClick={() => setMetric(key)}>
          <Icon />
          {label}
        </button>
      ))}
      {toggleTrial && <button aria-pressed={trial} onClick={toggleTrial}>
        <ShieldAlert /> Nguy cơ thử nghiệm
      </button>}
      <button className="asset-toggle" aria-pressed={assets} onClick={toggle}>
        <Building2 />
        Công trình
      </button>
    </div>
  );
}

export function AssetFilters({
  data,
  failed,
  hidden,
  change,
}: {
  data?: Facilities;
  failed?: boolean;
  hidden: string[];
  change: (keys: string[]) => void;
}) {
  return (
    <div className="asset-filter" role="group" aria-label="Nhóm công trình Silver">
      {failed ? (
        <span role="alert">Không đọc được công trình Silver</span>
      ) : !data ? (
        <span>Đang tải công trình…</span>
      ) : (
        <>
          {Object.entries(categories).map(([key, { color, title }]) => {
            const count = data.features.filter((f) => f.properties.category === key).length;
            return count ? (
              <button
                key={key}
                aria-pressed={!hidden.includes(key)}
                onClick={() => change(hidden.includes(key) ? hidden.filter((k) => k !== key) : [...hidden, key])}
              >
                <i style={{ background: color }} />
                {title} <b>{count}</b>
              </button>
            ) : null;
          })}
        </>
      )}
    </div>
  );
}

type MapState = ReturnType<typeof useThematicMap>;
const shortTime = (s: string) =>
  new Date(s).toLocaleTimeString("vi-VN", {
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
    timeZone: "Asia/Ho_Chi_Minh",
  });
export function ThemeCaption({
  metric,
  state,
  live,
  hours,
  clock,
  localTime,
  now,
}: {
  metric: Metric;
  state: MapState;
  live: boolean;
  hours: number;
  clock?: string;
  localTime: (s: string) => string;
  now: number;
}) {
  if (metric === "landcover") return <>Lớp phủ · ESA WorldCover 2021</>;
  if (metric === "elevation") return <>Độ cao (m) · Copernicus DEM GLO-30</>;
  const { surface, count, message, mapped } = state;
  const end = surface?.window_end;
  const forecast = !!surface?.model_run_time;
  const late = live && end && Date.parse(end) < now - (forecast ? 0 : 3600000);
  if (message)
    return (
      <>
        {mapMetrics[metric].label} · {message}
      </>
    );
  return (
    <>
      {end && surface?.source ? (
        <>
          {sourceNames[surface.source] ?? surface.source} · {surface.status === "PROVISIONAL" ? "Tạm tính" : surface.status === "PUBLISHED" ? "Đã công bố" : "Silver"} ·{" "}
          {surface.window_start ? shortTime(surface.window_start) + "–" : ""}
          {localTime(end)}
          {late && <strong> · {forecast ? "Đã qua" : "Dữ liệu cũ"}</strong>}
        </>
      ) : (
        <>
          Gold · {mapMetrics[metric].label} · {hours} giờ{clock ? " · " + localTime(clock) : ""}
        </>
      )}
      <small>
        {count}/{mapped?.features.length ?? 0} lưu vực có dữ liệu
        {forecast ? " · Cycle " + localTime(surface!.model_run_time!) : ""}
      </small>
    </>
  );
}

export function RainScale({ stops, unit, missingColor = rainMissing }: {
  stops: number[]; unit: string; missingColor?: string | null;
}) {
  return <div className="native-rain-legend" role="group" aria-label="Thang màu lượng mưa">
    <strong>{unit}</strong>
    {stops.map((_, index) => <span key={index}>
      <i style={{ background: rainColors[index] }} />{rainBandLabel(index, stops, valueLabel)}
    </span>)}
    <span><i className={missingColor ? "" : "transparent-swatch"} style={{ backgroundColor: missingColor ?? undefined }} />Thiếu dữ liệu</span>
  </div>;
}

export function ThemeLegend({ metric, state, selected, rainHours = 1 }: {
  metric: Metric; state: MapState; selected: string; rainHours?: number;
}) {
  if (isRaster(metric))
    return (
      <>
        {metric === "elevation" && <strong>Độ cao (m)</strong>}
        {rasters[metric].map((row) => (
          <span key={row.label}>
            <i style={{ background: row.color }} />
            {row.label}
          </span>
        ))}
      </>
    );
  if (metric === "priority") return null;
  const { colors, high } = colorScale(metric, state.max);
  const value = state.mapped?.features.find((f) => f.properties.basin_id === selected)?.properties[metric];
  if (metric === "rainfall_mm") return <>
    <RainScale stops={rainStops(rainHours)} unit="mm" />
    {selected && <span>{selected} <b>{value == null ? "Thiếu dữ liệu" : valueLabel(value) + " mm"}</b></span>}
  </>;
  const zeroOnly = state.max === 0 && !metric.startsWith("soil_moisture");
  return (
    <>
      {state.count > 0 && (
        <span>
          {mapMetrics[metric].label} · 0
          {zeroOnly ? (
            <i style={{ background: colors[0] }} />
          ) : (
            <>
              <i
                className="metric-ramp"
                style={{ background: "linear-gradient(to right," + colors.join(",") + ")" }}
              />
              {valueLabel(high)}
              {metric.startsWith("soil_moisture") ? "+" : ""}
            </>
          )}
          {mapMetrics[metric].unit}
        </span>
      )}
      <span>
        <i style={{ background: levels.UNKNOWN.color }} />
        Thiếu dữ liệu
      </span>
      {selected && (
        <span>
          {selected} <b>{value == null ? "—" : valueLabel(value) + " " + mapMetrics[metric].unit}</b>
        </span>
      )}
    </>
  );
}
