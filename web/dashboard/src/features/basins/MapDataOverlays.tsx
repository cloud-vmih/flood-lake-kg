import { Layers } from "lucide-react";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { BasinGeometry, BasinLayer } from "../../api/client";
import { basinReferencePoint } from "./geography";
import { RainScale } from "./MapThemes";
import { colorScale, rasterSampler, sourceNames, useRainMap, useThematicMap, valueLabel } from "./mapData";
import { rainStops } from "./rainPalette";
import rasters from "./rasters.json";

const controls = {
  rainfall_mm: { label: "Mưa", source: "Gold / Silver · tô lưu vực", unit: "mm" },
  runoff_mm: { label: "Runoff bề mặt", source: "Gold · viền nét đứt", unit: "mm" },
  soil_moisture: { label: "Độ ẩm đất 0–7 cm", source: "Silver ERA5-Land · dấu tròn", unit: "m³/m³" },
  landcover: { label: "Lớp phủ bề mặt", source: "ESA WorldCover 2021 · lớp tĩnh", unit: "nhóm" },
  elevation: { label: "Độ cao", source: "Copernicus DEM GLO-30 · lớp tĩnh", unit: "m" },
} as const;

type OverlayKey = keyof typeof controls;
export type MapDataLayers = Partial<Record<OverlayKey, number>>;
export const overlayKeys = Object.keys(controls) as OverlayKey[];

export function useOverlaySurfaces(settings: MapDataLayers | undefined, geometry: BasinGeometry | null,
                                   published: BasinLayer | null, scope: string, version: string | undefined,
                                   clock: string | undefined, rainHours: number, live: boolean, historical: boolean) {
  const release = published?.release_id;
  const rain = useRainMap(geometry, version, scope, {
    active: settings?.rainfall_mm !== undefined && Boolean(clock), publicRead: false, forecast: false,
    hours: rainHours, target: clock, release: live ? undefined : release, historical, source: "rain",
  });
  const moisture = useThematicMap(geometry, version, scope, "soil_moisture", false, clock,
    "", "", "", settings?.soil_moisture !== undefined, "", release);
  const clockTime = clock ? Date.parse(clock) : NaN;
  const rainTime = rain.surface?.window_end;
  const moistureTime = moisture.surface?.window_end;
  const sameRain = Boolean(rainTime && clockTime === Date.parse(rainTime));
  const sameMoisture = Boolean(moistureTime && clockTime === Date.parse(moistureTime));
  const sameRunoff = Boolean(published && clockTime === Date.parse(published.target_time));
  const rainSurface = sameRain ? rain.surface : undefined;
  const moistureSurface = sameMoisture ? moisture.surface : undefined;
  const runoff = sameRunoff ? published : null;
  const runoffCount = runoff?.features.filter(feature => Number.isFinite(feature.properties.runoff_mm)).length ?? 0;
  const mapGeometry = useMemo(() => {
    if (!geometry || !settings) return geometry;
    const runoffById = new Map(runoff?.features.map(({ properties }) => [properties.basin_id, properties.runoff_mm]));
    return { ...geometry, features: geometry.features.map(feature => {
      const id = feature.properties.basin_id;
      return { ...feature, properties: { ...feature.properties,
        rainfall_mm: rainSurface?.values[id] ?? null,
        runoff_mm: runoffById.get(id) ?? null,
        soil_moisture: moistureSurface?.values[id] ?? null,
      } };
    }) };
  }, [geometry, settings, runoff, rainSurface, moistureSurface]);
  return { mapGeometry, rain, moisture, rainTime, moistureTime, runoffCount, rainSurface, moistureSurface };
}

function useRasterReading(layer: "landcover" | "elevation", active: boolean, point?: [number, number]) {
  const [sampler, setSampler] = useState<{ read: ReturnType<typeof rasterSampler> }>();
  useEffect(() => {
    if (!active || sampler) return;
    let activeRequest = true;
    const read = rasterSampler(layer, () => { if (activeRequest) setSampler({ read }); });
    return () => { activeRequest = false; };
  }, [active, layer, sampler]);
  if (!active || !point) return "";
  return sampler ? sampler.read(...point) || "Thiếu dữ liệu tại điểm tham chiếu" : "Đang tải lớp tĩnh…";
}

export function MapDataOverlays({ settings, update, state, clock, basin, hours, rainHours, setRainHours, localTime }: {
  settings: MapDataLayers;
  update: (key: OverlayKey, opacity: number | undefined) => void;
  state: ReturnType<typeof useOverlaySurfaces>;
  clock?: string;
  basin: string;
  hours: number;
  rainHours: number;
  setRainHours: (hours: number) => void;
  localTime: (stamp: string) => string;
}) {
  const selectedFeature = state.mapGeometry?.features.find(feature => feature.properties.basin_id === basin);
  const point = useMemo(() => selectedFeature && basinReferencePoint(selectedFeature), [selectedFeature]);
  const cover = useRasterReading("landcover", settings.landcover !== undefined, point);
  const elevation = useRasterReading("elevation", settings.elevation !== undefined, point);
  const dynamic = {
    rainfall_mm: { source: state.rainSurface?.source, time: state.rainTime, count: state.rainSurface ? state.rain.count : 0,
      message: state.rainSurface ? state.rain.message : state.rainTime ? "Nguồn mưa khác giờ bản đồ" : state.rain.message },
    runoff_mm: { source: undefined, time: undefined, count: state.runoffCount, message: "" },
    soil_moisture: { source: state.moistureSurface?.source, time: state.moistureTime,
      count: state.moistureSurface ? state.moisture.count : 0,
      message: state.moistureTime && !state.moistureSurface ? "Nguồn độ ẩm khác giờ bản đồ" : state.moisture.message },
  };
  const total = Object.keys(settings).length;
  const rainCoverage = state.rainSurface?.coverage?.[basin];
  const picker = useRef<HTMLDetailsElement>(null);
  useLayoutEffect(() => {
    const details = picker.current;
    const panel = details?.closest<HTMLElement>(".map-panel");
    const toolbar = details?.parentElement;
    if (!panel || !toolbar || !details) return;
    const observer = new ResizeObserver(() => {
      details.style.setProperty("--overlay-menu-height", Math.max(0, panel.clientHeight - toolbar.offsetHeight - 12) + "px");
    });
    observer.observe(panel);
    observer.observe(toolbar);
    return () => observer.disconnect();
  }, []);
  return <details className="map-data-picker" ref={picker}>
    <summary><Layers size={15} /> Chồng lớp dữ liệu{total > 0 && <b>{total}</b>}</summary>
    <section className="map-data-list" aria-label="Chồng lớp dữ liệu bản đồ">
      <p>{clock ? "Mốc bản đồ " + localTime(clock) + " · UTC+7" : "Chưa có mốc cho lớp dữ liệu theo giờ"}</p>
      <p className="muted">Viền liền thể hiện mức nguy cơ khi chồng lớp.</p>
      {overlayKeys.map(key => {
        const { label, unit, source } = controls[key];
        const opacity = settings[key];
        const raster = key === "landcover" || key === "elevation" ? key : undefined;
        const signal = key === "rainfall_mm" || key === "runoff_mm" || key === "soil_moisture" ? key : undefined;
        const current = signal && dynamic[signal];
        const value = signal && selectedFeature?.properties[signal];
        const reading = raster ? (raster === "landcover" ? cover : elevation) || "Thiếu dữ liệu tại điểm tham chiếu"
          : typeof value === "number" ? valueLabel(value) + " " + unit : "Thiếu dữ liệu tại mốc này";
        return <div className="map-data-row" key={key}>
          <label><input type="checkbox" checked={opacity !== undefined}
            onChange={event => update(key, event.currentTarget.checked ? (raster ? 0.58 : 0.8) : undefined)} />{label}</label>
          <small>{source}{current && current.source && " · " + (sourceNames[current.source] ?? current.source)} · {unit}</small>
          {opacity !== undefined && <>
            <label className="map-data-opacity">Độ đậm
              <input type="range" aria-label={"Độ đậm " + label} value={Math.round(opacity * 100)} min={0} max={100}
                onChange={event => update(key, Number(event.currentTarget.value) / 100)} />
              <span>{Math.round(opacity * 100)}%</span>
            </label>
            {key === "rainfall_mm" && <>
              <label>Cửa sổ mưa lớp chồng
                <select value={rainHours} onChange={event => setRainHours(Number(event.currentTarget.value))}>
                  {[1, 3, 6].map(window => <option key={window} value={window}>{window} giờ</option>)}
                </select>
              </label>
              <RainScale stops={rainStops(rainHours)} unit="mm" missingColor={null} />
            </>}
            {key === "runoff_mm" && <><small>Cửa sổ Gold {hours} giờ</small><OverlayRamp type={key} high={50} /></>}
            {key === "soil_moisture" && <OverlayRamp type={key} high={0.6} />}
            {raster && <div className="map-data-swatches">
              {rasters[raster].map(entry => <span key={entry.label}><i style={{ backgroundColor: entry.color }} />{entry.label}</span>)}
            </div>}
            {current && <small>{current.time && "Giờ nguồn " + localTime(current.time) + " · "}
              {current.message || (current.count ? `${current.count} lưu vực có dữ liệu` : "Thiếu dữ liệu tại mốc này")}
            </small>}
            {key === "soil_moisture" && state.moistureSurface?.snapshot_id &&
              <small>Snapshot Silver {state.moistureSurface.snapshot_id}</small>}
            {basin && <strong>{basin} · {reading}{raster && point && " · điểm tham chiếu"}</strong>}
            {key === "rainfall_mm" && typeof rainCoverage === "number" &&
              <small>Độ phủ dữ liệu mưa tại lưu vực {valueLabel(rainCoverage * 100)}%</small>}
          </>}
        </div>;
      })}
    </section>
  </details>;
}

function OverlayRamp({ type, high }: { type: "runoff_mm" | "soil_moisture"; high: number }) {
  const { colors } = colorScale(type, high);
  return <div className="map-data-swatches">
    {colors.map((color, i) => <span key={color}><i style={{ backgroundColor: color }} />
      {i === colors.length - 1 && "≥"}{valueLabel(i * high / (colors.length - 1))}</span>)}
    <span><i className="transparent-swatch" />Thiếu dữ liệu</span>
  </div>;
}
