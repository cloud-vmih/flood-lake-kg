import { useEffect, useRef, useState } from "react";
import { Crosshair, Layers, LocateFixed, MapPin, Search, X } from "lucide-react";
import type { BasinGeometry, RoutingPoint } from "../../api/client";
import { folddiacritics, referenceLayers, within, type Focus, type Place, type ReferenceKey } from "./geography";
import { categories, type Facilities } from "./mapData";
import { forecastHours } from "./liveWeather";
import { mapMetrics, type Metric } from "./Overview";
import type { CommuneGroup } from "./useCommuneGroups";

export function MapTools({
  simple = false,
  places,
  geometry,
  focus,
  options,
  searchOptions = options,
  communes,
  selected,
  select,
  metric,
  setMetric,
  hours,
  setHours,
  reference,
  setReference,
  published,
  facilities,
  onFacilitySearch,
  showReference = false,
  routingPoints,
  live,
  historical,
  rainActive,
  onLocate,
  horizon,
  setHorizon,
  availableForecastHours,
}: {
  simple?: boolean;
  places: Place[];
  geometry: BasinGeometry | null;
  focus: (value: Focus) => void;
  options: string[];
  searchOptions?: string[];
  communes?: {
    groups?: CommuneGroup[]; value: string; select: (id: string) => void;
    loading: boolean; snapshot?: string; pinned?: boolean; unmapped: boolean;
  };
  selected: string;
  select: (id: string, area?: string) => void;
  metric: Metric;
  setMetric: (key: Metric) => void;
  hours: number;
  setHours: (value: number) => void;
  reference: ReferenceKey[];
  setReference: (keys: ReferenceKey[]) => void;
  published: boolean;
  facilities?: Facilities["features"];
  onFacilitySearch?: () => void;
  showReference?: boolean;
  routingPoints?: RoutingPoint[];
  live: boolean;
  historical?: boolean;
  rainActive: boolean;
  onLocate?: () => void;
  horizon: number;
  setHorizon: (n: number) => void;
  availableForecastHours?: ReadonlySet<number>;
}) {
  const [query, search] = useState("");
  const [open, setOpen] = useState(false);
  const host = useRef<HTMLDivElement>(null);
  const term = folddiacritics(query.trim());
  const hits: { name: string; focus: Focus; kind?: string }[] = term
    ? [
        ...searchOptions
          .filter((id) => id.includes(term))
          .map((id) => ({ name: "Lưu vực " + id, kind: "Lưu vực", focus: { basin: id } as Focus })),
        ...(routingPoints ?? [])
          .filter((point) => point.coordinates && folddiacritics(point.name).includes(term))
          .map((point) => ({ name: point.name, kind: point.point_type === "settlement" ? "Khu dân cư" : "Điểm tiếp cận",
            focus: { point: point.coordinates, routePointId: point.access_point_id } as Focus })),
        ...(facilities ?? [])
          .filter((f) => f.properties.name && folddiacritics(f.properties.name).includes(term))
          .map((f) => ({ name: f.properties.name!, kind: categories[f.properties.category]?.title ?? "Công trình",
            focus: { point: f.properties.center, facilityName: f.properties.name,
              facilityKind: categories[f.properties.category]?.title ?? "Công trình" } as Focus })),
        ...places
          .filter((p) => folddiacritics(p.properties.name).includes(term))
          .map((p) => ({ name: p.properties.name, kind: "Địa danh",
            focus: { point: p.geometry.coordinates, placeName: p.properties.name } as Focus })),
      ].sort((a, b) =>
        Number(folddiacritics(b.name) === term) - Number(folddiacritics(a.name) === term),
      ).slice(0, 7)
    : [];
  function go(value: Focus) {
    const point = value.point;
    const id = value.basin ?? (point && geometry?.features.find((f) => within(point, f))?.properties.basin_id);
    select(id ?? "", value.placeName);
    focus(value);
    search("");
  }
  useEffect(() => {
    function close(e: Event) {
      if (!host.current?.contains(e.target as Node)) {
        search("");
        setOpen(false);
      }
    }
    function escape(e: KeyboardEvent) {
      if (e.key === "Escape") {
        search("");
        setOpen(false);
      }
    }
    document.addEventListener("pointerdown", close);
    document.addEventListener("keydown", escape);
    return () => {
      document.removeEventListener("pointerdown", close);
      document.removeEventListener("keydown", escape);
    };
  }, []);
  return (
    <div className={"map-tools" + (onLocate ? " resident-map-tools" : "")} ref={host}>
      <div className="search-map">
        <Search size={17} />
        <input
          type="search"
          aria-label="Tìm lưu vực hoặc địa danh"
          placeholder="Tìm địa danh, công trình, mã lưu vực…"
          value={query}
          onFocus={() => setOpen(false)}
          onChange={(e) => {
            const value = e.target.value;
            search(value);
            if (value.trim().length >= 2) onFacilitySearch?.();
          }}
          onKeyDown={(e) => {
            if (e.key === "Enter" && hits[0]) go(hits[0].focus);
          }}
        />
        {term && (
          <div className="map-results">
            {hits.map(({ name, focus, kind }, i) => (
              <button key={i} aria-label={name} aria-description={kind} onClick={() => go(focus)}>
                {focus.point ? <MapPin /> : <Crosshair />}
                <span>{name}{kind && <small> · {kind}</small>}</span>
              </button>
            ))}
            {!hits.length && <p>Không có kết quả</p>}
          </div>
        )}
      </div>
      {onLocate && <button type="button" className="map-locate" onClick={onLocate} aria-label="Vị trí của tôi">
        <Crosshair /><span>Vị trí của tôi</span>
      </button>}
      {(!simple || showReference) && <div className="layer-picker">
        <button
          aria-label="Lớp bản đồ"
          aria-expanded={open}
          onClick={() => {
            search("");
            setOpen(!open);
          }}
        >
          <Layers />
          <span>Lớp bản đồ</span>
        </button>
        {open && (
          <section className="layer-list">
            <div className="rank-heading">
              <h3>Lớp nền tham khảo</h3>
              <button className="square" aria-label="Đóng lớp bản đồ" onClick={() => setOpen(false)}>
                <X />
              </button>
            </div>
            {(Object.keys(referenceLayers) as ReferenceKey[]).map((key) => (
              <label key={key}>
                <input
                  type="checkbox"
                  checked={reference.includes(key)}
                  onChange={() =>
                    setReference(
                      reference.includes(key) ? reference.filter((k) => k !== key) : [...reference, key],
                    )
                  }
                />
                {referenceLayers[key]} <i className={"key-" + key} />
              </label>
            ))}
            <p className="muted">
              Địa giới 2025. Phóng to để xem đường nhánh. Bạn có thể tìm công trình theo tên ngay trên thanh tìm kiếm.
            </p>
          </section>
        )}
      </div>}
      {!simple && !rainActive && live && !historical && metric === "runoff_mm" && (
        <select
          aria-label="Mốc dự báo bản đồ"
          value={horizon}
          onChange={(e) => setHorizon(Number(e.target.value))}
        >
          <option value={0}>Gần nhất</option>
          {forecastHours.map((n) => (
            <option value={n} key={n}>
              +{n} giờ{availableForecastHours && !availableForecastHours.has(n) && " · Chưa có dữ liệu"}
            </option>
          ))}
        </select>
      )}
      {!simple && !rainActive && published && (
        <>
          {(!live || !["rainfall_mm", "runoff_mm"].includes(metric)) && (
            <select aria-label="Lớp hiển thị" value={metric} onChange={(e) => setMetric(e.target.value as Metric)}>
              {Object.entries(mapMetrics).filter(([key]) => key !== "rainfall_mm").map(([key, row]) => (
                <option key={key} value={key}>
                  {row.label}
                </option>
              ))}
            </select>
          )}
          {!["landcover", "elevation", "soil_moisture"].includes(metric) &&
            (!live || !["rainfall_mm", "runoff_mm"].includes(metric)) && (
              <select aria-label="Cửa sổ" value={hours} onChange={(e) => setHours(Number(e.target.value))}>
                {[1, 3, 6].map((n) => (
                  <option key={n} value={n}>
                    {n} giờ
                  </option>
                ))}
              </select>
            )}
        </>
      )}
      {communes && <select aria-label="Lọc lưu vực theo xã/phường" value={communes.value}
        title={communes.snapshot ? `Địa giới ${communes.pinned ? "theo bản công bố" : "hiện hành"} · snapshot ${communes.snapshot}` : undefined}
        disabled={!communes.groups} onChange={(event) => communes.select(event.currentTarget.value)}>
        <option value="">{communes.loading ? "Đang đọc xã/phường…" : communes.groups ? "Tất cả xã/phường" : "Chưa có liên kết xã/phường"}</option>
        {communes.groups?.map(row => <option key={row.admin_id} value={row.admin_id}>{row.name || row.admin_id}</option>)}
        {communes.unmapped && <option value="unmapped">Chưa xác định xã/phường</option>}
      </select>}
      <select
        aria-label="Chọn lưu vực"
        value={selected}
        onChange={(e) => go({ basin: e.target.value })}
        disabled={!options.length}
      >
        <option value="">Lưu vực</option>
        {options.map((id) => (
          <option key={id} value={id}>
            {id}
          </option>
        ))}
      </select>
      <button className="square" title="Về toàn vùng" aria-label="Về toàn vùng" onClick={() => focus({})}>
        <LocateFixed />
      </button>
    </div>
  );
}
