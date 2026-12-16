import type { FeatureCollection, MultiLineString } from "geojson";
import {
  LngLatBounds,
  Map as MapLibreMap,
  Marker,
  NavigationControl,
  Popup,
  ScaleControl,
  type GeoJSONSource,
} from "maplibre-gl";
import { useEffect, useRef, useState } from "react";

import "maplibre-gl/dist/maplibre-gl.css";
import type { BasinGeometry, RoutingPoint, RoutingResult } from "../../api/client";
import { basinPriority, levels } from "./priority";
import { mapMetrics, type Metric, type PriorityFilter } from "./Overview";
import { categories, colorScale, isRaster, rasterSampler, valueLabel, type Facilities } from "./mapData";
import { addLabels, addReferenceLayers } from "./contextLayers";
import type { Place, Focus, ReferenceKey } from "./geography";

const EMPTY: FeatureCollection = { type: "FeatureCollection", features: [] };
const BASINS = "basins";
const ROUTES = "release-routes";
const OVERLAY = "release-context";

export default function BasinMap({
  layer,
  version,
  selected,
  onSelect,
  origin,
  destination,
  route,
  metric,
  filter,
  overlay,
  overlays,
  places,
  reference,
  facilities,
  focus,
  pickPoints,
  onPick,
  highlighted,
  published,
}: {
  reference: ReferenceKey[];
  facilities?: Facilities["features"];
  places: Place[];
  focus: Focus | null;
  pickPoints?: RoutingPoint[];
  onPick: (id: string | { longitude: number; latitude: number }) => void;
  highlighted?: string;
  published: boolean;
  layer: BasinGeometry | null;
  version?: string;
  selected: string;
  onSelect: (basin: string) => void;
  origin?: RoutingPoint;
  destination?: RoutingPoint;
  route?: RoutingResult;
  metric: Metric;
  filter: PriorityFilter;
  overlay?: FeatureCollection;
  overlays: string[];
}) {
  const host = useRef<HTMLDivElement>(null);
  const map = useRef<MapLibreMap | null>(null);
  const localLoaded = useRef(false);
  const lastFit = useRef("");
  const autoFrame = useRef<{ bounds: LngLatBounds; padding: number; maxZoom: number } | null>(null);
  const select = useRef(onSelect);
  const [ready, setReady] = useState(false);
  const [error, setError] = useState("");
  select.current = onSelect;
  const popup = useRef<Popup | null>(null);
  const sampler = useRef<ReturnType<typeof rasterSampler> | null>(null);
  useEffect(() => {
    sampler.current = isRaster(metric) ? rasterSampler(metric) : null;
  }, [metric]);
  const interaction = useRef({ metric, onPick, pickPoints, published });
  interaction.current = { metric, onPick, pickPoints, published };

  useEffect(() => {
    if (!host.current) return;
    let instance: MapLibreMap;
    try {
      instance = new MapLibreMap({
        container: host.current,
        center: [104, 21.35],
        zoom: 7,
        maxZoom: 17,
        attributionControl: false,
        style: {
          version: 8,
          sources: {},
          layers: [
            {
              id: "background",
              type: "background",
              paint: { "background-color": "#0b1827" },
            },
          ],
        },
      });
    } catch {
      setError("Trình duyệt chưa bật WebGL. Bạn vẫn có thể chọn lưu vực trong danh sách.");
      return;
    }
    map.current = instance;
    instance.addControl(new NavigationControl({ showCompass: false }), "top-right");
    instance.addControl(new ScaleControl({ maxWidth: 100, unit: "metric" }), "bottom-left");
    // The timeline and drawer can resize the map after the first camera fit.
    // Keep the full geometry visible until the user takes over the camera.
    instance.on("movestart", (event) => {
      if (event.originalEvent) autoFrame.current = null;
    });
    const observer = new ResizeObserver(() => {
      instance.resize();
      const frame = autoFrame.current;
      if (
        !frame ||
        !host.current ||
        Math.min(host.current.clientWidth, host.current.clientHeight) <= 2 * frame.padding
      )
        return;
      instance.fitBounds(frame.bounds, { padding: frame.padding, maxZoom: frame.maxZoom, duration: 0 });
    });
    observer.observe(host.current);
    instance.on("load", () => {
      instance.addSource(BASINS, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "basin-fill",
        type: "fill",
        source: BASINS,
        paint: {
          "fill-color": [
            "match",
            ["get", "display_priority"],
            "PRIORITY_REVIEW",
            levels.PRIORITY_REVIEW.color,
            "MONITOR",
            levels.MONITOR.color,
            "NOT_FLAGGED",
            levels.NOT_FLAGGED.color,
            levels.UNKNOWN.color,
          ],
          "fill-opacity": 0.56,
        },
      });
      instance.addLayer({
        id: "basin-boundary",
        type: "line",
        source: BASINS,
        paint: { "line-color": "#173744", "line-width": 1, "line-opacity": 0.85 },
      });
      instance.addLayer({
        id: "basin-selected",
        type: "line",
        source: BASINS,
        filter: ["==", ["get", "basin_id"], ""],
        paint: { "line-color": "#e8fafa", "line-width": 2.6 },
      });
      addReferenceLayers(instance);
      instance.addSource("points", { type: "geojson", data: EMPTY });
      instance.addSource(OVERLAY, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "context-rivers",
        source: OVERLAY,
        type: "line",
        filter: ["==", ["get", "kind"], "river"],
        paint: { "line-width": 2, "line-color": "#67c6ed" },
      });
      instance.addLayer({
        id: "context-roads",
        source: OVERLAY,
        type: "line",
        filter: ["==", ["get", "kind"], "road"],
        paint: {
          "line-width": 3,
          "line-color": ["case", ["==", ["get", "field_status"], "CONFIRMED_CLOSED"], "#f25e62", "#edbd6f"],
        },
      });
      instance.addLayer({
        id: "context-facilities",
        source: OVERLAY,
        type: "circle",
        filter: ["==", ["get", "kind"], "facility"],
        paint: {
          "circle-radius": 5,
          "circle-color": "#f2dbad",
          "circle-stroke-width": 1,
          "circle-stroke-color": "#182834",
        },
      });
      instance.addSource(ROUTES, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "route-baseline",
        source: ROUTES,
        type: "line",
        filter: ["==", ["get", "kind"], "baseline"],
        paint: { "line-width": 3, "line-color": "#edf0f3", "line-dasharray": [1.6, 1.6] },
      });
      instance.addLayer({
        id: "route-outline",
        type: "line",
        source: ROUTES,
        filter: ["==", ["get", "kind"], "main"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#102331", "line-width": 9 },
      });
      instance.addLayer({
        id: "route-alternative",
        type: "line",
        source: ROUTES,
        filter: ["==", ["get", "kind"], "alternative"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#d7a7fc", "line-width": 4, "line-dasharray": [1.3, 1.3] },
      });
      instance.addLayer({
        id: "route-main",
        type: "line",
        source: ROUTES,
        filter: ["==", ["get", "kind"], "main"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#55e2ff", "line-width": 5.5 },
      });
      instance.addLayer({
        id: "pick-points",
        source: "points",
        type: "circle",
        paint: {
          "circle-radius": 6,
          "circle-color": "#ffffff",
          "circle-stroke-color": "#0275bd",
          "circle-stroke-width": 2,
        },
      });
      const tooltip = document.createElement("div");
      tooltip.className = "geo-tooltip";
      tooltip.hidden = true;
      instance.getContainer().appendChild(tooltip);
      const canvas = instance.getCanvas();
      let activeCommune = "";
      function outline(code: string) {
        if (activeCommune === code) return;
        activeCommune = code;
        instance.setFilter("commune-focus", ["==", ["to-string", ["get", "code"]], code]);
      }
      function hide() {
        outline("");
        tooltip.hidden = true;
        canvas.style.cursor = "";
      }
      instance.on("mouseleave", hide);
      instance.on("movestart", hide);
      instance.on("mousemove", (event) => {
        const { pickPoints, metric, published } = interaction.current;
        const hits = instance.queryRenderedFeatures(event.point, {
          layers: pickPoints
            ? ["pick-points"]
            : [
                "asset-pin",
                "asset-area",
                "asset-line",
                "context-facilities",
                "context-rivers",
                "basin-fill",
                "commune-area",
                "roads",
                "local-roads",
                "rivers",
              ],
        });
        const basin = hits.find((h) => h.layer.id === "basin-fill")?.properties;
        const area = hits.find((h) => h.layer.id === "commune-area")?.properties;
        outline(String(area?.code ?? ""));
        const commune = area?.name;
        const asset = hits.find((h) => h.layer.id.startsWith("asset-"))?.properties;
        const other = hits.find(
          (h) => h.layer.id === "pick-points" || h.layer.id.startsWith("context-"),
        )?.properties;
        const road = hits.find((h) => ["roads", "local-roads"].includes(h.layer.id))?.properties;
        const river = hits.find((h) => h.layer.id === "rivers")?.properties;
        const info: string[] = [];
        if (other) info.push(other.name || other.label);
        if (asset) info.push(asset.name || asset.title, asset.name ? asset.title : "");
        if (commune) info.push(commune);
        if (basin) info.push("Lưu vực " + basin.basin_id);
        if (!pickPoints && isRaster(metric)) {
          const label = sampler.current?.(event.lngLat.lng, event.lngLat.lat);
          if (label) info.push(mapMetrics[metric].label + " · " + label);
        } else if (basin && metric !== "priority") {
          info.push(
            mapMetrics[metric].label +
              " · " +
              (basin[metric] == null
                ? "Thiếu dữ liệu"
                : valueLabel(Number(basin[metric])) + " " + mapMetrics[metric].unit),
          );
        } else if (basin && published) info.push(levels[basinPriority(basin)].label);
        if (road) info.push("Đường OSM · " + road.highway);
        if (river) info.push("Sông suối · Bậc " + river.order);
        if (pickPoints && !other) {
          info.push(`Ghim tại ${event.lngLat.lat.toFixed(5)}, ${event.lngLat.lng.toFixed(5)}`);
        }
        if (!info.some(Boolean)) {
          hide();
          return;
        }
        canvas.style.cursor = basin || asset || other ? "pointer" : pickPoints ? "crosshair" : "";
        tooltip.textContent = info.filter(Boolean).join("\n");
        tooltip.hidden = false;
        tooltip.style.left =
          Math.max(5, Math.min(canvas.clientWidth - tooltip.offsetWidth - 5, event.point.x + 14)) + "px";
        tooltip.style.top = Math.max(5, event.point.y - tooltip.offsetHeight - 10) + "px";
      });
      instance.on("click", (event) => {
        const { pickPoints, onPick } = interaction.current;
        popup.current?.remove();
        if (!pickPoints) {
          const asset = instance.queryRenderedFeatures(event.point, {
            layers: ["asset-pin", "asset-line", "asset-area"],
          })[0]?.properties;
          if (asset) {
            const node = document.createElement("div");
            const title = document.createElement("strong");
            title.textContent = asset.name || "Chưa có tên";
            node.append(
              title,
              document.createElement("br"),
              asset.title,
              document.createElement("br"),
              asset.membership,
            );
            popup.current = new Popup({ className: "asset-popup", closeOnClick: false, maxWidth: "260px" })
              .setLngLat(event.lngLat)
              .setDOMContent(node)
              .addTo(instance);
            hide();
            return;
          }
        }
        const hit = instance.queryRenderedFeatures(event.point, {
          layers: pickPoints ? ["pick-points"] : ["basin-fill"],
        })[0];
        if (!pickPoints) {
          const area = instance.queryRenderedFeatures(event.point, { layers: ["commune-area"] })[0]?.properties;
          const sample = sampler.current?.(event.lngLat.lng, event.lngLat.lat);
          if (area || sample) {
            const details = [area?.name, sample].filter(Boolean).join(" · ");
            popup.current = new Popup({ className: "asset-popup", closeOnClick: false })
              .setLngLat(event.lngLat)
              .setText(details)
              .addTo(instance);
          }
        }
        if (pickPoints) {
          onPick(hit?.properties.id ?? { longitude: event.lngLat.lng, latitude: event.lngLat.lat });
        } else if (hit) select.current(String(hit.properties.basin_id));
        hide();
      });
      setReady(true);
    });
    return () => {
      observer.disconnect();
      instance.remove();
      map.current = null;
      lastFit.current = "";
    };
  }, []);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
    const source = instance.getSource<GeoJSONSource>(BASINS);
    source?.setData(
      layer
        ? {
            type: "FeatureCollection",
            features: layer.features
              .filter(({ properties }) => filter === "ALL" || basinPriority(properties) === filter)
              .map((feature) => ({
                ...feature,
                properties: { ...feature.properties, display_priority: basinPriority(feature.properties) },
              })),
          }
        : EMPTY,
    );
    if (metric === "priority") {
      instance.setPaintProperty("basin-fill", "fill-color", [
        "match",
        ["get", "display_priority"],
        "PRIORITY_REVIEW",
        levels.PRIORITY_REVIEW.color,
        "MONITOR",
        levels.MONITOR.color,
        "NOT_FLAGGED",
        levels.NOT_FLAGGED.color,
        levels.UNKNOWN.color,
      ]);
    } else if (!isRaster(metric)) {
      const { colors, high } = colorScale(
        metric,
        Math.max(0, ...(layer?.features ?? []).map((f) => f.properties[metric] ?? 0)),
      );
      instance.setPaintProperty("basin-fill", "fill-color", [
        "case",
        ["has", metric],
        [
          "case",
          ["==", ["get", metric], null],
          levels.UNKNOWN.color,
          [
            "interpolate",
            ["linear"],
            ["to-number", ["get", metric]],
            ...colors.flatMap((color, index) => [(index * high) / (colors.length - 1), color]),
          ],
        ],
        levels.UNKNOWN.color,
      ]);
    }
    if (!layer || !version || lastFit.current === version) return;
    const bounds = new LngLatBounds();
    for (const feature of layer.features) {
      const polygons =
        feature.geometry.type === "Polygon" ? [feature.geometry.coordinates] : feature.geometry.coordinates;
      for (const polygon of polygons) {
        for (const [longitude, latitude] of polygon[0] ?? []) bounds.extend([longitude, latitude]);
      }
    }
    if (!bounds.isEmpty()) {
      instance.resize();
      autoFrame.current = { bounds, padding: 32, maxZoom: 11 };
      instance.fitBounds(bounds, { padding: 32, duration: 0, maxZoom: 11 });
      lastFit.current = version;
    }
  }, [ready, layer, version, filter, metric]);

  useEffect(() => {
    if (!ready) return;
    map.current?.getSource<GeoJSONSource>(OVERLAY)?.setData(
      overlay
        ? {
            ...overlay,
            features: overlay.features.filter((feature) => overlays.includes(String(feature.properties?.kind))),
          }
        : EMPTY,
    );
  }, [ready, overlay, overlays]);

  useEffect(() => {
    if (ready) map.current?.setFilter("basin-selected", ["==", ["get", "basin_id"], selected]);
  }, [ready, selected]);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
    const routes: FeatureCollection<MultiLineString> = { type: "FeatureCollection", features: [] };
    const bounds = new LngLatBounds();
    for (const [kind, path] of [
      ["baseline", route?.baseline],
      ["alternative", route?.alternative ?? route?.detour],
      ["main", route?.risk_aware],
    ] as const) {
      if (!path) continue;
      routes.features.push({ type: "Feature", geometry: path.geometry, properties: { kind } });
      for (const line of path.geometry.coordinates) {
        for (const [lng, lat] of line) bounds.extend([lng, lat]);
      }
    }
    instance.getSource<GeoJSONSource>(ROUTES)?.setData(routes);
    const markers: Marker[] = [];
    for (const [side, text, letter, point] of [
      ["origin", "Điểm đi", "A", origin],
      ["destination", "Điểm đến", "B", destination],
    ] as const) {
      if (!point?.coordinates) continue;
      const location = route?.pins?.[side]?.coordinates ?? point.coordinates;
      bounds.extend(location);
      const pin = document.createElement("div");
      pin.className = `route-marker route-marker-${side}`;
      pin.setAttribute("role", "img");
      pin.setAttribute("aria-label", `${text} ${point.name}`);
      const letterMark = document.createElement("strong");
      letterMark.textContent = letter;
      const label = document.createElement("span");
      label.textContent = point.name;
      pin.append(letterMark, label);
      markers.push(new Marker({ element: pin, anchor: "bottom" }).setLngLat(location).addTo(instance));
    }
    if (origin && destination && !bounds.isEmpty()) {
      autoFrame.current = { bounds, padding: 72, maxZoom: 16 };
      instance.fitBounds(bounds, { padding: 72, duration: 250, maxZoom: 16 });
    }
    return () => markers.forEach((marker) => marker.remove());
  }, [ready, origin, destination, route]);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
    const showRoads = pickPoints !== undefined || reference.includes("roads");
    const layers = {
      relief: ["relief"],
      rivers: ["rivers", "river-casing"],
      roads: ["roads", "road-casing", "local-roads"],
      communes: ["communes", "commune-area", "commune-casing", "commune-focus"],
      basins: ["basin-boundary"],
      places: [],
    };
    for (const key of Object.keys(layers) as ReferenceKey[]) {
      for (const id of layers[key])
        instance.setLayoutProperty(
          id,
          "visibility",
          (key === "roads" ? showRoads : reference.includes(key)) ? "visible" : "none",
        );
    }
    const loadLocal = () => {
      if (showRoads && instance.getZoom() >= 9 && !localLoaded.current) {
        localLoaded.current = true;
        instance.getSource<GeoJSONSource>("local-roads")?.setData("/themes/local-roads.geojson");
      }
    };
    loadLocal();
    instance.on("zoomend", loadLocal);
    const removeLabels = reference.includes("places") ? addLabels(instance, places) : null;
    return () => {
      instance.off("zoomend", loadLocal);
      removeLabels?.();
    };
  }, [ready, reference, places, !!pickPoints]);

  useEffect(() => {
    if (!ready || !map.current) return;
    map.current.getSource<GeoJSONSource>("points")?.setData({
      type: "FeatureCollection",
      features: (pickPoints ?? []).flatMap((p) =>
        p.coordinates
          ? [
              {
                type: "Feature" as const,
                properties: { name: p.name, id: p.access_point_id },
                geometry: { type: "Point" as const, coordinates: p.coordinates },
              },
            ]
          : [],
      ),
    });
  }, [pickPoints, ready]);

  const applied = useRef<Focus | null>(null);
  useEffect(() => {
    const instance = map.current;
    if (!instance || !ready || !focus || applied.current === focus) return;
    autoFrame.current = null;
    if (focus.point) instance.easeTo({ center: focus.point as [number, number], zoom: 11, duration: 450 });
    else {
      const features = layer?.features.filter((f) => !focus.basin || f.properties.basin_id === focus.basin);
      if (!features?.length) return;
      const bounds = new LngLatBounds();
      for (const { geometry: g } of features) {
        for (const polygon of g.type === "Polygon" ? [g.coordinates] : g.coordinates)
          for (const [x, y] of polygon[0]) bounds.extend([x, y]);
      }
      if (!bounds.isEmpty()) {
        const padding = focus.basin ? 45 : 32;
        autoFrame.current = { bounds, padding, maxZoom: 12 };
        instance.fitBounds(bounds, { padding, maxZoom: 12, duration: 400 });
      }
    }
    applied.current = focus;
  }, [ready, focus, layer]);

  useEffect(() => {
    const instance = map.current;
    if (!instance || !ready) return;
    const id = highlighted ?? "";
    instance.setPaintProperty("context-facilities", "circle-radius", ["case", ["==", ["get", "id"], id], 10, 5]);
    for (const key of ["context-roads", "context-rivers"]) {
      instance.setPaintProperty(key, "line-width", [
        "case",
        ["==", ["get", key === "context-roads" ? "road_edge_id" : "id"], id],
        7,
        2.5,
      ]);
    }
    const item =
      highlighted &&
      overlay?.features.find((f) => [f.properties?.id, f.properties?.road_edge_id].includes(highlighted));
    if (item) autoFrame.current = null;
    if (item && item.geometry.type === "Point")
      instance.easeTo({ center: item.geometry.coordinates as [number, number], zoom: 12 });
    else if (item && (item.geometry.type === "LineString" || item.geometry.type === "MultiLineString")) {
      const bounds = new LngLatBounds();
      for (const [x, y] of item.geometry.type === "LineString"
        ? item.geometry.coordinates
        : item.geometry.coordinates.flat())
        bounds.extend([x, y]);
      if (!bounds.isEmpty()) instance.fitBounds(bounds, { padding: 55, maxZoom: 13 });
    }
  }, [ready, highlighted, overlay]);

  useEffect(() => {
    if (!ready || !map.current) return;
    popup.current?.remove();
    for (const id of ["landcover", "elevation"])
      map.current.setLayoutProperty(id, "visibility", metric === id ? "visible" : "none");
    map.current.setPaintProperty(
      "basin-fill",
      "fill-opacity",
      isRaster(metric) ? 0 : metric !== "priority" ? 0.86 : published ? 0.58 : 0.19,
    );
  }, [ready, published, metric]);
  useEffect(() => {
    if (!ready || !map.current) return;
    popup.current?.remove();
    const data: FeatureCollection = { type: "FeatureCollection", features: [] };
    for (const { properties, geometry } of facilities ?? []) {
      const { category, center, name, basins } = properties;
      const p = {
        name,
        title: categories[category]?.title ?? category,
        color: categories[category]?.color ?? "#fff",
        membership: basins.length ? "Lưu vực " + basins.join(", ") : "Chưa gắn lưu vực",
      };
      data.features.push({ type: "Feature", geometry, properties: p });
      if (geometry.type.includes("Polygon"))
        data.features.push({ type: "Feature", geometry: { type: "Point", coordinates: center }, properties: p });
    }
    map.current.getSource<GeoJSONSource>("infrastructure")?.setData(data);
  }, [ready, facilities]);
  return (
    <div className="map-canvas">
      <div ref={host} className="map-host" aria-label="Bản đồ các tiểu lưu vực Sơn La" />
      {error && (
        <p className="map-error" role="status">
          {error}
        </p>
      )}
    </div>
  );
}
