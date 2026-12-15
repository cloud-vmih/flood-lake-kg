import type { FeatureCollection, MultiLineString } from "geojson";
import {
  LngLatBounds, Map as MapLibreMap, Marker, NavigationControl, ScaleControl, type GeoJSONSource,
} from "maplibre-gl";
import { useEffect, useRef, useState } from "react";

import "maplibre-gl/dist/maplibre-gl.css";
import type { BasinGeometry, RoutingPoint, RoutingResult } from "../../api/client";
import { basinPriority, levels } from "./priority";
import type { Metric, PriorityFilter } from "./Overview";

const EMPTY: FeatureCollection = { type: "FeatureCollection", features: [] };
const BASINS = "basins";
const ROUTES = "release-routes";
const OVERLAY = "release-context";

export default function BasinMap({ layer, version, selected, onSelect, origin, destination, route, metric, filter, overlay, overlays }: {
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
  const lastFit = useRef("");
  const select = useRef(onSelect);
  const [ready, setReady] = useState(false);
  const [error, setError] = useState("");
  select.current = onSelect;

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
        style: { version: 8, sources: {}, layers: [{
          id: "background", type: "background", paint: { "background-color": "#102331" },
        }] },
      });
    } catch {
      setError("Trình duyệt chưa bật WebGL. Bạn vẫn có thể chọn lưu vực trong danh sách.");
      return;
    }
    map.current = instance;
    instance.addControl(new NavigationControl({ showCompass: false }), "top-right");
    instance.addControl(new ScaleControl({ maxWidth: 100, unit: "metric" }), "bottom-left");
    const observer = new ResizeObserver(() => instance.resize());
    observer.observe(host.current);
    instance.on("load", () => {
      instance.addSource(BASINS, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "basin-fill", type: "fill", source: BASINS,
        paint: {
          "fill-color": ["match", ["get", "display_priority"],
            "PRIORITY_REVIEW", levels.PRIORITY_REVIEW.color,
            "MONITOR", levels.MONITOR.color,
            "NOT_FLAGGED", levels.NOT_FLAGGED.color,
            levels.UNKNOWN.color],
          "fill-opacity": 0.69,
        },
      });
      instance.addLayer({
        id: "basin-boundary", type: "line", source: BASINS,
        paint: { "line-color": "#173744", "line-width": 1, "line-opacity": 0.85 },
      });
      instance.addLayer({
        id: "basin-selected", type: "line", source: BASINS,
        filter: ["==", ["get", "basin_id"], ""],
        paint: { "line-color": "#e8fafa", "line-width": 2.6 },
      });
      instance.addSource(OVERLAY, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "context-rivers", source: OVERLAY, type: "line", filter: ["==", ["get", "kind"], "river"],
        paint: { "line-width": 2, "line-color": "#67c6ed" },
      });
      instance.addLayer({
        id: "context-roads", source: OVERLAY, type: "line", filter: ["==", ["get", "kind"], "road"],
        paint: { "line-width": 3, "line-color": ["case", ["==", ["get", "field_status"], "CONFIRMED_CLOSED"],
          "#f25e62", "#edbd6f"] },
      });
      instance.addLayer({
        id: "context-facilities", source: OVERLAY, type: "circle", filter: ["==", ["get", "kind"], "facility"],
        paint: { "circle-radius": 5, "circle-color": "#f2dbad", "circle-stroke-width": 1, "circle-stroke-color": "#182834" },
      });
      instance.addSource(ROUTES, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "route-baseline", source: ROUTES, type: "line", filter: ["==", ["get", "kind"], "baseline"],
        paint: { "line-width": 3, "line-color": "#edf0f3", "line-dasharray": [1.6, 1.6] },
      });
      instance.addLayer({
        id: "route-outline", type: "line", source: ROUTES,
        filter: ["==", ["get", "kind"], "main"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#102331", "line-width": 9 },
      });
      instance.addLayer({
        id: "route-alternative", type: "line", source: ROUTES,
        filter: ["==", ["get", "kind"], "alternative"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#d7a7fc", "line-width": 4, "line-dasharray": [1.3, 1.3] },
      });
      instance.addLayer({
        id: "route-main", type: "line", source: ROUTES,
        filter: ["==", ["get", "kind"], "main"],
        layout: { "line-join": "round", "line-cap": "round" },
        paint: { "line-color": "#55e2ff", "line-width": 5.5 },
      });
      instance.on("click", "basin-fill", (event) => {
        const id = event.features?.[0]?.properties.basin_id;
        if (typeof id === "string") select.current(id);
      });
      instance.on("mouseenter", "basin-fill", () => { instance.getCanvas().style.cursor = "pointer"; });
      instance.on("mouseleave", "basin-fill", () => { instance.getCanvas().style.cursor = ""; });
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
    source?.setData(layer ? {
      type: "FeatureCollection",
      features: layer.features.filter(({ properties }) => filter === "ALL" || basinPriority(properties) === filter).map((feature) => ({
        ...feature,
        properties: { ...feature.properties, display_priority: basinPriority(feature.properties) },
      })),
    } : EMPTY);
    if (metric === "priority") {
      instance.setPaintProperty("basin-fill", "fill-color", ["match", ["get", "display_priority"],
        "PRIORITY_REVIEW", levels.PRIORITY_REVIEW.color, "MONITOR", levels.MONITOR.color,
        "NOT_FLAGGED", levels.NOT_FLAGGED.color, levels.UNKNOWN.color]);
    } else {
      const high = Math.max(0.001, ...(layer?.features ?? []).map(({ properties }) => properties[metric] ?? 0));
      instance.setPaintProperty("basin-fill", "fill-color", ["case", ["has", metric],
        ["case", ["==", ["get", metric], null], levels.UNKNOWN.color,
          ["interpolate", ["linear"], ["to-number", ["get", metric]], 0, "#244e65", high, "#6fe2d8"]],
        levels.UNKNOWN.color]);
    }
    if (!layer || !version || lastFit.current === version) return;
    const bounds = new LngLatBounds();
    for (const feature of layer.features) {
      const polygons = feature.geometry.type === "Polygon"
        ? [feature.geometry.coordinates]
        : feature.geometry.coordinates;
      for (const polygon of polygons) {
        for (const [longitude, latitude] of polygon[0] ?? []) bounds.extend([longitude, latitude]);
      }
    }
    if (!bounds.isEmpty()) {
      instance.fitBounds(bounds, { padding: 45, duration: 0, maxZoom: 11 });
      lastFit.current = version;
    }
  }, [ready, layer, version, filter, metric]);

  useEffect(() => {
    if (!ready) return;
    map.current?.getSource<GeoJSONSource>(OVERLAY)?.setData(overlay ? {
      ...overlay,
      features: overlay.features.filter((feature) => overlays.includes(String(feature.properties?.kind))),
    } : EMPTY);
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
      ["baseline", route?.baseline], ["alternative", route?.alternative ?? route?.detour], ["main", route?.risk_aware],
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
      ["origin", "Điểm đi", "A", origin], ["destination", "Điểm đến", "B", destination],
    ] as const) {
      if (!point?.coordinates) continue;
      bounds.extend(point.coordinates);
      const pin = document.createElement("div");
      pin.className = `route-marker route-marker-${side}`;
      pin.setAttribute("role", "img");
      pin.setAttribute("aria-label", `${text} ${point.name}`);
      const letterMark = document.createElement("strong");
      letterMark.textContent = letter;
      const label = document.createElement("span");
      label.textContent = point.name;
      pin.append(letterMark, label);
      markers.push(new Marker({ element: pin, anchor: "bottom" }).setLngLat(point.coordinates).addTo(instance));
    }
    if (origin && destination && !bounds.isEmpty()) {
      instance.fitBounds(bounds, { padding: 72, duration: 250, maxZoom: 16 });
    }
    return () => markers.forEach((marker) => marker.remove());
  }, [ready, origin, destination, route]);

  return <div className="map-canvas">
    <div ref={host} className="map-host" aria-label="Bản đồ các tiểu lưu vực Sơn La" />
    {error && <p className="map-error" role="status">{error}</p>}
  </div>;
}
