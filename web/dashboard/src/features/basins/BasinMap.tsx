import type { FeatureCollection, MultiLineString } from "geojson";
import {
  LngLatBounds, Map as MapLibreMap, Marker, NavigationControl, ScaleControl, type GeoJSONSource,
} from "maplibre-gl";
import { useEffect, useRef, useState } from "react";

import "maplibre-gl/dist/maplibre-gl.css";
import type { BasinLayer, RoutingPoint, RoutingResult } from "../../api/client";
import { basinPriority, levels } from "./priority";

const EMPTY: FeatureCollection = { type: "FeatureCollection", features: [] };
const BASINS = "basins";
const ROUTES = "release-routes";

export default function BasinMap({ layer, version, selected, onSelect, origin, destination, route }: {
  layer: BasinLayer | null;
  version?: string;
  selected: string;
  onSelect: (basin: string) => void;
  origin?: RoutingPoint;
  destination?: RoutingPoint;
  route?: RoutingResult;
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
      setError("Trình duyệt chưa bật WebGL. M vẫn có thể chọn lưu vực và xem số liệu bên cạnh.");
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
      instance.addSource(ROUTES, { type: "geojson", data: EMPTY });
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
      features: layer.features.map((feature) => ({
        ...feature,
        properties: { ...feature.properties, display_priority: basinPriority(feature.properties) },
      })),
    } : EMPTY);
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
  }, [ready, layer, version]);

  useEffect(() => {
    if (ready) map.current?.setFilter("basin-selected", ["==", ["get", "basin_id"], selected]);
  }, [ready, selected]);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
    const routes: FeatureCollection<MultiLineString> = { type: "FeatureCollection", features: [] };
    const bounds = new LngLatBounds();
    for (const [kind, path] of [
      ["alternative", route?.alternative ?? route?.detour], ["main", route?.risk_aware],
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
