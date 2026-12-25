import type { FeatureCollection, MultiLineString, Point } from "geojson";
import {
  LngLat,
  LngLatBounds,
  Map as MapLibreMap,
  Marker,
  NavigationControl,
  Popup,
  ScaleControl,
  type ExpressionSpecification,
  type GeoJSONSource,
} from "maplibre-gl";
import { useEffect, useRef, useState } from "react";

import "maplibre-gl/dist/maplibre-gl.css";
import type { NativeRainFrame } from "./nativeRain";
import type { BasinGeometry, RoutingPoint, RoutingResult } from "../../api/client";
import { basinPriority, levels, mapPriority, mapPriorityLabel, residentPriorityLabels, trialLevels } from "./priority";
import { mapMetrics, type Metric, type PriorityFilter } from "./Overview";
import { categories, colorScale, isRaster, rasterSampler, valueLabel, type Facilities } from "./mapData";
import { addLabels, addReferenceLayers } from "./contextLayers";
import { basinReferencePoint, useDistrictPlaces, type Place, type Focus, type ReferenceKey } from "./geography";
import { basinLayerUpdate } from "./basinSource";
import type { MapDataLayers } from "./MapDataOverlays";
import { rainColors, rainMissing, rainStops } from "./rainPalette";

const EMPTY: FeatureCollection = { type: "FeatureCollection", features: [] };
const BASINS = "basins";
const ROUTES = "release-routes";
const OVERLAY = "release-context";
const KG = "kg-network";
const ACCESSIBILITY = "accessibility";
const SOIL_POINTS = "basin-data-soil";

function bandColor(metric: "runoff_mm" | "soil_moisture", high: number): ExpressionSpecification {
  const { colors } = colorScale(metric, high);
  return ["interpolate", ["linear"], ["to-number", ["get", metric]],
    ...colors.flatMap((color, index) => [index * high / (colors.length - 1), color]),
  ] as ExpressionSpecification;
}

function rainFill(hours: number, missing: string): ExpressionSpecification {
  const value: ExpressionSpecification = ["to-number", ["get", "rainfall_mm"]];
  const stops = rainStops(hours);
  return ["case", ["==", ["get", "rainfall_mm"], ["literal", null]], missing,
    ["<=", value, 0], rainColors[0],
    ["step", value, rainColors[1], ...stops.slice(2).flatMap((stop, i) => [stop, rainColors[i + 2]])],
  ];
}

export default function BasinMap({
  layer,
  version,
  selected,
  selectedBasins,
  onSelect,
  origin,
  destination,
  route,
  metric,
  filter,
  overlay,
  kgNetwork,
  accessibility,
  selectGraphNode,
  overlays,
  places,
  reference,
  facilities,
  focus,
  pickPoints,
  mapPoints,
  basemap,
  opacity,
  terrainPriority = false,
  onPick,
  highlighted,
  followHighlight = true,
  published,
  nativeRain,
  rainHours = 1,
  dataLayers,
  emphasizeContext = false,
  publicLabels = false,
}: {
  reference: ReferenceKey[];
  facilities?: Facilities["features"];
  places: Place[];
  focus: Focus | null;
  pickPoints?: RoutingPoint[];
  mapPoints?: RoutingPoint[];
  basemap: "dark" | "light" | "satellite";
  opacity: number;
  terrainPriority?: boolean;
  onPick: (id: string | { longitude: number; latitude: number }) => void;
  highlighted?: string;
  followHighlight?: boolean;
  published: boolean;
  nativeRain?: NativeRainFrame;
  rainHours?: number;
  dataLayers?: MapDataLayers;
  emphasizeContext?: boolean;
  publicLabels?: boolean;
  layer: BasinGeometry | null;
  version?: string;
  selected: string;
  selectedBasins?: string[];
  onSelect: (basin: string, area?: string) => void;
  origin?: RoutingPoint;
  destination?: RoutingPoint;
  route?: RoutingResult;
  metric: Metric;
  filter: PriorityFilter;
  overlay?: FeatureCollection;
  kgNetwork?: FeatureCollection;
  accessibility?: FeatureCollection;
  selectGraphNode?: (id: string) => void;
  overlays: string[];
}) {
  const host = useRef<HTMLDivElement>(null);
  const districtPlaces = useDistrictPlaces(reference.includes("districts"));
  const map = useRef<MapLibreMap | null>(null);
  const localLoaded = useRef(false);
  const lastFit = useRef("");
  const autoFrame = useRef<{ bounds: LngLatBounds; padding: number; maxZoom: number } | null>(null);
  const displayed = useRef<BasinGeometry["features"]>([]);
  const select = useRef(onSelect);
  const [ready, setReady] = useState(false);
  const [error, setError] = useState("");
  select.current = onSelect;
  const popup = useRef<Popup | null>(null);
  const sampler = useRef<ReturnType<typeof rasterSampler> | null>(null);
  useEffect(() => {
    sampler.current = isRaster(metric) ? rasterSampler(metric) : null;
  }, [metric]);
  const interaction = useRef({ metric, onPick, pickPoints, published, terrainPriority, selectGraphNode, publicLabels, nativeRain, dataLayers });
  interaction.current = { metric, onPick, pickPoints, published, terrainPriority, selectGraphNode, publicLabels, nativeRain, dataLayers };

  useEffect(() => {
    if (!host.current) return;
    let instance: MapLibreMap;
    let sampleTimer: number | undefined;
    let sampleRequest: AbortController | undefined;
    function cancelSample() {
      window.clearTimeout(sampleTimer);
      sampleRequest?.abort();
    }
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
      instance.addSource(BASINS, { type: "geojson", data: EMPTY, promoteId: "basin_id" });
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
        id: "basin-data-rain", type: "fill", source: BASINS, layout: { visibility: "none" },
        filter: ["!=", ["get", "rainfall_mm"], ["literal", null]],
        paint: { "fill-color": rainFill(1, "transparent") },
      }, "basin-boundary");
      instance.addLayer({
        id: "basin-data-runoff", type: "line", source: BASINS, layout: { visibility: "none" },
        filter: ["!=", ["get", "runoff_mm"], ["literal", null]],
        paint: { "line-width": 6, "line-color": bandColor("runoff_mm", 50), "line-dasharray": [1.5, 1.5] },
      }, "basin-boundary");
      instance.addLayer({
        id: "basin-forecast-rain-exceeds",
        type: "line",
        source: BASINS,
        filter: ["==", ["get", "forecast_rain_exceeds"], true],
        paint: { "line-color": "#ffbf58", "line-width": 2.5, "line-dasharray": [2, 1] },
      });
      instance.addLayer({
        id: "basin-terrain-priority",
        type: "line",
        source: BASINS,
        layout: { visibility: "none" },
        filter: ["in", ["get", "display_priority"], ["literal", ["PRIORITY_REVIEW", "MONITOR"]]],
        paint: {
          "line-color": ["match", ["get", "display_priority"], "PRIORITY_REVIEW",
            levels.PRIORITY_REVIEW.color, levels.MONITOR.color],
          "line-width": 2.5,
          "line-opacity": 0.95,
        },
      });
      instance.addLayer({
        id: "basin-selected",
        type: "line",
        source: BASINS,
        filter: ["==", ["get", "basin_id"], ""],
        paint: { "line-color": "#e8fafa", "line-width": 2.6 },
      });
      instance.addSource(SOIL_POINTS, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: SOIL_POINTS, type: "circle", source: SOIL_POINTS, layout: { visibility: "none" },
        paint: { "circle-radius": ["interpolate", ["linear"], ["zoom"], 7, 3, 11, 6],
          "circle-color": bandColor("soil_moisture", 0.6), "circle-stroke-color": "#193347", "circle-stroke-width": 1 },
      }, "basin-selected");
      instance.addLayer({
        id: "basin-data-risk-casing", type: "line", source: BASINS, layout: { visibility: "none" },
        paint: { "line-width": 3, "line-color": "#24323e", "line-opacity": 0.82 },
      }, "basin-selected");
      instance.addLayer({
        id: "basin-data-risk", type: "line", source: BASINS, layout: { visibility: "none" },
        paint: { "line-width": 1.7, "line-color": ["match", ["get", "display_priority"],
          "PRIORITY_REVIEW", levels.PRIORITY_REVIEW.color, "MONITOR", levels.MONITOR.color,
          "NOT_FLAGGED", levels.NOT_FLAGGED.color, levels.UNKNOWN.color] },
      }, "basin-selected");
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
      instance.addSource(KG, { type: "geojson", data: EMPTY });
      instance.addLayer({
        id: "kg-links", type: "line", source: KG, filter: ["all", ["has", "graph_link"], ["!", ["has", "arrow"]]],
        paint: {
          "line-width": 2.5, "line-dasharray": [1.5, 1.4],
          "line-color": ["case", ["==", ["get", "flow_direction"], "upstream"], "#83c9ff",
            ["==", ["get", "flow"], true], "#72e5be", "#bfd2ff"],
        },
      });
      instance.addLayer({
        id: "kg-flow-arrows", type: "line", source: KG, filter: ["has", "arrow"],
        paint: { "line-width": 3, "line-color": ["case",
          ["==", ["get", "flow_direction"], "upstream"], "#83c9ff", "#72e5be"] },
      });
      instance.addLayer({
        id: "kg-nodes", type: "circle", source: KG, filter: ["has", "node_id"],
        paint: {
          "circle-radius": ["case", ["boolean", ["get", "focused"], false], 8, 5], "circle-color": ["get", "color"],
          "circle-stroke-width": 2,
          "circle-stroke-color": ["case", ["boolean", ["get", "focused"], false], "#ffffff", "#0c1826"],
        },
      });
      instance.addSource(ACCESSIBILITY, { type: "geojson", data: EMPTY });
      instance.addLayer({ id: ACCESSIBILITY, type: "circle", source: ACCESSIBILITY, paint: {
        "circle-radius": 6, "circle-color": ["get", "color"],
        "circle-stroke-width": 2, "circle-stroke-color": "#162738",
      } });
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
        id: "route-point-connector", source: ROUTES, type: "line",
        filter: ["==", ["get", "kind"], "connector"],
        paint: { "line-color": "#ffbc63", "line-width": 2.5, "line-dasharray": [0.5, 2.2] },
      });
      instance.addLayer({
        id: "route-snapped-point", source: ROUTES, type: "circle",
        filter: ["==", ["get", "kind"], "snapped"],
        paint: { "circle-radius": 5, "circle-color": "#ffbc63", "circle-stroke-width": 2,
          "circle-stroke-color": "#102331" },
      });
      instance.addLayer({
        id: "pick-points",
        source: "points",
        type: "circle",
        paint: {
          "circle-radius": ["interpolate", ["linear"], ["zoom"], 7, 3, 11, 6],
          "circle-color": ["match", ["get", "point_type"], "settlement", "#64deff", "facility", "#ffd487", "#ffffff"],
          "circle-stroke-color": "#0275bd",
          "circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 7, 1, 11, 2],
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
        cancelSample();
        outline("");
        tooltip.hidden = true;
        canvas.style.cursor = "";
      }
      instance.on("mouseleave", hide);
      instance.on("movestart", hide);
      instance.on("mousemove", (event) => {
        cancelSample();
        const { pickPoints, metric, published, terrainPriority, nativeRain, dataLayers } = interaction.current;
        const hits = instance.queryRenderedFeatures(event.point, {
          layers: pickPoints
            ? ["pick-points"]
            : [
                "asset-pin",
                "asset-area",
                "asset-line",
                "pick-points",
                "context-facilities",
                "context-rivers",
                "kg-nodes", "kg-links", ACCESSIBILITY,
                "basin-fill",
                "commune-area", "district-area",
                "roads",
                "local-roads",
                "rivers",
              ],
        });
        const basin = hits.find((h) => h.layer.id === "basin-fill")?.properties;
        const area = hits.find((h) => h.layer.id === "commune-area")?.properties;
        outline(String(area?.code ?? ""));
        const commune = area?.name;
        const district = hits.find((hit) => hit.layer.id === "district-area")?.properties?.name;
        const asset = hits.find((h) => h.layer.id.startsWith("asset-"))?.properties;
        const other = hits.find(
          (h) => h.layer.id === "pick-points" || h.layer.id.startsWith("context-"),
        )?.properties;
        const road = hits.find((h) => ["roads", "local-roads"].includes(h.layer.id))?.properties;
        const river = hits.find((h) => h.layer.id === "rivers")?.properties;
        const info: string[] = [];
        const accessPoint = hits.find(hit => hit.layer.id === ACCESSIBILITY)?.properties;
        if (accessPoint) info.push(String(accessPoint.name), String(accessPoint.status));
        const kgHit = hits.find(hit => hit.layer.id.startsWith("kg-"))?.properties;
        if (kgHit?.name) info.push([kgHit.name, kgHit.priority_label].filter(Boolean).join(" · "));
        if (other) info.push(other.name || other.label);
        if (asset) info.push(asset.name || asset.title, asset.name ? asset.title : "");
        if (commune) info.push(commune);
        if (district) info.push(district + " · huyện năm 2020");
        const basinNamedByKg = kgHit?.name === "Lưu vực " + basin?.basin_id && Boolean(kgHit?.priority_label);
        if (basin && !basinNamedByKg) info.push("Lưu vực " + basin.basin_id);
        if (!pickPoints && isRaster(metric)) {
          const label = sampler.current?.(event.lngLat.lng, event.lngLat.lat);
          if (label) info.push(mapMetrics[metric].label + " · " + label);
          if (basin && published && metric === "elevation" && terrainPriority) info.push(mapPriorityLabel(basin));
        } else if (basin && metric !== "priority" && !nativeRain) {
          info.push(
            mapMetrics[metric].label +
              " · " +
              (basin[metric] == null
                ? "Thiếu dữ liệu"
                : valueLabel(Number(basin[metric])) + " " + mapMetrics[metric].unit),
          );
          if (metric === "rainfall_mm" && typeof basin.rain_coverage === "number")
            info.push("Độ phủ " + valueLabel(basin.rain_coverage * 100) + "%");
          if (metric === "rainfall_mm" && typeof basin.forecast_rain_threshold_mm === "number")
            info.push((basin.forecast_rain_exceeds ? "Chạm/vượt" : "Dưới") + " ngưỡng mưa tham chiếu PDIR · "
              + valueLabel(basin.forecast_rain_threshold_mm) + " mm");
        } else if (basin && published && !basinNamedByKg) {
          info.push(interaction.current.publicLabels ? residentPriorityLabels[basinPriority(basin)] : mapPriorityLabel(basin));
        }
        if (basin && dataLayers && !pickPoints) {
          for (const signal of ["rainfall_mm", "runoff_mm", "soil_moisture"] as const) {
            if (dataLayers[signal] === undefined) continue;
            const { label, unit } = mapMetrics[signal];
            const value = basin[signal];
            info.push(label + " · " + (typeof value === "number" ? valueLabel(value) + " " + unit : "Thiếu dữ liệu"));
          }
        }
        if (road) info.push([road.name || road.ref || "Đường OSM", road.highway].filter(Boolean).join(" · "));
        if (river) info.push("Sông suối · Bậc " + river.order);
        if (pickPoints && !other) {
          info.push(`Ghim tại ${event.lngLat.lat.toFixed(5)}, ${event.lngLat.lng.toFixed(5)}`);
        }
        if (!pickPoints && nativeRain?.sample_url) {
          const { lng, lat } = event.lngLat;
          const [west, south, east, north] = nativeRain.bounds;
          if (lng >= west && lng < east && lat > south && lat <= north) {
            const url = new URL(nativeRain.sample_url, location.origin);
            url.searchParams.set("lon", String(lng));
            url.searchParams.set("lat", String(lat));
            if (url.origin === location.origin) {
              info.push("Mưa theo ô nguồn");
              sampleTimer = window.setTimeout(async () => {
                const controller = new AbortController();
                sampleRequest = controller;
                try {
                  const response = await fetch(url, { signal: controller.signal });
                  if (!response.ok) return;
                  const { value, unit } = await response.json() as { value: number | null; unit: string };
                  if (!controller.signal.aborted && interaction.current.nativeRain?.sample_url === nativeRain.sample_url) {
                    tooltip.textContent = [...info.filter(Boolean), value == null ? "Thiếu dữ liệu"
                      : value.toLocaleString("vi-VN", { maximumSignificantDigits: 8 }) + " " + unit].join("\n");
                  }
                } catch {
                  // Pointer movement cancels a sample before the next cell is read.
                }
              }, 170);
            }
          }
        }
        if (!info.some(Boolean)) {
          hide();
          return;
        }
        canvas.style.cursor = basin || asset || other || kgHit?.node_id ? "pointer" : pickPoints ? "crosshair" : "";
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
          const kgHit = instance.queryRenderedFeatures(event.point, { layers: ["kg-nodes"] })[0];
          if (kgHit?.properties.node_id && interaction.current.selectGraphNode) {
            interaction.current.selectGraphNode(String(kgHit.properties.node_id));
            hide();
            return;
          }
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
        const area = !pickPoints
          ? instance.queryRenderedFeatures(event.point, { layers: ["commune-area"] })[0]?.properties
          : undefined;
        if (!pickPoints) {
          const district = instance.queryRenderedFeatures(event.point, { layers: ["district-area"] })[0]?.properties;
          const sample = sampler.current?.(event.lngLat.lng, event.lngLat.lat);
          if (area || sample || district) {
            const details = [area?.name, district?.name ? district.name + " (huyện 2020)" : null, sample].filter(Boolean).join(" · ");
            popup.current = new Popup({ className: "asset-popup", closeOnClick: false })
              .setLngLat(event.lngLat)
              .setText(details)
              .addTo(instance);
          }
        }
        if (pickPoints) {
          onPick(hit?.properties.id ?? { longitude: event.lngLat.lng, latitude: event.lngLat.lat });
        } else if (hit) select.current(String(hit.properties.basin_id), area?.name);
        hide();
      });
      setReady(true);
    });
    return () => {
      cancelSample();
      observer.disconnect();
      instance.remove();
      map.current = null;
      lastFit.current = "";
      displayed.current = [];
    };
  }, []);

  useEffect(() => {
    if (!ready || !map.current) return;
    const source = map.current.getSource<GeoJSONSource>(BASINS);
    if (!source) return;
    const features = (layer?.features ?? [])
      .filter(({ properties }) => filter === "ALL" || mapPriority(properties) === filter)
      .map((feature) => ({
        ...feature,
        properties: { ...feature.properties, display_priority: mapPriority(feature.properties) },
      }));
    const diff = basinLayerUpdate(displayed.current, features);
    if (diff) source.updateData(diff);
    else source.setData({ type: "FeatureCollection", features });
    displayed.current = features;
  }, [ready, layer, filter]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance) return;
    const visible = dataLayers?.soil_moisture !== undefined;
    instance.getSource<GeoJSONSource>(SOIL_POINTS)?.setData({
      type: "FeatureCollection",
      features: visible ? displayed.current.flatMap(feature => {
        const value = feature.properties.soil_moisture;
        const point = typeof value === "number" ? basinReferencePoint(feature) : undefined;
        return point ? [{ type: "Feature", geometry: { type: "Point", coordinates: point },
          properties: { soil_moisture: value } }] : [];
      }) : [],
    });
  }, [ready, layer, filter, dataLayers?.soil_moisture !== undefined]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance) return;
    const layers = [
      ["basin-data-rain", "fill-opacity", dataLayers?.rainfall_mm],
      ["basin-data-runoff", "line-opacity", dataLayers?.runoff_mm],
      [SOIL_POINTS, "circle-opacity", dataLayers?.soil_moisture],
    ] as const;
    for (const [id, property, opacity] of layers) {
      instance.setLayoutProperty(id, "visibility", opacity === undefined ? "none" : "visible");
      if (opacity !== undefined) instance.setPaintProperty(id, property, opacity);
    }
    instance.setPaintProperty(SOIL_POINTS, "circle-stroke-opacity", dataLayers?.soil_moisture ?? 0);
    instance.setPaintProperty("basin-data-rain", "fill-color", rainFill(rainHours, "transparent"));
    for (const id of ["basin-data-risk", "basin-data-risk-casing"])
      instance.setLayoutProperty(id, "visibility", dataLayers && published ? "visible" : "none");
  }, [ready, dataLayers, rainHours, published]);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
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
        "UNCLASSIFIED",
        trialLevels.UNCLASSIFIED.color,
        "OUT_OF_SEASON",
        trialLevels.OUT_OF_SEASON.color,
        levels.UNKNOWN.color,
      ]);
    } else if (metric === "rainfall_mm") {
      instance.setPaintProperty("basin-fill", "fill-color", rainFill(rainHours, rainMissing));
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
  }, [ready, layer, version, metric, rainHours]);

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
    if (!ready) return;
    map.current?.getSource<GeoJSONSource>(KG)?.setData(kgNetwork ?? EMPTY);
  }, [ready, kgNetwork]);

  useEffect(() => {
    if (!ready) return;
    map.current?.getSource<GeoJSONSource>(ACCESSIBILITY)?.setData(accessibility ?? EMPTY);
  }, [ready, accessibility]);

  useEffect(() => {
    if (ready) map.current?.setFilter("basin-selected", selectedBasins?.length
      ? ["in", ["get", "basin_id"], ["literal", selectedBasins]]
      : ["==", ["get", "basin_id"], selected]);
  }, [ready, selected, selectedBasins]);

  useEffect(() => {
    if (!ready || !map.current) return;
    const instance = map.current;
    const routes: FeatureCollection<MultiLineString | Point> = { type: "FeatureCollection", features: [] };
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
    const markers: Marker[] = [];
    for (const [side, text, letter, point] of [
      ["origin", "Điểm đi", "A", origin],
      ["destination", "Điểm đến", "B", destination],
    ] as const) {
      if (!point?.coordinates) continue;
      const hit = route?.pins?.[side];
      const location = hit?.original_coordinates ?? point.coordinates;
      bounds.extend(location);
      if (hit && hit.distance_m >= 1) {
        bounds.extend(hit.coordinates);
        routes.features.push(
          { type: "Feature", geometry: { type: "MultiLineString", coordinates: [[location, hit.coordinates]] },
            properties: { kind: "connector" } },
          { type: "Feature", geometry: { type: "Point", coordinates: hit.coordinates },
            properties: { kind: "snapped" } },
        );
      }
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
    instance.getSource<GeoJSONSource>(ROUTES)?.setData(routes);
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
      districts: ["districts", "district-area", "district-casing"],
      basins: ["basin-boundary"],
      places: [],
    };
    for (const key of Object.keys(layers) as ReferenceKey[]) {
      for (const id of layers[key])
        instance.setLayoutProperty(
          id,
          "visibility",
          (key === "roads" ? showRoads : key === "relief" ? basemap !== "satellite" && reference.includes(key)
            : reference.includes(key)) ? "visible" : "none",
        );
    }
    instance.setLayoutProperty("satellite", "visibility", basemap === "satellite" ? "visible" : "none");
    instance.setPaintProperty("background", "background-color", basemap === "light" ? "#d7ded4" : "#0b1827");
    const reliefStrength = basemap === "light" ? 0.37 : 1;
    instance.setPaintProperty("relief", "raster-opacity", emphasizeContext ? reliefStrength * 0.5 : reliefStrength);
    const loadLocal = () => {
      if (showRoads && instance.getZoom() >= 9 && !localLoaded.current) {
        localLoaded.current = true;
        instance.getSource<GeoJSONSource>("local-roads")?.setData("/themes/local-roads.geojson");
      }
    };
    loadLocal();
    instance.on("zoomend", loadLocal);
    const labels = [
      ...(reference.includes("districts") ? districtPlaces : []),
      ...(reference.includes("places") ? places : []),
    ];
    const removeLabels = labels.length ? addLabels(instance, labels) : null;
    return () => {
      instance.off("zoomend", loadLocal);
      removeLabels?.();
    };
  }, [ready, reference, places, districtPlaces, !!pickPoints, basemap, emphasizeContext]);

  useEffect(() => {
    if (!ready || !map.current) return;
    map.current.getSource<GeoJSONSource>("points")?.setData({
      type: "FeatureCollection",
      features: (pickPoints ?? mapPoints ?? []).flatMap((p) =>
        p.coordinates
          ? [
              {
                type: "Feature" as const,
                properties: { name: p.name, id: p.access_point_id, point_type: p.point_type },
                geometry: { type: "Point" as const, coordinates: p.coordinates },
              },
            ]
          : [],
      ),
    });
  }, [pickPoints, mapPoints, ready]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance || !pickPoints) return;
    let markers: Marker[] = [];
    const clear = () => { markers.forEach((marker) => marker.remove()); markers = []; };
    function draw() {
      if (!instance) return;
      clear();
      const bounds = instance.getBounds();
      const center = instance.getCenter();
      const nearby = pickPoints!.flatMap((point) => point.coordinates && bounds.contains(point.coordinates)
        ? [{ point, distance: center.distanceTo(LngLat.convert(point.coordinates)) }] : []);
      const focused = focus?.routePointId;
      const candidates = nearby.sort((a, b) => a.distance - b.distance).map(({ point }) => point);
      const points = pickPoints!.length <= 30 ? pickPoints! : candidates.slice(0, 30);
      const focusPoint = candidates.find((point) => point.access_point_id === focused);
      if (focusPoint && !points.includes(focusPoint)) points.push(focusPoint);
      for (const point of points) {
        if (!point.coordinates) continue;
        const button = document.createElement("button");
        button.type = "button";
        button.className = "route-candidate-pin " + point.point_type;
        if (point.access_point_id === focused) button.classList.add("focused");
        button.dataset.pointLabel = point.name;
        button.setAttribute("aria-label", "Chọn trên bản đồ " + point.name);
        button.onclick = (event) => {
          event.stopPropagation();
          interaction.current.onPick(point.access_point_id);
        };
        markers.push(new Marker({ element: button }).setLngLat(point.coordinates).addTo(instance));
      }
    }
    draw();
    instance.on("moveend", draw);
    return () => { instance.off("moveend", draw); clear(); };
  }, [ready, pickPoints, focus?.routePointId]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance || !emphasizeContext) return;
    const backgroundLayers = ["communes", "commune-casing", "districts", "district-casing",
      "roads", "road-casing", "local-roads", "rivers", "river-casing"];
    const original = backgroundLayers.map(id => [id, instance.getPaintProperty(id, "line-opacity")] as const);
    for (const [id, opacity] of original) {
      if (typeof opacity === "number") instance.setPaintProperty(id, "line-opacity", 0.42 * opacity);
      else if (Array.isArray(opacity)) {
        // Zoom expressions must stay at the top level for MapLibre paint properties.
        const firstOutput = opacity[0] === "step" ? 2 : 4;
        instance.setPaintProperty(id, "line-opacity", opacity.map((value, index) =>
          index >= firstOutput && (index - firstOutput) % 2 === 0
            ? typeof value === "number" ? value * 0.42 : ["*", value, 0.42] : value,
        ));
      }
    }
    return () => {
      if (map.current !== instance) return;
      for (const [id, opacity] of original) instance.setPaintProperty(id, "line-opacity", opacity);
    };
  }, [ready, emphasizeContext]);

  const applied = useRef<Focus | null>(null);
  useEffect(() => {
    const instance = map.current;
    if (!instance || !ready || !focus || applied.current === focus) return;
    autoFrame.current = null;
    if (focus.point) {
      instance.easeTo({ center: focus.point as [number, number], zoom: focus.facilityName ? 14 : 11, duration: 450 });
    } else {
      const group = focus.basinGroup && new Set(focus.basinGroup);
      const features = layer?.features.filter((f) => group ? group.has(f.properties.basin_id)
        : !focus.basin || f.properties.basin_id === focus.basin);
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
    if (!ready || !map.current || !focus?.point || !focus.facilityName) return;
    const contents = document.createElement("div");
    const name = document.createElement("strong");
    name.textContent = focus.facilityName;
    contents.append(name, document.createElement("br"), focus.facilityKind ?? "Công trình");
    const searchedFacility = new Popup({ closeButton: true, className: "asset-popup", maxWidth: "260px" })
      .setLngLat(focus.point as [number, number]).setDOMContent(contents).addTo(map.current);
    const close = searchedFacility.getElement().querySelector("button");
    close?.setAttribute("aria-label", "Đóng thông tin công trình");
    return () => { searchedFacility.remove(); };
  }, [ready, focus]);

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
    if (!followHighlight) return;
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
  }, [ready, highlighted, overlay, followHighlight]);

  useEffect(() => {
    const instance = map.current;
    if (!ready || !instance || !nativeRain) return;
    const id = "native-rain";
    instance.addSource(id, { type: "raster", tiles: [new URL(nativeRain.tile_url, location.origin).href
      .replaceAll("%7B", "{").replaceAll("%7D", "}")], tileSize: 256,
      bounds: nativeRain.bounds, maxzoom: nativeRain.max_zoom });
    instance.addLayer({ id, type: "raster", source: id, paint: {
      "raster-resampling": "nearest", "raster-fade-duration": 0,
    } }, "basin-fill");
    return () => {
      if (map.current !== instance) return;
      if (instance.getLayer(id)) instance.removeLayer(id);
      if (instance.getSource(id)) instance.removeSource(id);
    };
  }, [ready, nativeRain?.tile_url]);

  useEffect(() => {
    if (!ready || !map.current) return;
    popup.current?.remove();
    for (const id of ["landcover", "elevation"] as const) {
      const overlay = dataLayers?.[id];
      map.current.setLayoutProperty(id, "visibility", metric === id || overlay !== undefined ? "visible" : "none");
      map.current.setPaintProperty(id, "raster-opacity", overlay ?? 0.91);
    }
    map.current.setLayoutProperty("basin-terrain-priority", "visibility",
      metric === "elevation" && terrainPriority && published ? "visible" : "none");
    const fillOpacity = nativeRain || isRaster(metric) ? 0
      : dataLayers ? Math.min(opacity, 0.19)
        : metric === "rainfall_mm" ? Math.min(1, opacity + 0.19)
        : Math.min(opacity, metric !== "priority" ? 0.92 : published ? 1 : 0.24);
    map.current.setPaintProperty("basin-fill", "fill-opacity", emphasizeContext
      ? ["case", ["==", ["get", "basin_id"], selected], fillOpacity * 0.75, fillOpacity * 0.35]
      : fillOpacity);
  }, [ready, published, metric, opacity, terrainPriority, nativeRain, emphasizeContext, selected, dataLayers]);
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
