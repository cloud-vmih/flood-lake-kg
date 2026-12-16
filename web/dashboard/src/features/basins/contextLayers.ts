import type { Map as MapLibreMap } from "maplibre-gl";
import rasters from "./rasters.json";
import type { Place } from "./geography";

export function addReferenceLayers(map: MapLibreMap) {
  map.addSource("dem", {
    type: "image",
    url: "/geography/relief.webp",
    coordinates: [
      [102.962165, 22.540195],
      [105.229942, 22.540195],
      [105.229942, 20.313807],
      [102.962165, 20.313807],
    ],
  });
  map.addLayer({ id: "relief", type: "raster", source: "dem" }, "basin-fill");
  const [west, south, east, north] = rasters.bounds;
  for (const id of ["landcover", "elevation"]) {
    map.addSource(id, {
      type: "image",
      url: "/themes/" + id + ".png",
      coordinates: [
        [west, north],
        [east, north],
        [east, south],
        [west, south],
      ],
    });
    map.addLayer(
      {
        id,
        type: "raster",
        source: id,
        layout: { visibility: "none" },
        paint: { "raster-resampling": "nearest", "raster-opacity": 0.91, "raster-fade-duration": 0 },
      },
      "basin-fill",
    );
  }
  for (const layer of ["communes", "roads", "rivers"]) {
    map.addSource(layer, { type: "geojson", data: "/geography/" + layer + ".geojson" });
  }
  map.addLayer({
    id: "commune-focus",
    type: "line",
    source: "communes",
    filter: ["==", ["get", "code"], ""],
    paint: { "line-width": 2.6, "line-color": "#ffffff" },
  });
  map.addLayer({ id: "commune-area", type: "fill", source: "communes", paint: { "fill-opacity": 0 } });
  map.addLayer({
    id: "commune-casing",
    type: "line",
    source: "communes",
    paint: {
      "line-width": ["interpolate", ["linear"], ["zoom"], 7, 1.5, 12, 3.4],
      "line-color": "#07121e",
      "line-opacity": 0.64,
    },
  });
  map.addLayer({
    id: "communes",
    type: "line",
    source: "communes",
    paint: {
      "line-color": "#ebfbff",
      "line-dasharray": [4, 2],
      "line-width": ["interpolate", ["linear"], ["zoom"], 7, 0.8, 12, 2],
      "line-opacity": 0.94,
    },
  });
  map.addSource("local-roads", {
    type: "geojson",
    data: { type: "FeatureCollection", features: [] },
    tolerance: 0.2,
  });
  map.addLayer({
    id: "local-roads",
    source: "local-roads",
    type: "line",
    minzoom: 9,
    paint: {
      "line-width": ["interpolate", ["linear"], ["zoom"], 9, 0.75, 14, 2.6],
      "line-opacity": [
        "step",
        ["zoom"],
        ["match", ["get", "highway"], "tertiary", 0.78, 0],
        10,
        ["match", ["get", "highway"], ["tertiary", "unclassified"], 0.8, 0],
        11,
        0.85,
      ],
      "line-color": ["match", ["get", "highway"], "tertiary", "#ffca74", "track", "#cea785", "#ffebcf"],
    },
  });
  map.addLayer({
    id: "road-casing",
    source: "roads",
    type: "line",
    paint: {
      "line-color": "#422717",
      "line-width": ["interpolate", ["linear"], ["zoom"], 7, 1.8, 12, 4],
      "line-opacity": 0.85,
    },
  });
  map.addLayer({
    id: "roads",
    type: "line",
    source: "roads",
    paint: {
      "line-color": "#ffc467",
      "line-opacity": 1,
      "line-width": ["interpolate", ["linear"], ["zoom"], 7, 0.95, 12, 2.7],
    },
  });
  map.addLayer({
    id: "river-casing",
    source: "rivers",
    type: "line",
    paint: {
      "line-color": "#0c4164",
      "line-width": [
        "interpolate",
        ["linear"],
        ["zoom"],
        7,
        ["step", ["get", "order"], 0, 4, 2.1, 5, 2.8],
        12,
        3.7,
      ],
      "line-opacity": 0.85,
    },
  });
  map.addLayer({
    id: "rivers",
    type: "line",
    source: "rivers",
    paint: {
      "line-color": "#67d9ff",
      "line-opacity": [
        "interpolate",
        ["linear"],
        ["zoom"],
        7,
        ["step", ["get", "order"], 0, 3, 0.44, 4, 1],
        11,
        0.9,
      ],
      "line-width": [
        "interpolate",
        ["linear"],
        ["zoom"],
        7,
        ["step", ["get", "order"], 0.55, 4, 1.1, 5, 1.7],
        12,
        2.8,
      ],
    },
  });

  map.addSource("infrastructure", { type: "geojson", data: { type: "FeatureCollection", features: [] } });
  map.addLayer({
    id: "asset-area",
    type: "fill",
    source: "infrastructure",
    filter: ["==", ["geometry-type"], "Polygon"],
    paint: { "fill-color": ["get", "color"], "fill-opacity": 0.8 },
  });
  map.addLayer({
    id: "asset-line",
    type: "line",
    source: "infrastructure",
    filter: ["==", ["geometry-type"], "LineString"],
    paint: {
      "line-dasharray": [3, 2],
      "line-color": ["get", "color"],
      "line-width": ["interpolate", ["linear"], ["zoom"], 7, 1.4, 12, 3],
    },
  });
  map.addLayer({
    id: "asset-pin",
    type: "circle",
    source: "infrastructure",
    filter: ["==", ["geometry-type"], "Point"],
    paint: {
      "circle-color": ["get", "color"],
      "circle-stroke-width": 1.8,
      "circle-stroke-color": "#0d182b",
      "circle-radius": ["interpolate", ["linear"], ["zoom"], 7, 4.5, 12, 7],
    },
  });
}

// Text stays local and follows the map camera without calling a glyph service.
export function addLabels(map: MapLibreMap, places: Place[]) {
  const container = document.createElement("div");
  container.className = "places";
  container.setAttribute("aria-hidden", "true");
  map.getContainer().appendChild(container);
  const labels = places.map((p) => {
    const label = document.createElement("span");
    label.className = "place rank-" + p.properties.rank;
    label.textContent = p.properties.name;
    container.appendChild(label);
    return { label, coordinates: p.geometry.coordinates as [number, number], rank: p.properties.rank };
  });
  function draw() {
    const zoom = map.getZoom();
    const width = map.getContainer().clientWidth,
      height = map.getContainer().clientHeight;
    const boxes: { x: number; y: number; w: number }[] = [];
    for (const { label, coordinates, rank } of labels) {
      const { x, y } = map.project(coordinates);
      const w = label.textContent!.length * 3.8 + 12;
      label.hidden =
        rank > (zoom < 8.35 ? 2 : zoom < 10.15 ? 3 : 4) ||
        x < w ||
        x > width - w ||
        y < 22 ||
        y > height - 18 ||
        boxes.some((box) => Math.abs(y - box.y) < 27 && Math.abs(x - box.x) < w + box.w);
      if (!label.hidden) {
        label.style.transform =
          "translate(" + Math.round(x) + "px," + Math.round(y) + "px) translate(-50%, -130%)";
        boxes.push({ x, y, w });
      }
    }
  }
  draw();
  map.on("move", draw);
  map.on("resize", draw);
  return () => {
    map.off("move", draw);
    map.off("resize", draw);
    container.remove();
  };
}
