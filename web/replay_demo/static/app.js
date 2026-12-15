const element = (id) => document.getElementById(id);
const svgNamespace = "http://www.w3.org/2000/svg";
const localTimeZone = "Asia/Ho_Chi_Minh";
const localDate = new Intl.DateTimeFormat("en-GB", { timeZone: localTimeZone, day: "2-digit", month: "2-digit", year: "numeric" });
const localHour = new Intl.DateTimeFormat("vi-VN", {
  timeZone: localTimeZone, hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const shortDate = new Intl.DateTimeFormat("en-GB", { timeZone: localTimeZone, day: "2-digit", month: "2-digit" });
const levels = {
  PRIORITY_REVIEW: { label: "Ưu tiên rà soát", className: "priority" },
  MONITOR: { label: "Theo dõi", className: "monitor" },
  NOT_FLAGGED: { label: "Không gắn cờ", className: "not-flagged" },
  NO_DATA: { label: "Chưa đánh giá", className: "no-data" },
};
const themes = {
  rain_mm: { label: "Mưa 1 giờ", units: "mm", stops: [0, 2, 10, 25], colors: ["#335266", "#30769a", "#359fb7", "#9cdfe1"] },
  rain_3h_mm: { label: "Mưa 3 giờ", units: "mm", stops: [0, 5, 20, 50], colors: ["#335266", "#30769a", "#359fb7", "#9cdfe1"] },
  excess_3h_mm: { label: "Mưa dư 3 giờ", units: "mm", stops: [0, 2, 10, 25], colors: ["#53484b", "#9c6853", "#d99455", "#ffd296"] },
  runoff_3h_mm: { label: "Runoff 3 giờ", units: "mm", stops: [0, 1, 5, 15], colors: ["#395759", "#467b70", "#5bac8b", "#a0e0ba"] },
  cn: { label: "CN nền", units: "", stops: [0, 55, 70, 85], colors: ["#424967", "#695f93", "#8f77b2", "#cbb0e4"] },
};
const chartSeries = [
  { key: "rain", label: "Mưa", color: "#77aefa" },
  { key: "runoff", label: "Runoff", color: "#7de5d1" },
  { key: "excess", label: "Mưa dư SCS–CN", color: "#eab568" },
];

const state = {
  index: 0,
  selected: null,
  theme: "level",
  playTimer: null,
  playing: false,
  routeOpened: false,
  routeResult: null,
  routeRequest: null,
  routeTimer: null,
  routeCache: new Map(),
};
let replay;
let frames;
let features;
let basinsById;
let facilitiesByBasin;
let upstreamByBasin;
let routePoints;
let eventStart;
let eventEnd;
let project;
let homeView;
let mapView;
let mapLabels = [];
let chartFrame;
let legendSignature;

const map = element("map");
const chart = element("chart-plot");
const timeline = element("timeline");
const labelMeasure = document.createElement("canvas").getContext("2d");

function svg(tag, attributes = {}) {
  const node = document.createElementNS(svgNamespace, tag);
  for (const [attribute, value] of Object.entries(attributes)) node.setAttribute(attribute, value);
  return node;
}

function text(id, value) {
  element(id).textContent = value;
}

function number(value, digits = 1) {
  return Number.isFinite(value) ? value.toLocaleString("vi-VN", { maximumFractionDigits: digits }) : "—";
}

function percent(value) {
  return Number.isFinite(value) ? number(value * 100, 0) + "%" : "—";
}

function metric(id, value, unit = "", precision = 1) {
  const output = element(id);
  output.textContent = number(value, precision);
  if (Number.isFinite(value) && unit) {
    const suffix = document.createElement("span");
    suffix.className = "unit";
    suffix.textContent = " " + unit;
    output.append(suffix);
  }
}

function parseTime(value) {
  if (typeof value !== "string") return NaN;
  const naiveIso = /^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?$/;
  return Date.parse(naiveIso.test(value) ? value.replace(" ", "T") + "Z" : value);
}

function eventBoundary(value, end = false) {
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value)) {
    return Date.parse(value + "T00:00:00+07:00") + (end ? 86_400_000 : 0);
  }
  return parseTime(value);
}

function stamp(time, full = false) {
  return Number.isFinite(time) ? localHour.format(time) + " · " + (full ? localDate : shortDate).format(time) : "—";
}

function timeRange(start, end) {
  if (!Number.isFinite(start)) return "Chưa rõ thời gian ghi nhận sự kiện";
  if (!Number.isFinite(end) || localDate.format(start) === localDate.format(end)) return localDate.format(start);
  return shortDate.format(start) + " – " + localDate.format(end);
}

function levelOf(assessment) {
  const key = assessment?.level;
  return Object.hasOwn(levels, key) ? key : "NO_DATA";
}

function statusOf(assessment) {
  if (!assessment) return "NO_DATA";
  return String(assessment.status ?? "").toUpperCase().replaceAll("-", "_");
}

function isWarmup(assessment) {
  return statusOf(assessment).includes("WARM") || assessment?.warmup === true;
}

function isPartial(assessment) {
  return statusOf(assessment).includes("PARTIAL");
}

function qualityLabel(assessment) {
  if (isWarmup(assessment)) return "Khởi tạo";
  if (isPartial(assessment)) return "Thiếu một phần";
  if (statusOf(assessment).includes("STALE")) return "Dữ liệu quá hạn";
  return "";
}

function recordedEvent(time) {
  return Number.isFinite(eventStart) && (Number.isFinite(eventEnd) && eventEnd > eventStart
    ? time >= eventStart && time < eventEnd
    : time === eventStart);
}

function selectedBasin() {
  return basinsById.get(state.selected);
}

function selectedAssessment() {
  return frames[state.index].assessments.get(state.selected);
}

function addOption(select, value, label) {
  const option = document.createElement("option");
  option.value = value;
  option.textContent = label;
  select.append(option);
}

function featurePoints(geometry) {
  if (!geometry) return [];
  if (geometry.type === "Polygon") return geometry.coordinates.flat();
  if (geometry.type === "MultiPolygon") return geometry.coordinates.flat(2);
  return [];
}

function boundsOf(points) {
  const bounds = { left: Infinity, top: Infinity, right: -Infinity, bottom: -Infinity };
  for (const [x, y] of points) {
    if (!Number.isFinite(x) || !Number.isFinite(y)) continue;
    bounds.left = Math.min(bounds.left, x);
    bounds.top = Math.min(bounds.top, y);
    bounds.right = Math.max(bounds.right, x);
    bounds.bottom = Math.max(bounds.bottom, y);
  }
  return bounds;
}

function viewForBounds(bounds, margin) {
  const width = Math.max(bounds.right - bounds.left, 1) * (1 + margin * 2);
  const height = Math.max(bounds.bottom - bounds.top, 1) * (1 + margin * 2);
  return {
    x: (bounds.left + bounds.right - width) / 2,
    y: (bounds.top + bounds.bottom - height) / 2,
    width,
    height,
  };
}

function coordinatePair(point) {
  const [x, y] = project(point);
  return x.toFixed(2) + "," + y.toFixed(2);
}

function polyline(points) {
  return points.length ? "M" + points.map(coordinatePair).join("L") : "";
}

function polygonPath(geometry) {
  if (!geometry) return "";
  let rings = [];
  if (geometry.type === "Polygon") rings = geometry.coordinates;
  if (geometry.type === "MultiPolygon") rings = geometry.coordinates.flat();
  return rings.filter((ring) => ring.length).map((ring) => polyline(ring) + "Z").join("");
}

function niceIncrement(value) {
  if (value <= 0) return 1;
  const magnitude = 10 ** Math.floor(Math.log10(value));
  const portion = value / magnitude;
  return (portion < 1.5 ? 1 : portion < 3.5 ? 2 : portion < 7.5 ? 5 : 10) * magnitude;
}

function initializeMap() {
  const coordinates = features.flatMap((feature) => featurePoints(feature.geometry));
  const geographicBounds = boundsOf(coordinates);
  if (coordinates.length === 0 || !Number.isFinite(geographicBounds.left)) return;

  const midLat = (geographicBounds.top + geographicBounds.bottom) / 2;
  const midLon = (geographicBounds.left + geographicBounds.right) / 2;
  const kmPerLon = 111.32 * Math.cos(midLat * Math.PI / 180);
  project = ([lon, lat]) => [(lon - midLon) * kmPerLon, (midLat - lat) * 110.57];
  homeView = viewForBounds(boundsOf(coordinates.map(project)), 0.12);
  mapView = { ...homeView };
  drawMapGrid(geographicBounds);
  mapLabels = (replay.admin_labels ?? [])
    .filter((label) => label.name && label.coordinates?.length === 2 &&
      label.coordinates.every(Number.isFinite))
    .map((label) => ({ ...label, point: project(label.coordinates) }))
    .sort((a, b) => Number(b.event_linked) - Number(a.event_linked) ||
      Number(b.tier === "district") - Number(a.tier === "district") ||
      b.visible_area - a.visible_area);
  element("district-layer-control").hidden = !mapLabels.some((label) => label.tier === "district");
  element("commune-layer-control").hidden = !mapLabels.some((label) => label.tier === "commune");
  element("map-admin-source").hidden = !mapLabels.length;
  text("map-admin-source", "Địa danh: huyện cũ theo GADM 4.1 · xã/phường Sơn La 2025. Phóng to để xem thêm tên xã.");

  const basinLayer = element("map-basins");
  const partialLayer = element("map-partial");
  const eventLayer = element("map-event");
  for (const feature of features) {
    const pathData = polygonPath(feature.geometry);
    if (!pathData) continue;
    const id = feature.id;
    const common = { d: pathData, "fill-rule": "evenodd" };
    feature.shape = svg("path", {
      ...common, class: "basin-path", "data-basin-id": id,
      tabindex: "-1", role: "button", "aria-label": "Lưu vực " + id,
      "aria-pressed": "false",
    });
    feature.partial = svg("path", { ...common, class: "partial-path", style: "display:none" });
    feature.outline = svg("path", { ...common, class: "selected-path" });
    basinLayer.append(feature.shape);
    partialLayer.append(feature.partial);
    if (feature.properties.event_linked) eventLayer.append(svg("path", { ...common, class: "event-path" }));
  }

  const facilityLayer = element("map-facilities");
  for (const feature of replay.facilities?.features ?? []) {
    if (feature.geometry?.type !== "Point") continue;
    const [x, y] = project(feature.geometry.coordinates);
    const marker = svg("rect", { x: x - 0.32, y: y - 0.32, width: 0.64, height: 0.64, class: "facility-marker", transform: "rotate(45 " + x + " " + y + ")" });
    const title = svg("title");
    title.textContent = feature.properties?.name || "Công trình";
    marker.append(title);
    facilityLayer.append(marker);
  }
  element("facility-layer-control").hidden = facilityLayer.childElementCount === 0;
  updateMapView();
}

function drawMapGrid(bounds) {
  const grid = element("map-grid");
  const lonPad = (bounds.right - bounds.left) * 0.3;
  const latPad = (bounds.bottom - bounds.top) * 0.3;
  const lonStep = niceIncrement((bounds.right - bounds.left) / 5);
  const latStep = niceIncrement((bounds.bottom - bounds.top) / 5);

  for (let lon = Math.ceil((bounds.left - lonPad) / lonStep) * lonStep; lon <= bounds.right + lonPad; lon += lonStep) {
    grid.append(svg("path", { d: polyline([[lon, bounds.top - latPad], [lon, bounds.bottom + latPad]]), class: "map-grid-line" }));
  }
  for (let lat = Math.ceil((bounds.top - latPad) / latStep) * latStep; lat <= bounds.bottom + latPad; lat += latStep) {
    grid.append(svg("path", { d: polyline([[bounds.left - lonPad, lat], [bounds.right + lonPad, lat]]), class: "map-grid-line" }));
  }
}

function updateMapView() {
  if (!mapView) return;
  const rect = map.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const originalRatio = mapView.width / mapView.height;
  const actualRatio = rect.width / rect.height;
  const width = originalRatio > actualRatio ? mapView.width : mapView.height * actualRatio;
  const height = originalRatio > actualRatio ? mapView.width / actualRatio : mapView.height;
  const x = mapView.x + (mapView.width - width) / 2;
  const y = mapView.y + (mapView.height - height) / 2;
  map.setAttribute("viewBox", [x, y, width, height].join(" "));
  const kmPerPixel = width / rect.width;
  updateAdminLabels(x, y, kmPerPixel, rect);
  for (const point of element("map-routes").querySelectorAll("[data-route-point]")) point.setAttribute("r", kmPerPixel * 8);
  for (const label of element("map-routes").querySelectorAll("[data-route-label]")) label.setAttribute("font-size", kmPerPixel * 8);
  const scale = niceIncrement(width * Math.min(78 / rect.width, 0.16));
  text("map-scale-label", scale < 1 ? number(scale * 1000, 0) + " m" : number(scale, 1) + " km");
  element("map-scale-bar").style.width = (scale / kmPerPixel) + "px";
}

function updateAdminLabels(viewX, viewY, kmPerPixel, rect) {
  const precinct = element("map-admin-labels");
  if (!mapLabels.length) return;
  const districts = element("layer-districts").checked;
  const communes = element("layer-communes").checked;
  const detailed = mapView.width <= homeView.width * 0.8;
  const placed = [];
  const nodes = [];
  for (const label of mapLabels) {
    const district = label.tier === "district";
    if (district ? !districts : !communes || (!detailed && !label.event_linked)) continue;
    const [x, y] = label.point;
    const screenX = (x - viewX) / kmPerPixel;
    const screenY = (y - viewY) / kmPerPixel;
    const fontPixels = district ? 12 : 11;
    labelMeasure.font = (district ? "750 " : "600 ") + fontPixels + "px system-ui";
    const halfWidth = labelMeasure.measureText(label.name).width / 2 + 5;
    const extent = (offset) => ({
      left: screenX - halfWidth, right: screenX + halfWidth,
      top: screenY + offset - 8, bottom: screenY + offset + 8,
    });
    const offsets = district || label.event_linked ? [0, -15, 15] : [0];
    const offset = offsets.find((candidate) => {
      const bounds = extent(candidate);
      return bounds.left >= 4 && bounds.right <= rect.width - 4 &&
        bounds.top >= 4 && bounds.bottom <= rect.height - 4 &&
        !placed.some((item) => item.left < bounds.right && bounds.left < item.right &&
          item.top < bounds.bottom && bounds.top < item.bottom);
    });
    if (offset === undefined) continue;
    const node = svg("text", {
      x, y: y + offset * kmPerPixel, "font-size": fontPixels * kmPerPixel,
      "stroke-width": 3.4 * kmPerPixel,
      class: "admin-label " + label.tier + (label.event_linked ? " event" : ""),
    });
    node.textContent = label.name;
    placed.push(extent(offset));
    nodes.push(node);
  }
  precinct.replaceChildren(...nodes);
}

function zoomMap(factor, anchor) {
  if (!mapView) return;
  const boundedFactor = Math.max(homeView.width / 100 / mapView.width, Math.min(homeView.width * 4 / mapView.width, factor));
  const [x, y] = anchor ?? [mapView.x + mapView.width / 2, mapView.y + mapView.height / 2];
  mapView.x += (x - mapView.x) * (1 - boundedFactor);
  mapView.y += (y - mapView.y) * (1 - boundedFactor);
  mapView.width *= boundedFactor;
  mapView.height *= boundedFactor;
  updateMapView();
}

function fitBasin() {
  if (!project) return;
  const points = featurePoints(selectedBasin().geometry).map(project);
  if (!points.length) return;
  mapView = viewForBounds(boundsOf(points), 0.65);
  updateMapView();
}

function legendItem(label, className, color) {
  const item = document.createElement("li");
  const key = document.createElement("span");
  key.className = className;
  if (color) key.style.setProperty(className === "line-key" ? "--line-key" : "--swatch", color);
  item.append(key, label);
  return item;
}

function valueOnMap(feature, assessment) {
  return state.theme === "cn" ? feature.properties.cn : assessment?.[state.theme];
}

function themeColor(theme, value) {
  if (!Number.isFinite(value)) return "url(#unknown-pattern)";
  const index = theme.stops.findIndex((stop) => stop > value) - 1;
  if (value < theme.stops[0]) return theme.colors[0];
  return index < 0 ? theme.colors.at(-1) : theme.colors[index];
}

function updateMap() {
  const frame = frames[state.index];
  const thematic = state.theme !== "level";
  const theme = themes[state.theme];
  const selectedLayer = element("map-selected");
  const selected = selectedBasin();
  selectedLayer.replaceChildren(...(selected.outline ? [selected.outline] : []));

  for (const feature of features) {
    if (!feature.shape) continue;
    const assessment = frame.assessments.get(feature.id);
    const level = levelOf(assessment);
    const value = valueOnMap(feature, assessment);
    const fill = thematic ? themeColor(theme, value) :
      level === "NO_DATA" ? "url(#unknown-pattern)" : "var(--" + levels[level].className + ")";
    feature.shape.style.fill = fill;
    feature.partial.style.display = isPartial(assessment) && fill !== "url(#unknown-pattern)" && state.theme !== "cn" ? "" : "none";
    feature.shape.setAttribute("aria-pressed", String(feature.id === state.selected));
    feature.shape.setAttribute("tabindex", feature.id === state.selected ? "0" : "-1");
  }

  element("map-event").style.display = element("layer-event").checked ? "" : "none";
  element("map-facilities").style.display = element("layer-facilities").checked ? "" : "none";
  element("map-routes").style.display = element("layer-routes").checked ? "" : "none";
  updateLegend();
}

function updateLegend() {
  const eventVisible = element("layer-event").checked && element("map-event").childElementCount;
  const facilitiesVisible = element("layer-facilities").checked && element("map-facilities").childElementCount;
  const routesVisible = element("layer-routes").checked && !!state.routeResult;
  const signature = [state.theme, eventVisible, facilitiesVisible, routesVisible].join("|");
  if (signature === legendSignature) return;
  legendSignature = signature;
  const legend = element("map-legend");
  legend.replaceChildren();
  if (state.theme === "level") {
    for (const level of Object.values(levels)) legend.append(legendItem(level.label, "legend-key " + level.className));
  } else {
    const theme = themes[state.theme];
    theme.stops.forEach((stop, index) => {
      const next = theme.stops[index + 1];
      const label = (next === undefined ? "≥ " + number(stop) : number(stop) + " – <" + number(next)) + (theme.units ? " " + theme.units : "");
      legend.append(legendItem(label, "legend-key", theme.colors[index]));
    });
    legend.append(legendItem("Thiếu dữ liệu", "legend-key no-data"));
  }
  if (state.theme !== "cn") legend.append(legendItem("Thiếu một phần", "legend-key partial"));
  if (eventVisible) legend.append(legendItem("Liên hệ sự kiện", "legend-key event-linked"));
  if (facilitiesVisible) legend.append(legendItem("Công trình", "legend-key facility"));
  if (routesVisible) {
    legend.append(legendItem("Tuyến ngắn nhất", "line-key baseline"), legendItem("Tuyến có trọng số", "line-key aware"));
  }
  const thresholds = replay.thresholds ?? {};
  const caption = state.theme === "level"
    ? "Cửa sổ 3 giờ · Ngưỡng thử nghiệm: mưa dư " + number(thresholds.excess_mm) + " mm · runoff " + number(thresholds.runoff_mm) + " mm."
    : themes[state.theme].label + " · " + (state.theme === "cn" ? "Thông số tĩnh theo lưu vực." : replay.source_label ?? "Dữ liệu tái dựng lịch sử");
  text("map-caption", caption);
}

function pointerCoordinates(event) {
  const point = map.createSVGPoint();
  point.x = event.clientX;
  point.y = event.clientY;
  const transform = map.getScreenCTM();
  if (!transform) return null;
  return point.matrixTransform(transform.inverse());
}

function bindMap() {
  let drag = null;
  let skipClick = false;
  const tooltip = element("map-tooltip");

  map.addEventListener("pointerdown", (event) => {
    if (event.button !== 0 || !mapView) return;
    drag = { x: event.clientX, y: event.clientY, pointer: event.pointerId, moved: false };
    skipClick = false;
  });
  map.addEventListener("pointermove", (event) => {
    if (drag && drag.pointer === event.pointerId) {
      if (!drag.moved && Math.hypot(event.clientX - drag.x, event.clientY - drag.y) < 4) return;
      if (!drag.moved) {
        drag.moved = true;
        map.setPointerCapture(event.pointerId);
        map.classList.add("is-dragging");
        tooltip.hidden = true;
      }
      const rect = map.getBoundingClientRect();
      const ratio = map.viewBox.baseVal.width / rect.width;
      mapView.x -= (event.clientX - drag.x) * ratio;
      mapView.y -= (event.clientY - drag.y) * ratio;
      drag.x = event.clientX;
      drag.y = event.clientY;
      updateMapView();
      return;
    }
    const feature = basinsById.get(event.target.dataset?.basinId);
    if (!feature || event.pointerType === "touch") {
      tooltip.hidden = true;
      return;
    }

    const assessment = frames[state.index].assessments.get(feature.id);
    const quality = qualityLabel(assessment);
    const mapValue = valueOnMap(feature, assessment);
    const theme = themes[state.theme];
    const themeLabel = theme ? " · " + theme.label + " " + number(mapValue) + (Number.isFinite(mapValue) && theme.units ? " " + theme.units : "") : "";
    tooltip.textContent = feature.id + " · " + levels[levelOf(assessment)].label + (quality ? " · " + quality : "") + themeLabel;
    tooltip.hidden = false;
    const rect = map.getBoundingClientRect();
    const x = Math.max(6, Math.min(rect.width - tooltip.offsetWidth - 6, event.clientX - rect.left + 12));
    const y = Math.max(6, Math.min(rect.height - tooltip.offsetHeight - 6, event.clientY - rect.top + 12));
    tooltip.style.transform = "translate(" + x + "px, " + y + "px)";
  });
  for (const eventName of ["pointerup", "pointercancel", "pointerleave", "lostpointercapture"]) {
    map.addEventListener(eventName, () => {
      tooltip.hidden = true;
      if (drag) skipClick = drag.moved;
      drag = null;
      map.classList.remove("is-dragging");
    });
  }
  map.addEventListener("click", (event) => {
    const id = event.target.dataset?.basinId;
    if (id && !skipClick) selectBasin(id);
    skipClick = false;
  });
  map.addEventListener("wheel", (event) => {
    if (!event.ctrlKey) return;
    event.preventDefault();
    const point = pointerCoordinates(event);
    zoomMap(event.deltaY > 0 ? 1.25 : 0.8, point ? [point.x, point.y] : undefined);
    tooltip.hidden = true;
  }, { passive: false });
  map.addEventListener("keydown", (event) => {
    const id = event.target.dataset?.basinId;
    if (id && (event.key === "Enter" || event.key === " ")) {
      event.preventDefault();
      selectBasin(id);
      return;
    }
    if (!mapView) return;
    const delta = mapView.width / 14;
    switch (event.key) {
      case "+": case "=": zoomMap(0.8); break;
      case "-": zoomMap(1.25); break;
      case "ArrowUp": mapView.y -= delta; break;
      case "ArrowDown": mapView.y += delta; break;
      case "ArrowLeft": mapView.x -= delta; break;
      case "ArrowRight": mapView.x += delta; break;
      default: return;
    }
    event.preventDefault();
    updateMapView();
  });
  element("zoom-in").addEventListener("click", () => zoomMap(0.75));
  element("zoom-out").addEventListener("click", () => zoomMap(1.35));
  element("zoom-fit").addEventListener("click", () => {
    if (!homeView) return;
    mapView = { ...homeView };
    updateMapView();
  });
  element("zoom-basin").addEventListener("click", fitBasin);
  element("map-theme").addEventListener("change", (event) => {
    state.theme = event.target.value;
    updateMap();
  });
  for (const id of ["layer-event", "layer-facilities", "layer-routes"]) element(id).addEventListener("change", updateMap);
  for (const id of ["layer-districts", "layer-communes"]) element(id).addEventListener("change", updateMapView);
  element("basin-select").addEventListener("change", (event) => selectBasin(event.target.value));
  new ResizeObserver(updateMapView).observe(map);
}

function updateCounts(frame) {
  const counts = { PRIORITY_REVIEW: 0, MONITOR: 0, NOT_FLAGGED: 0, NO_DATA: 0 };
  for (const feature of features) counts[levelOf(frame.assessments.get(feature.id))]++;
  text("count-priority", number(counts.PRIORITY_REVIEW, 0));
  text("count-monitor", number(counts.MONITOR, 0));
  text("count-clear", number(counts.NOT_FLAGGED, 0));
  text("count-missing", number(counts.NO_DATA, 0));
}

function explainAssessment(assessment, threshold) {
  if (isWarmup(assessment)) return "Đang khởi tạo trạng thái mưa và cửa sổ đánh giá.";
  const level = levelOf(assessment);
  if (level === "NO_DATA") return "Thiếu tín hiệu đủ điều kiện đánh giá tại mốc này.";
  const meets = (value, limit) => Number.isFinite(limit) && Number.isFinite(value) && value >= limit;
  switch (level) {
    case "PRIORITY_REVIEW":
      return "Mưa dư và runoff 3 giờ đều đạt ngưỡng thử nghiệm.";
    case "MONITOR":
      if (meets(assessment.excess_3h_mm, threshold.excess_mm)) return "Mưa dư 3 giờ đạt ngưỡng thử nghiệm.";
      if (meets(assessment.runoff_3h_mm, threshold.runoff_mm)) return "Runoff 3 giờ đạt ngưỡng thử nghiệm.";
      return "Một tín hiệu đánh giá đạt ngưỡng thử nghiệm.";
    default:
      return isPartial(assessment) ? "Tín hiệu hiện có dưới ngưỡng. Dữ liệu còn thiếu." : "Các tín hiệu hiện có dưới ngưỡng thử nghiệm.";
  }
}

function updateBasin() {
  const properties = selectedBasin().properties;
  const assessment = selectedAssessment();
  const level = levels[levelOf(assessment)];
  const status = qualityLabel(assessment);
  const thresholds = replay.thresholds ?? {};
  text("basin-id", state.selected);
  const levelTag = element("basin-level");
  levelTag.className = "status-tag " + level.className;
  levelTag.textContent = level.label;
  element("basin-status").hidden = !status;
  text("basin-status", status);
  text("basin-explanation", explainAssessment(assessment, thresholds));

  metric("metric-excess", assessment?.excess_3h_mm, "mm", 2);
  metric("metric-runoff", assessment?.runoff_3h_mm, "mm", 2);
  text("threshold-excess", "Ngưỡng " + number(thresholds.excess_mm, 2) + " mm");
  text("threshold-runoff", "Ngưỡng " + number(thresholds.runoff_mm, 2) + " mm");
  metric("metric-rain", assessment?.rain_mm, "mm");
  metric("metric-soil", assessment?.soil_moisture, "m³/m³", 3);
  metric("metric-cn", properties.cn);
  text("metric-coverage", percent(assessment?.coverage));
  text("coverage-detail", "Độ phủ theo nguồn · Mưa " + percent(assessment?.rain_coverage) +
    " · Runoff " + percent(assessment?.runoff_coverage) + " · Độ ẩm " + percent(assessment?.soil_coverage));
  text("basin-version", properties.basin_version == null ? "" : "Phiên bản lưu vực " + properties.basin_version);
}

function updateImpact() {
  const selected = selectedBasin();
  const properties = selected.properties;
  const downstream = properties.downstream_id == null ? null : String(properties.downstream_id);
  const upstream = upstreamByBasin.get(selected.id) ?? [];
  const linkedFacilities = facilitiesByBasin.get(selected.id) ?? [];
  text("impact-scope", "Lưu vực " + selected.id + " · " + levels[levelOf(selectedAssessment())].label);
  text("impact-label", replay.infrastructure_label || "Dữ liệu phơi nhiễm theo phạm vi lưu vực.");
  const frame = frames[state.index];
  const scope = features.filter((feature) => feature.properties.event_linked);
  const assessed = scope.filter((feature) => levelOf(frame.assessments.get(feature.id)) !== "NO_DATA");
  const flagged = assessed.filter((feature) =>
    ["PRIORITY_REVIEW", "MONITOR"].includes(levelOf(frame.assessments.get(feature.id)))
  );
  const knownPopulation = flagged.map((feature) => feature.properties.population).filter(Number.isFinite);
  const facilityIds = new Set(flagged.flatMap((feature) =>
    (facilitiesByBasin.get(feature.id) ?? []).map((facility) => facility.facility_id)
  ).filter(Boolean));
  text("impact-frame-coverage", flagged.length + "/" + scope.length +
    " basin liên quan được gắn cờ · Có tín hiệu " + assessed.length + "/" + scope.length +
    " · Có số dân " + knownPopulation.length + "/" + flagged.length + " basin gắn cờ");
  metric("impact-frame-population", assessed.length && (!flagged.length || knownPopulation.length)
    ? knownPopulation.reduce((sum, value) => sum + value, 0) : null, "người", 0);
  metric("impact-frame-facilities", assessed.length ? facilityIds.size : null, "", 0);
  metric("impact-population", properties.population, "người", 0);
  metric("impact-facilities", properties.facility_count, "", 0);
  metric("impact-roads", properties.road_length_km, "km");
  text("population-detail", properties.population_year != null
    ? "WorldPop " + properties.population_year + " · Độ phủ " + percent(properties.population_coverage) : "");

  text("impact-relation", properties.event_linked ? "Có liên hệ không gian với sự kiện lịch sử." : "Chưa có liên hệ sự kiện trong bản dữ liệu này.");
  const downstreamLink = element("downstream-link");
  downstreamLink.hidden = downstream == null || !basinsById.has(downstream);
  downstreamLink.dataset.basin = downstream ?? "";
  downstreamLink.textContent = downstream == null ? "" : "Hạ lưu " + downstream + " ↗";
  const upstreamLink = element("upstream-link");
  upstreamLink.hidden = upstream.length !== 1;
  upstreamLink.dataset.basin = upstream[0] ?? "";
  upstreamLink.textContent = upstream.length ? "Thượng lưu " + upstream[0] + " ↗" : "";
  text("upstream-summary", upstream.length > 1
    ? "Thượng lưu liền kề: " + upstream.join(", ")
    : downstream != null && !basinsById.has(downstream) ? "Hạ lưu ngoài vùng phát lại: " + downstream : "");
  const facilityNames = linkedFacilities.map((facility) => facility.name).filter(Boolean);
  element("impact-facility-names").hidden = facilityNames.length === 0;
  text("impact-facility-names", facilityNames.length ? facilityNames.slice(0, 4).join(" · ") + (facilityNames.length > 4 ? " · +" + (facilityNames.length - 4) : "") : "");
}

function selectBasin(id) {
  if (!basinsById.has(id)) return;
  state.selected = id;
  element("basin-select").value = id;
  element("live-basin").value = id;
  updateMap();
  updateBasin();
  updateImpact();
  updateChart();
}

function playbackButton() {
  const play = element("play");
  const label = state.playing ? "Tạm dừng" : "Phát";
  play.setAttribute("aria-label", label);
  play.title = label;
  play.firstElementChild.textContent = state.playing ? "Ⅱ" : "▶";
  play.disabled = frames.length < 2;
}

function stopPlayback() {
  clearTimeout(state.playTimer);
  state.playTimer = null;
  state.playing = false;
  playbackButton();
}

function schedulePlayback() {
  clearTimeout(state.playTimer);
  if (!state.playing) return;
  const speed = Number(element("speed").value);
  state.playTimer = setTimeout(() => {
    setFrame(state.index + 1);
    if (state.index === frames.length - 1) stopPlayback();
    else schedulePlayback();
  }, 950 / speed);
}

function startPlayback() {
  if (frames.length < 2) return;
  if (state.index >= frames.length - 1) setFrame(0);
  state.playing = true;
  playbackButton();
  schedulePlayback();
}

function updateTimeline(frame) {
  const current = element("current-time");
  current.dateTime = frame.sourceTime;
  current.textContent = stamp(frame.time);
  timeline.value = state.index;
  timeline.setAttribute("aria-valuetext", stamp(frame.time, true) + " UTC+7");
  element("step-prev").disabled = state.index <= 0;
  element("step-next").disabled = state.index >= frames.length - 1;

  const description = [];
  if (frame.warmup || [...frame.assessments.values()].some(isWarmup)) description.push("Có lưu vực đang khởi tạo");
  if ([...frame.assessments.values()].some(isPartial)) description.push("Có lưu vực thiếu dữ liệu");
  if (recordedEvent(frame.time)) description.push("Trong khoảng sự kiện");
  text("slot-context", "Mốc " + (state.index + 1) + "/" + frames.length + (description.length ? " · " + description.join(" · ") : ""));
}

function setFrame(index) {
  state.index = Math.max(0, Math.min(frames.length - 1, index));
  const frame = frames[state.index];
  updateCounts(frame);
  updateTimeline(frame);
  updateMap();
  updateBasin();
  updateImpact();
  updateChart();
  if (state.routeOpened) queueRoute();
}

function eventFrames() {
  const indices = [];
  for (const [index, frame] of frames.entries()) if (recordedEvent(frame.time)) indices.push(index);
  return indices.length ? [indices[0], indices.at(-1)] : null;
}

function bindTimeline() {
  const last = frames.length - 1;
  timeline.max = last;
  timeline.disabled = last === 0;
  text("first-slot", stamp(frames[0].time));
  text("last-slot", stamp(frames[last].time));
  const event = eventFrames();
  const eventTrack = element("timeline-event");
  eventTrack.hidden = !event;
  const legend = element("timeline-legend");
  legend.hidden = !event;
  if (event) {
    const width = Math.max(1.25, (event[1] - event[0]) / Math.max(last, 1) * 100);
    eventTrack.style.left = Math.min(100 - width, event[0] / Math.max(last, 1) * 100) + "%";
    eventTrack.style.width = width + "%";
  }
  const missing = frames.flatMap((frame, index) =>
    [...frame.assessments.values()].some((assessment) => levelOf(assessment) !== "NO_DATA") ? [] : [index]);
  if (missing.length) {
    if (!event) legend.replaceChildren();
    legend.hidden = false;
    const key = document.createElement("span");
    key.className = "missing-tick";
    legend.append(key, " Mốc chưa đánh giá");
    for (const index of missing) {
      const mark = document.createElement("span");
      mark.className = "timeline-missing";
      mark.style.left = (index / Math.max(last, 1) * 100) + "%";
      element("timeline-track").append(mark);
    }
  }
  playbackButton();
  element("play").addEventListener("click", () => state.playing ? stopPlayback() : startPlayback());
  element("speed").addEventListener("change", schedulePlayback);
  element("step-prev").addEventListener("click", () => {
    stopPlayback();
    setFrame(state.index - 1);
  });
  element("step-next").addEventListener("click", () => {
    stopPlayback();
    setFrame(state.index + 1);
  });
  timeline.addEventListener("input", (event) => {
    stopPlayback();
    setFrame(Number(event.target.value));
  });
}

function getRouteQuery() {
  const origin = element("route-origin").value;
  const destination = element("route-destination").value;
  const lambda = element("risk-lambda").valueAsNumber;
  if (!origin || !destination || origin === destination || !Number.isFinite(lambda) || !element("risk-lambda").validity.valid) return null;
  return { slot_index: state.index, origin, destination, risk_lambda: lambda };
}

function routeMessage(message, index = state.index) {
  const status = element("route-status");
  status.textContent = message;
  status.dataset.slot = index;
}

function routeGeometry(geometry) {
  if (!project || !geometry) return "";
  if (geometry.type === "LineString") return polyline(geometry.coordinates);
  if (geometry.type === "MultiLineString") return geometry.coordinates.map(polyline).join("");
  return "";
}

function fitRoutes() {
  const geometries = [state.routeResult?.baseline?.geometry, state.routeResult?.risk_aware?.geometry];
  const points = geometries.flatMap((geometry) => {
    if (geometry?.type === "LineString") return geometry.coordinates;
    return geometry?.type === "MultiLineString" ? geometry.coordinates.flat() : [];
  });
  if (!project || !points.length) return;
  mapView = viewForBounds(boundsOf(points.map(project)), 0.18);
  updateMapView();
}

function drawRoutes(result, query) {
  const overlay = element("map-routes");
  overlay.replaceChildren();
  element("fit-routes").hidden = true;
  if (!result || !project) return;
  const baselinePath = routeGeometry(result.baseline?.geometry);
  const riskPath = routeGeometry(result.risk_aware?.geometry);
  if (!baselinePath && !riskPath) return;
  element("fit-routes").hidden = false;
  for (const path of [baselinePath, riskPath]) if (path) overlay.append(svg("path", { d: path, class: "route-halo" }));
  if (riskPath) overlay.append(svg("path", { d: riskPath, class: "route-path" }));
  if (baselinePath) overlay.append(svg("path", { d: baselinePath, class: "route-path route-baseline" }));

  for (const [id, label] of [[query.origin, "A"], [query.destination, "B"]]) {
    const point = routePoints.get(id);
    if (!point || !Number.isFinite(point.lon) || !Number.isFinite(point.lat)) continue;
    const [x, y] = project([point.lon, point.lat]);
    const scale = map.viewBox.baseVal.width / Math.max(map.clientWidth, 1);
    overlay.append(svg("circle", { cx: x, cy: y, r: scale * 8, class: "route-point", "data-route-point": "" }));
    const title = svg("text", { x, y, class: "route-point-label", "font-size": scale * 8, "data-route-label": "" });
    title.textContent = label;
    overlay.append(title);
  }
}

function updateRouteTable(result) {
  const table = element("route-results");
  const body = element("route-metrics");
  body.replaceChildren();
  table.hidden = !result;
  if (!result) return;

  const rows = [
    ["Chiều dài", "length_m", 0.001, " km"],
    ["Đường phơi nhiễm", "exposed_length_m", 0.001, " km"],
    ["Đường thiếu đánh giá", "unknown_length_m", 0.001, " km"],
    ["Chi phí mô hình", "cost", 1, ""],
  ];
  for (const [label, field, divisor, unit] of rows) {
    const row = document.createElement("tr");
    const heading = document.createElement("th");
    heading.scope = "row";
    heading.textContent = label;
    row.append(heading);
    for (const path of [result.baseline, result.risk_aware]) {
      const cell = document.createElement("td");
      const value = path?.[field];
      cell.textContent = Number.isFinite(value) ? number(value * divisor, 2) + unit : "—";
      row.append(cell);
    }
    body.append(row);
  }
}

function showRoute(result, query) {
  const slotStamp = stamp(frames[query.slot_index].time);
  state.routeResult = result?.status === "OK" && (result.baseline || result.risk_aware) ? result : null;
  drawRoutes(state.routeResult, query);
  updateRouteTable(state.routeResult);
  updateLegend();

  if (state.routeResult) {
    const samePath = result.baseline && result.risk_aware
      && JSON.stringify(result.baseline.edge_ids) === JSON.stringify(result.risk_aware.edge_ids);
    routeMessage(slotStamp + " · " + (samePath ? "Hai kịch bản trùng tuyến." : "So sánh theo cùng mốc."), query.slot_index);
  } else if (result?.status === "NO_ROUTE") {
    routeMessage(slotStamp + " · Không tìm được tuyến kết nối.", query.slot_index);
  } else {
    routeMessage(slotStamp + " · Thiếu dữ liệu để định tuyến.", query.slot_index);
  }
}

function queueRoute(delay = 100) {
  clearTimeout(state.routeTimer);
  state.routeRequest?.abort();
  state.routeRequest = null;
  const query = getRouteQuery();
  state.routeResult = null;
  drawRoutes(null);
  updateRouteTable(null);
  updateLegend();
  if (!query) {
    const message = routePoints.size >= 2 ? "Chọn hai điểm khác nhau và hệ số phạt hợp lệ." : "Thiếu điểm định tuyến cho đợt phát lại.";
    routeMessage(message);
    return;
  }
  const key = JSON.stringify(query);
  if (state.routeCache.has(key)) {
    showRoute(state.routeCache.get(key), query);
    return;
  }

  routeMessage(stamp(frames[query.slot_index].time) + " · Đang tính tuyến…");
  state.routeTimer = setTimeout(async () => {
    const controller = new AbortController();
    state.routeRequest = controller;
    try {
      const response = await fetch("/api/v1/routing/compare", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: key, signal: controller.signal,
      });
      if (!response.ok) throw Error("HTTP " + response.status);
      const result = await response.json();
      if (state.routeRequest !== controller) return;
      if (state.routeCache.size >= 128) state.routeCache.delete(state.routeCache.keys().next().value);
      state.routeCache.set(key, result);
      showRoute(result, query);
    } catch {
      if (state.routeRequest === controller) routeMessage(stamp(frames[query.slot_index].time) + " · Không tải được kết quả định tuyến.");
    } finally {
      if (state.routeRequest === controller) state.routeRequest = null;
    }
  }, delay);
}

function bindTabs() {
  const tabs = [...document.querySelectorAll('[role="tab"]')];
  const showTab = (active) => {
    for (const tab of tabs) {
      tab.setAttribute("aria-selected", String(tab === active));
      tab.tabIndex = tab === active ? 0 : -1;
      element(tab.getAttribute("aria-controls")).hidden = tab !== active;
    }

    if (active.id === "tab-route" && !state.routeOpened) {
      state.routeOpened = true;
      queueRoute(0);
    }
  };

  for (const [index, tab] of tabs.entries()) {
    tab.addEventListener("click", () => showTab(tab));
    tab.addEventListener("keydown", (event) => {
      let target;
      switch (event.key) {
        case "ArrowRight": target = tabs[(index + 1) % tabs.length]; break;
        case "ArrowLeft": target = tabs[(index + tabs.length - 1) % tabs.length]; break;
        case "Home": target = tabs[0]; break;
        case "End": target = tabs.at(-1); break;
        default: return;
      }
      event.preventDefault();
      showTab(target);
      target.focus();
    });
  }
  for (const id of ["downstream-link", "upstream-link"]) {
    element(id).addEventListener("click", (event) => {
      selectBasin(event.currentTarget.dataset.basin);
      fitBasin();
    });
  }
}

function initializeRoutes() {
  const start = element("route-origin");
  const destination = element("route-destination");
  for (const [id, point] of routePoints) {
    let name = point.label || id;
    if (Number.isFinite(point.lat) && Number.isFinite(point.lon)) {
      name += " · " + point.lat.toFixed(3) + "°B, " + point.lon.toFixed(3) + "°Đ";
    }
    addOption(start, id, name);
    addOption(destination, id, name);
  }
  if (replay.route?.origin != null) start.value = String(replay.route.origin);
  if (replay.route?.destination != null) destination.value = String(replay.route.destination);
  if (!start.value && start.options.length) start.selectedIndex = 0;
  if ((!destination.value || (!replay.route?.destination && destination.value === start.value)) && destination.options.length > 1) destination.selectedIndex = 1;
  const routeAvailable = routePoints.size >= 2;
  for (const id of ["route-origin", "route-destination", "risk-lambda", "route-compare"]) element(id).disabled = !routeAvailable;
  text("route-note", replay.infrastructure_label || "Kịch bản trên dữ liệu đường bộ hiện có.");
  element("fit-routes").addEventListener("click", fitRoutes);
  element("route-form").addEventListener("submit", (event) => {
    event.preventDefault();
    queueRoute(0);
  });
  for (const id of ["route-origin", "route-destination", "risk-lambda"]) {
    element(id).addEventListener("change", () => {
      if (state.routeOpened) queueRoute(100);
    });
  }
}

function chartKey(series) {
  return series.key + (element("chart-window").value === "3" ? "_3h_mm" : "_mm");
}

function chartText(x, y, label, anchor = "start") {
  const node = svg("text", { x, y, "text-anchor": anchor, class: "chart-text" });
  node.textContent = label;
  return node;
}

function updateChart() {
  const rect = chart.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const width = rect.width;
  const height = rect.height;
  const left = 37;
  const right = width - 18;
  const top = 19;
  const bottom = height - 26;
  const firstTime = frames[0].time;
  const duration = frames.at(-1).time - firstTime;
  const xAt = (index) => duration > 0 ? left + (frames[index].time - firstTime) / duration * (right - left) : (left + right) / 2;
  const values = chartSeries.map((series) => {
    const key = chartKey(series);
    return { ...series, key, values: frames.slice(0, state.index + 1)
      .map((frame) => frame.assessments.get(state.selected)?.[key]) };
  });
  const available = values.flatMap((series) => series.values.filter(Number.isFinite));
  const max = Math.max(0, ...available);
  const step = niceIncrement(max / 3);
  const ceiling = Math.max(step * 3, Math.ceil(max / step) * step);
  const yAt = (value) => bottom - value / ceiling * (bottom - top);
  chart.setAttribute("viewBox", [0, 0, width, height].join(" "));
  chart.replaceChildren();

  const event = eventFrames();
  if (event) {
    const x = xAt(event[0]);
    chart.append(svg("rect", { x, y: top, width: Math.max(2, xAt(event[1]) - x), height: bottom - top, class: "chart-event-band" }));
  }

  chart.append(chartText(4, top - 7, "mm"));
  for (let value = 0; value <= ceiling + step / 10; value += step) {
    const y = yAt(value);
    chart.append(svg("line", { x1: left, x2: right, y1: y, y2: y, class: "chart-grid" }));
    chart.append(chartText(left - 7, y + 3.2, number(value, 2), "end"));
  }
  const tickCount = Math.max(2, Math.min(frames.length, Math.floor(width / 110) + 1));
  const ticks = new Set(Array.from({ length: tickCount }, (_, index) => Math.round(index / (tickCount - 1) * (frames.length - 1))));
  for (const index of ticks) {
    const anchor = index === 0 ? "start" : index === frames.length - 1 ? "end" : "middle";
    chart.append(chartText(xAt(index), height - 8, stamp(frames[index].time), anchor));
  }

  const cursor = xAt(state.index);
  chart.append(svg("line", { x1: cursor, x2: cursor, y1: top, y2: bottom, class: "chart-cursor" }));
  const lines = svg("g");
  const dots = svg("g");
  chart.append(lines, dots);
  const activeValues = [];
  for (const series of values) {
    let active = false;
    let path = "";
    for (const [index, value] of series.values.entries()) {
      if (!Number.isFinite(value)) {
        active = false;
        continue;
      }
      const x = xAt(index);
      const y = yAt(value);
      path += (active ? "L" : "M") + x.toFixed(2) + "," + y.toFixed(2);
      if (index === state.index || (!active && !Number.isFinite(series.values[index + 1]))) {
        const dot = svg("circle", { cx: x, cy: y, r: index === state.index ? 3.7 : 2.5, fill: series.color, class: "chart-dot" });
        const title = svg("title");
        title.textContent = stamp(frames[index].time) + " · " + series.label + " " + number(value, 2) + " mm";
        dot.append(title);
        dots.append(dot);
      }
      active = true;
    }
    if (path) lines.append(svg("path", { d: path, class: "chart-series", stroke: series.color, "data-series": series.key }));
    const activeValue = series.values[state.index];
    activeValues.push(series.label + " " + (Number.isFinite(activeValue) ? number(activeValue, 2) + " mm" : "thiếu dữ liệu"));
  }

  const description = "Lưu vực " + state.selected + " · " + stamp(frames[state.index].time) + " · " + activeValues.join(" · ");
  text("chart-subtitle", description);
  chart.setAttribute("aria-label", description);
  element("chart-empty").hidden = available.length > 0;
  chartFrame = { width, xAt };
}

function bindChart() {
  const legend = element("chart-legend");
  for (const series of chartSeries) legend.append(legendItem(series.label, "line-key", series.color));
  element("chart-window").addEventListener("change", updateChart);
  new ResizeObserver(updateChart).observe(chart);
  chart.addEventListener("click", (event) => {
    if (!chartFrame) return;
    const rect = chart.getBoundingClientRect();
    const x = (event.clientX - rect.left) * chartFrame.width / rect.width;
    let nearest = 0;
    for (let index = 1; index < frames.length; index++) {
      if (Math.abs(chartFrame.xAt(index) - x) < Math.abs(chartFrame.xAt(nearest) - x)) nearest = index;
    }
    stopPlayback();
    setFrame(nearest);
  });
}

function groupFacilities() {
  const groups = new Map();
  const ids = new Map();
  for (const { properties = {} } of replay.facilities?.features ?? []) {
    for (const basin of properties.basin_ids ?? []) {
      const id = String(basin);
      const entries = groups.get(id) ?? [];
      const deduped = ids.get(id) ?? new Set();
      if (properties.facility_id == null || !deduped.has(properties.facility_id)) {
        entries.push(properties);
        deduped.add(properties.facility_id);
      }
      groups.set(id, entries);
      ids.set(id, deduped);
    }
  }
  return groups;
}

function initializeProvenance() {
  const list = element("snapshot-list");
  element("provenance").hidden = false;
  const warmup = parseTime(replay.warmup_start);
  const warmupLabel = Number.isFinite(warmup) ? "Dữ liệu khởi tạo từ " + stamp(warmup, true) + " UTC+7" : null;
  text("provenance-note", [replay.run_id, replay.source_label, replay.infrastructure_label, warmupLabel].filter(Boolean).join(" · "));
  for (const [key, value] of Object.entries(replay.snapshot_refs ?? {})) {
    const name = document.createElement("dt");
    name.textContent = key;
    const version = document.createElement("dd");
    version.textContent = value == null ? "—" : typeof value === "object" ? JSON.stringify(value) : String(value);
    list.append(name, version);
  }
}

function initialize(data) {
  replay = data;
  frames = (replay.slots ?? []).map((slot) => ({
    sourceTime: slot.time,
    time: parseTime(slot.time),
    warmup: slot.warmup === true || String(slot.status ?? "").toUpperCase().includes("WARM"),
    assessments: new Map((slot.assessments ?? []).map((assessment) => [String(assessment.basin_id), assessment])),
  }));
  features = (replay.basins?.features ?? [])
    .filter((feature) => feature.properties?.basin_id != null)
    .map((feature) => ({ ...feature, id: String(feature.properties.basin_id) }));
  if (!frames.length || !features.length || frames.some((frame) => !Number.isFinite(frame.time))) {
    throw Error("Dữ liệu phát lại thiếu lưu vực hoặc mốc thời gian hợp lệ.");
  }
  features.sort((first, second) => first.id.localeCompare(second.id, "vi", { numeric: true }));
  basinsById = new Map(features.map((feature) => [feature.id, feature]));
  facilitiesByBasin = groupFacilities();
  upstreamByBasin = new Map();
  for (const feature of features) {
    if (feature.properties.downstream_id == null) continue;
    const id = String(feature.properties.downstream_id);
    const upstream = upstreamByBasin.get(id) ?? [];
    upstream.push(feature.id);
    upstreamByBasin.set(id, upstream);
  }
  routePoints = new Map((replay.route?.points ?? []).map((point) => [String(point.id), point]));
  eventStart = eventBoundary(replay.event_start);
  eventEnd = eventBoundary(replay.event_end, true);

  const event = eventFrames();
  const linked = features.filter((feature) => feature.properties.event_linked);
  const selectionPool = linked.length ? linked : features;
  state.index = event ? event[0] : 0;
  const levelRank = Object.keys(levels);
  const startingFrame = frames[state.index];
  state.selected = [...selectionPool].sort((first, second) => {
    const a = startingFrame.assessments.get(first.id);
    const b = startingFrame.assessments.get(second.id);
    return levelRank.indexOf(levelOf(a)) - levelRank.indexOf(levelOf(b)) || (b?.rain_mm ?? -1) - (a?.rain_mm ?? -1);
  })[0].id;

  if (replay.title) text("event-title", replay.title);
  if (replay.source_label) text("source-label", replay.source_label);
  const thresholds = replay.thresholds ?? {};
  if (Number.isFinite(thresholds.excess_mm)) {
    text("rule-excess", "mưa dư SCS–CN ≥ " + number(thresholds.excess_mm) + " mm");
  }
  if (Number.isFinite(thresholds.runoff_mm)) {
    text("rule-runoff", "surface runoff ≥ " + number(thresholds.runoff_mm) + " mm");
  }
  text("event-period", "Khoảng sự kiện ghi nhận · " + timeRange(eventStart, eventEnd > eventStart ? eventEnd - 1 : eventEnd));
  text("map-summary", number(features.length, 0) + " lưu vực · " + number(linked.length, 0) + " liên hệ sự kiện");
  text("event-places", (replay.event_places ?? []).filter(Boolean).join(" · ") || "Chưa có địa danh trong bản dữ liệu này.");

  const basinSelector = element("basin-select");
  for (const feature of features) addOption(basinSelector, feature.id, feature.id + (feature.properties.event_linked ? " · Sự kiện" : ""));
  basinSelector.value = state.selected;
  const liveBasin = element("live-basin");
  for (const feature of features) addOption(liveBasin, feature.id, feature.id);
  liveBasin.value = state.selected;
  element("live-basin-control").hidden = false;
  element("dashboard").hidden = false;
  initializeMap();
  initializeRoutes();
  initializeProvenance();
  bindMap();
  bindTimeline();
  bindTabs();
  bindChart();
  setFrame(state.index);
  updateDashboardView();
}

async function loadReplay() {
  try {
    const response = await fetch("/api/v1/replay");
    if (!response.ok) throw Error("HTTP " + response.status);
    initialize(await response.json());
  } catch (error) {
    text("event-period", "Dữ liệu phát lại chưa sẵn sàng.");
    const alert = element("error-message");
    alert.hidden = false;
    alert.textContent = "Không tải được bản phát lại. " + error.message;
  }
}

function updateDashboardView() {
  const live = location.hash === "#live";
  element("replay-view").hidden = live;
  element("live-view").hidden = !live;
  element("view-live").setAttribute("aria-current", live ? "page" : "false");
  element("view-replay").setAttribute("aria-current", live ? "false" : "page");
  element("view-mode").textContent = live ? "Dự báo trực tiếp" : "Tái dựng lịch sử";
  const frame = element("live-frame");
  if (live) {
    if (state.playing) stopPlayback();
    const link = element("live-link");
    const url = new URL(link.href);
    const basin = element("live-basin").value;
    if (basin) url.searchParams.set("basin_id", basin);
    link.href = url.href;
    url.searchParams.set("embed", "1");
    if (frame.getAttribute("src") !== url.href) frame.src = url.href;
  } else {
    frame.removeAttribute("src");
  }
}

window.addEventListener("hashchange", updateDashboardView);
element("live-basin").addEventListener("change", updateDashboardView);
updateDashboardView();
loadReplay();
