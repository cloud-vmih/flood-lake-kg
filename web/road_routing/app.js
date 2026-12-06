const names = {
  shortest: ["Ngắn nhất · baseline", "#2470a0"], fastest: ["Nhanh nhất · baseline", "#c97818"], risk_aware: ["Xét nguy cơ", "#198062"],
};
const groups = {healthcare: "Y tế", shelter: "Trú ẩn", evacuation_verified: "Sơ tán đã xác minh"};
const statuses = {
  unknown: "Chưa xác định", baseline_disconnected: "Graph ban đầu chưa nối",
  isolated_in_scenario: "Có thể cô lập trong kịch bản", detour: "Còn đường vòng", reachable: "Còn kết nối",
};
const get = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 1});
let result = null;
let revision = 0;

async function request(path, body) {
  const response = await fetch(path, body && {
    method: "POST", body: JSON.stringify(body), headers: {"Content-Type": "application/json"},
  });
  const data = await response.json();
  if (!response.ok) throw new Error(data.detail);
  return data;
}

function plot(canvas, series, {invertY = true, aspect = false, metricX = false} = {}) {
  const size = canvas.getBoundingClientRect();
  const ratio = window.devicePixelRatio || 1;
  canvas.width = Math.max(1, Math.round(size.width * ratio));
  canvas.height = Math.max(1, Math.round(size.height * ratio));
  const context = canvas.getContext("2d");
  context.scale(ratio, ratio);
  const {width, height} = size;
  const coordinates = series.flatMap(({lines}) => lines.flat()).filter((p) => Number.isFinite(p[0]) && Number.isFinite(p[1]));
  if (!coordinates.length) {
    context.fillStyle = "#54696a";
    context.fillText("Chưa có dữ liệu", 16, 26);
    return;
  }
  const [xmin, xmax, ymin, ymax] = coordinates.reduce(([a, b, c, d], [x, y]) =>
    [Math.min(a,x), Math.max(b,x), Math.min(c,y), Math.max(d,y)], [Infinity,-Infinity,Infinity,-Infinity]);
  const left = metricX ? 56 : 18;
  const bottom = metricX ? 32 : 18;
  const scaleX = (width - left - 18) / Math.max(xmax - xmin, 1e-9);
  const scaleY = (height - bottom - 18) / Math.max(ymax - ymin, 1e-9);
  const correction = aspect ? Math.cos(((ymax + ymin) / 2) * Math.PI / 180) : 1;
  const sy = aspect ? Math.min(scaleX / correction, scaleY) : scaleY;
  const sx = aspect ? sy * correction : scaleX;
  const offsetX = left + (width - left - 18 - (xmax - xmin) * sx) / 2;
  const offsetY = 18 + (height - bottom - 18 - (ymax - ymin) * sy) / 2;
  if (metricX) {
    context.fillStyle = "#54696a";
    context.fillText(`${number.format(ymax)} m`, 8, 22);
    context.fillText(`${number.format(ymin)} m`, 8, height - bottom);
    context.fillText(`${number.format((xmax-xmin)/1000)} km`, width - 85, height - 8);
  }
  for (const {lines, color, weight} of series) {
    context.strokeStyle = color;
    context.lineWidth = weight;
    context.lineJoin = "round";
    context.lineCap = "round";
    for (const line of lines) {
      context.beginPath();
      let active = false;
      for (const [x, y] of line) {
        if (!Number.isFinite(y)) { active = false; continue; }
        const px = offsetX + (x - xmin) * sx;
        const py = offsetY + (invertY ? ymax - y : y - ymin) * sy;
        if (active) context.lineTo(px, py); else context.moveTo(px, py);
        active = true;
      }
      context.stroke();
    }
  }
}

function render() {
  const list = get("summary");
  list.replaceChildren();
  const series = [];
  for (const [id, [label, color]] of Object.entries(names)) {
    const value = result?.[id];
    if (!result) break;
    const row = document.createElement("div");
    const title = document.createElement("span");
    const swatch = document.createElement("i");
    swatch.style.background = color;
    title.append(swatch, label);
    const metrics = document.createElement("span");
    metrics.textContent = value ? `${number.format(value.length_m / 1000)} km · ${value.travel_time_s == null ? "thiếu ETA" : number.format(value.travel_time_s / 60) + " phút (ước tính)"}` : "Chưa có tuyến";
    if (value?.closed_segments?.length) {
      metrics.append(" · ", `${value.closed_segments.length} đoạn bị đóng trong kịch bản`);
    }
    row.append(title, metrics);
    list.append(row);
    if (value) series.push({lines: value.geometry.coordinates, color, weight: id === "risk_aware" ? 4 : 2.5});
  }
  plot(get("map"), series, {aspect:true});
  const terrain = result?.risk_aware?.terrain;
  plot(get("elevation"), [{lines:[terrain?.profile_samples || []], color:"#198062", weight:2}], {metricX:true});
  get("terrain").textContent = terrain ? [
    terrain.dem_coverage_fraction == null ? "" : `Phủ DEM ${number.format(terrain.dem_coverage_fraction * 100)}%`,
    terrain.mountain_fraction_of_covered == null ? "" : `Qua vùng núi ${number.format(terrain.mountain_fraction_of_covered * 100)}% phần đã phân loại`,
  ].filter(Boolean).join(" · ") : "";
  get("mountain-source").hidden = terrain?.mountain_fraction_of_covered == null;
  const access = get("access");
  access.replaceChildren();
  for (const value of (result?.accessibility || [])) {
    const li = document.createElement("li");
    li.textContent = `${groups[value.destination_group] || value.destination_group} · ${statuses[value.access_status] || value.access_status}`;
    access.append(li);
  }
}

async function loadPoints() {
  const token = ++revision;
  const scenario = get("scenario").value;
  get("compare").disabled = true;
  get("origin").replaceChildren();
  get("destination").replaceChildren();
  result = null;
  render();
  if (!scenario) return;
  try {
    const points = await request(`/api/v1/routing/points?scenario_id=${encodeURIComponent(scenario)}`);
    if (token !== revision) return;
    for (const point of points) {
      get("origin").add(new Option(point.name, point.access_point_id));
      if (point.point_type === "facility") {
        get("destination").add(new Option(point.name, point.access_point_id));
      }
    }
    get("compare").disabled = !get("destination").options.length || !get("origin").options.length;
    get("status").textContent = get("compare").disabled ? "Kịch bản chưa có đủ điểm nối vào mạng đường." : "";
  } catch (error) {
    if (token === revision) get("status").textContent = error.message;
  }
}

get("scenario").addEventListener("change", loadPoints);
get("route").addEventListener("submit", async (event) => {
  event.preventDefault();
  const token = ++revision;
  get("compare").disabled = true;
  get("status").textContent = "Đang tính tuyến…";
  try {
    const data = await request("/api/v1/routing/compare", {
      scenario_id: get("scenario").value, origin: get("origin").value, destination: get("destination").value,
    });
    if (token !== revision) return;
    result = data;
    const unknown = data.risk_aware?.unknown_passability_length_m;
    get("status").textContent = data.risk_aware
      ? `Kịch bản lúc ${new Date(data.target).toLocaleString("vi-VN", {timeZone:"Asia/Ho_Chi_Minh"})}` +
        (unknown > 0 ? ` · ${number.format(unknown / 1000)} km chưa xác nhận khả năng đi qua` : "")
      : data.status === "UNKNOWN_SCOPE"
        ? "Chưa xác định được tuyến. Điểm đi có đường tới rìa phạm vi graph."
        : "Không tìm được tuyến trong phạm vi graph và kịch bản đã chọn.";
    render();
  } catch (error) {
    if (token === revision) get("status").textContent = error.message;
  } finally {
    if (token === revision) get("compare").disabled = false;
  }
});
window.addEventListener("resize", render);
render();
request("/api/v1/routing/scenarios").then((scenarios) => {
  for (const row of scenarios) {
    get("scenario").add(new Option(new Date(row.published_at).toLocaleString("vi-VN"), row.scenario_id));
  }
  if (scenarios.length) return loadPoints();
  get("status").textContent = "Chưa có kịch bản định tuyến đã công bố.";
}).catch((error) => { get("status").textContent = error.message; });
