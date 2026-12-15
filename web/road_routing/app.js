const names = {
  shortest: ["Ngắn nhất · baseline", "#2470a0"], fastest: ["Nhanh nhất · baseline", "#c97818"], risk_aware: ["Xét nguy cơ", "#198062"],
  alternative: ["Ít đoạn dốc hơn theo DEM", "#7156a2"],
};
const alternativeReasons = {
  NO_DISTINCT_ALTERNATIVE: "Không tìm được tuyến khác trong kịch bản này.",
  NO_MEASURABLE_IMPROVEMENT: "Chưa có tuyến khác giảm đủ chiều dài trên cạnh dốc trong giới hạn thêm 15 phút.",
  INSUFFICIENT_TERRAIN_COVERAGE: "Độ phủ địa hình chưa đủ để so sánh chiều dài trên cạnh dốc.",
  ETA_UNAVAILABLE: "Thiếu thời gian di chuyển ước tính để so sánh tuyến.",
};
const reportStates = {
  OPEN: "Báo cáo mở đường",
  RESTRICTED: "Báo cáo hạn chế lưu thông",
  open_confirmed: "Báo cáo mở đường",
  restricted_confirmed: "Báo cáo hạn chế lưu thông",
  closed_confirmed: "Báo cáo đóng đường",
  closed_hypothetical: "Đóng đường theo giả định",
};
const groups = {healthcare: "Y tế", shelter: "Trú ẩn", evacuation_verified: "Sơ tán đã xác minh"};
const statuses = {
  unknown: "Chưa xác định", baseline_disconnected: "Graph ban đầu chưa nối",
  isolated_in_scenario: "Có thể cô lập trong kịch bản", detour: "Còn đường vòng", reachable: "Còn kết nối",
};
const get = (id) => document.getElementById(id);
const number = new Intl.NumberFormat("vi-VN", {maximumFractionDigits: 1});
const params = new URLSearchParams(window.location.search);
const release = params.has("release_id") || params.has("target_time") ? {
  release_id: params.get("release_id") || "",
  target_time: params.get("target_time") || "",
  vehicle_profile_id: params.get("vehicle_profile_id") || "car",
} : null;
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
    if (release && (id === "shortest" || id === "fastest")) continue;
    if (id === "alternative" && !value) continue;
    const row = document.createElement("div");
    const title = document.createElement("span");
    const swatch = document.createElement("i");
    swatch.style.background = color;
    const routeLabel = release && id === "risk_aware"
      ? (result.routing_basis === "experimental" ? "Tuyến mô phỏng" : "Tuyến đủ điều kiện")
      : label;
    title.append(swatch, routeLabel);
    const metrics = document.createElement("div");
    metrics.textContent = value ? `${number.format(value.length_m / 1000)} km · ${value.travel_time_s == null ? "thiếu ETA" : number.format(value.travel_time_s / 60) + " phút (ước tính)"}` : "Chưa có tuyến";
    if (value?.closed_segments?.length) {
      metrics.append(" · ", `${value.closed_segments.length} đoạn bị đóng trong kịch bản`);
    }
    if (id === "alternative") {
      const delta = value.delta_travel_time_s / 60;
      const timeChange = delta === 0 ? "cùng thời gian" :
        `${delta > 0 ? "thêm" : "bớt"} ${number.format(Math.abs(delta))} phút`;
      metrics.append(" · ", timeChange, ` · giảm ${number.format(value.steep_reduction_m)} m trên cạnh dốc`);
      if (value.unknown_passability_length_m > 0) {
        metrics.append(" · ", `${number.format(value.unknown_passability_length_m)} m chưa xác nhận khả năng đi qua`);
      }
    }
    if ((id === "risk_aware" || id === "alternative") && value?.terrain) {
      const terrain = value.terrain;
      const stats = [
        `${number.format(terrain.steep_length_m)} m trên cạnh dốc`,
        terrain.dem_coverage_fraction == null ? "" : `phủ DEM ${number.format(terrain.dem_coverage_fraction * 100)}%`,
        terrain.grade_unknown_length_m > 0 ? `${number.format(terrain.grade_unknown_length_m)} m chưa rõ độ dốc` : "",
      ].filter(Boolean);
      const detail = document.createElement("span");
      detail.className = "route-detail";
      detail.textContent = stats.join(" · ");
      metrics.append(detail);
    }
    if (value?.reported_segments?.length) {
      const details = document.createElement("details");
      const summary = document.createElement("summary");
      summary.textContent = `${value.reported_segments.length} đoạn có báo cáo hiện trường`;
      const reports = document.createElement("ul");
      for (const segment of value.reported_segments) {
        const item = document.createElement("li");
        item.textContent = `${reportStates[segment.state] || segment.state} · ${number.format(segment.length_m)} m · ${segment.edge_id}`;
        reports.append(item);
      }
      details.append(summary, reports);
      metrics.append(details);
    }
    row.append(title, metrics);
    list.append(row);
    if (value) series.push({lines: value.geometry.coordinates, color, weight: id === "risk_aware" ? 4 : 2.5});
  }
  get("alternative-status").textContent = alternativeReasons[result?.alternative_reason] || "";
  get("slope-definition").hidden = !result?.risk_aware?.terrain;
  plot(get("map"), series, {aspect:true});
  const terrain = result?.risk_aware?.terrain;
  plot(get("elevation"), [{lines:[terrain?.profile_samples || []], color:"#198062", weight:2}], {metricX:true});
  get("terrain").textContent = terrain ? [
    terrain.mountain_fraction_of_covered == null ? "Tỷ lệ qua vùng núi chưa xác định" :
      `Qua vùng núi ${number.format(terrain.mountain_fraction_of_covered * 100)}% phần đã phân loại`,
    terrain.mountain_unclassified_fraction == null ? "" :
      `${number.format(terrain.mountain_unclassified_fraction * 100)}% chiều dài chưa phân loại vùng núi`,
  ].filter(Boolean).join(" · ") : "";
  get("mountain-source").hidden = !terrain;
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
  if (!scenario && !release) return;
  try {
    const points = await request(release
      ? `/api/v1/routing/release-points?${new URLSearchParams(release)}`
      : `/api/v1/routing/points?scenario_id=${encodeURIComponent(scenario)}`);
    if (token !== revision) return;
    if (release && points.some((point) => point.is_simulation_destination)) {
      get("destination-label").textContent = "Điểm đích mô phỏng";
      get("elevation-title").textContent = "Cao độ dọc tuyến mô phỏng";
    }
    for (const point of points) {
      if (!release || point.point_type === "settlement") {
        get("origin").add(new Option(point.name, point.access_point_id));
      }
      if (point.point_type === "facility" && (!release || point.is_verified_evacuation_site)) {
        get("destination").add(new Option(point.name, point.access_point_id));
      } else if (release && point.is_simulation_destination) {
        get("destination").add(new Option(point.name + " · đích mô phỏng", point.access_point_id));
      }
    }
    if (release && get("destination").value === get("origin").value && get("destination").options.length > 1) {
      get("destination").selectedIndex = 1;
    }
    get("compare").disabled = !get("destination").options.length || !get("origin").options.length;
    get("status").textContent = get("compare").disabled
      ? "Chưa có đủ điểm đi và điểm đến nối vào mạng đường." : "";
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
    const context = release || {scenario_id: get("scenario").value};
    const path = release ? "/api/v1/routing/release-compare" : "/api/v1/routing/compare";
    const data = await request(path, {
      ...context, origin: get("origin").value, destination: get("destination").value,
    });
    if (token !== revision) return;
    result = data;
    const unknown = data.risk_aware?.unknown_passability_length_m;
    get("status").textContent = data.risk_aware
      ? `${release ? "Bản phát hành cho" : "Kịch bản lúc"} ${new Date(data.target_time || data.target).toLocaleString("vi-VN", {timeZone:"Asia/Ho_Chi_Minh"})}` +
        (data.routing_basis === "experimental" ? " · Mô phỏng theo ngưỡng thử nghiệm" : "") +
        (data.is_stale ? " · Bản phát hành đã quá hạn cập nhật" : "") +
        (unknown > 0 ? ` · ${number.format(unknown / 1000)} km chưa xác nhận khả năng đi qua` : "")
      : release
        ? (data.routing_basis === "experimental"
            ? "Chưa tìm được tuyến mô phỏng đủ dữ liệu cho thời điểm đã chọn."
            : "Chưa xác minh được tuyến cho bản phát hành và thời điểm đã chọn.")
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
if (release) {
  get("scenario").disabled = true;
  get("scenario-label").hidden = true;
  get("route").classList.add("release-route");
  get("destination-label").textContent = "Điểm sơ tán đã xác minh";
  get("access-section").hidden = true;
  get("elevation-title").textContent = "Cao độ dọc tuyến đủ điều kiện";
  loadPoints();
} else {
  request("/api/v1/routing/scenarios").then((scenarios) => {
    for (const row of scenarios) {
      get("scenario").add(new Option(new Date(row.published_at).toLocaleString("vi-VN"), row.scenario_id));
    }
    if (scenarios.length) return loadPoints();
    get("status").textContent = "Chưa có kịch bản định tuyến đã công bố.";
  }).catch((error) => { get("status").textContent = error.message; });
}
