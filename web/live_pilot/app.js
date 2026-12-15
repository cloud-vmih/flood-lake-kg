const get = (id) => document.getElementById(id);
const chart = get("chart");
const form = get("selection");
const labels = {
  PROVISIONAL: ["Còn hiệu lực", ""],
  NO_DATA: ["Chưa có dữ liệu", "Chưa có dự báo còn hiệu lực cho điểm này."],
  STALE: ["Đã hết hạn", "Bản dự báo đã hết hạn. Đang chờ bản cập nhật mới."],
  UNAVAILABLE: ["Mất kết nối", "Chưa đọc được dự báo. Hệ thống sẽ kết nối lại."],
  LOADING: ["Đang tải", "Đang tải dự báo…"],
};
const time = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit",
});
const date = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", dateStyle: "short", timeStyle: "short",
});
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });
const format = (value, unit = "") => Number.isFinite(value) ? number.format(value) + unit : "—";
let source;
let request;
let expiryTimer;
let generation = 0;
let rows = [];
let plot;
let pendingRender;

function draw() {
  const { width, height } = chart.getBoundingClientRect();
  const scale = window.devicePixelRatio || 1;
  chart.width = Math.round(width * scale);
  chart.height = Math.round(height * scale);
  const ctx = chart.getContext("2d");
  plot = null;
  if (!rows.length || !ctx || width < 100) return;
  ctx.scale(scale, scale);
  const left = 46, right = width - 17, top = 22, bottom = height - 32;
  const start = Date.parse(rows[0].valid_start);
  const end = Math.max(Date.parse(rows.at(-1).valid_start), start + 60000);
  const highest = Math.max(1, Math.ceil(Math.max(0, ...rows.map((r) => r.rain_rate_mm_h ?? 0))));
  const x = (stamp) => left + (stamp - start) / (end - start) * (right - left);
  const y = (value) => bottom - value / highest * (bottom - top);
  plot = { x, left, right };
  ctx.font = "12px system-ui";
  ctx.fillStyle = "#536971";
  ctx.strokeStyle = "#dce7ea";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  for (let step = 0; step <= 4; step++) {
    const value = highest * step / 4;
    ctx.beginPath();
    ctx.moveTo(left, y(value));
    ctx.lineTo(right, y(value));
    ctx.stroke();
    ctx.fillText(format(value), left - 8, y(value));
  }
  ctx.textAlign = "center";
  const minutes = Math.round((end - start) / 60000);
  const tickCount = Math.min(minutes + 1, width < 440 ? 3 : 5);
  for (let i = 0; i < tickCount; i++) {
    const stamp = start + Math.round(minutes * i / (tickCount - 1)) * 60000;
    ctx.fillText(time.format(stamp), x(stamp), bottom + 18);
  }
  ctx.fillStyle = "#087e74";
  const bar = Math.max(2, Math.min(14, (right - left) / ((end - start) / 60000 + 1) * .7));
  for (const row of rows) {
    const value = row.rain_rate_mm_h;
    if (!Number.isFinite(value)) continue;
    ctx.fillRect(x(Date.parse(row.valid_start)) - bar / 2, Math.min(y(value), bottom - 2),
      bar, Math.max(2, bottom - y(value)));
  }
  if (pendingRender) {
    const forecast = pendingRender;
    pendingRender = null;
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (rows !== forecast.rows || document.visibilityState !== "visible") return;
      performance.clearMarks("live-forecast-rendered");
      performance.mark("live-forecast-rendered", {
        detail: {
          provisional_id: forecast.provisional_id,
          response_to_render_ms: Date.now() - Date.parse(forecast.retrieved_at),
        },
      });
    }));
  }
}

function render(status, forecast = null) {
  clearTimeout(expiryTimer);
  const [label, description] = labels[status] ?? labels.UNAVAILABLE;
  get("state").textContent = label;
  get("state").dataset.value = status;
  get("empty").textContent = description;
  get("empty").hidden = Boolean(forecast);
  get("summary").hidden = !forecast;
  get("details").hidden = !forecast;
  get("tooltip").hidden = true;
  rows = forecast ? [...forecast.forecast].sort((a, b) => a.valid_start.localeCompare(b.valid_start)) : [];
  pendingRender = forecast ? {
    rows, provisional_id: forecast.provisional_id, retrieved_at: forecast.retrieved_at,
  } : null;
  const body = get("records");
  body.replaceChildren();
  if (forecast) {
    get("retrieved").textContent = date.format(new Date(forecast.retrieved_at));
    get("expires").textContent = date.format(new Date(forecast.expires_at));
    get("coverage").textContent = `${rows.filter((r) => Number.isFinite(r.rain_rate_mm_h)).length}/${rows.length}`;
    for (const row of rows) {
      const tr = body.insertRow();
      for (const text of [time.format(new Date(row.valid_start)), format(row.rain_rate_mm_h),
        format(row.rainfall_mm), format(row.precipitation_probability_pct, "%")]) {
        tr.insertCell().textContent = text;
      }
    }
    expiryTimer = setTimeout(() => render("STALE"), Math.max(0, Date.parse(forecast.expires_at) - Date.now()));
  }
  draw();
}

async function refresh(params, version) {
  if (version !== generation) return;
  request?.abort();
  const pending = new AbortController();
  request = pending;
  try {
    const response = await fetch(`/api/v1/live/provisional?${params}`, { signal: pending.signal });
    if (!response.ok) throw new Error("Forecast unavailable");
    const result = await response.json();
    if (version === generation && !pending.signal.aborted) {
      const expired = result.forecast && Date.parse(result.forecast.expires_at) <= Date.now();
      render(expired ? "STALE" : result.status, expired ? null : result.forecast);
    }
  } catch (error) {
    if (error.name !== "AbortError" && version === generation) render("UNAVAILABLE");
  }
}

function connect() {
  source?.close();
  request?.abort();
  const version = ++generation;
  render("LOADING");
  get("connection").textContent = "Đang kết nối";
  const params = new URLSearchParams(new FormData(form));
  for (const name of ["scope_id", "location_id"]) {
    const value = params.get(name).trim();
    form.elements.namedItem(name).value = value;
    if (!value) {
      form.reportValidity();
      render("NO_DATA");
      get("connection").textContent = "Chưa chọn điểm";
      return;
    }
    params.set(name, value);
  }
  const pageParams = new URLSearchParams(params);
  if (basin) pageParams.set("basin_id", basin);
  if (embedded) pageParams.set("embed", "1");
  history.replaceState(null, "", `?${pageParams}`);
  source = new EventSource(`/api/v1/live/events?${params}`);
  source.onopen = () => {
    if (version === generation) get("connection").textContent = "Đã kết nối Live";
  };
  source.onerror = () => {
    if (version === generation) get("connection").textContent = "Đang kết nối lại";
  };
  source.addEventListener("provisional.updated", () => refresh(params, version));
  source.addEventListener("provisional.status", (event) => {
    if (version !== generation) return;
    request?.abort();
    render(JSON.parse(event.data).status);
  });
  refresh(params, version);
}

form.addEventListener("submit", (event) => {
  event.preventDefault();
  connect();
});
const selection = new URLSearchParams(location.search);
const embedded = selection.get("embed") === "1";
const basin = selection.get("basin_id");
for (const name of ["scope_id", "location_id"]) {
  if (selection.get(name)) form.elements.namedItem(name).value = selection.get(name).slice(0, 128);
}
new ResizeObserver(draw).observe(chart);
chart.addEventListener("pointermove", (event) => {
  if (!plot || event.offsetX < plot.left || event.offsetX > plot.right) {
    get("tooltip").hidden = true;
    return;
  }
  const distance = (row) => Math.abs(plot.x(Date.parse(row.valid_start)) - event.offsetX);
  const row = rows.reduce((best, item) => distance(item) < distance(best) ? item : best);
  const tooltip = get("tooltip");
  tooltip.textContent = `${time.format(new Date(row.valid_start))} · ${format(row.rain_rate_mm_h, " mm/h")}`;
  tooltip.hidden = false;
});
chart.addEventListener("pointerleave", () => { get("tooltip").hidden = true; });
async function connectBasin() {
  form.hidden = true;
  try {
    const response = await fetch("/api/v1/live/points?" + new URLSearchParams({ basin_id: basin }));
    if (!response.ok) throw new Error("Monitoring points unavailable");
    const { points } = await response.json();
    if (!points.length) {
      render("NO_DATA");
      get("empty").textContent = "Lưu vực này chưa có điểm theo dõi.";
      get("connection").textContent = "Chưa có điểm";
      return;
    }
    const selector = get("basin-point");
    for (const point of points) {
      const option = document.createElement("option");
      option.value = point.location_id;
      option.textContent = point.location_id;
      selector.append(option);
    }
    if (points.some((point) => point.location_id === selection.get("location_id"))) {
      selector.value = selection.get("location_id");
    }
    const connectPoint = () => {
      const point = points[selector.selectedIndex];
      form.elements.namedItem("scope_id").value = point.scope_id;
      form.elements.namedItem("location_id").value = point.location_id;
      connect();
    };
    get("basin-point-control").hidden = false;
    selector.addEventListener("change", connectPoint);
    connectPoint();
  } catch {
    render("UNAVAILABLE");
    get("connection").textContent = "Chưa tải được điểm theo dõi";
  }
}

if (basin) connectBasin();
else connect();

async function sessionRequest(method = "GET", sessionId = "") {
  const token = get("operator-token").value;
  const suffix = sessionId ? "/" + encodeURIComponent(sessionId) : "";
  const response = await fetch("/api/v1/live/sessions" + suffix, {
    method, headers: { Authorization: "Bearer " + token },
  });
  if (!response.ok) throw new Error(response.status === 403 ? "Mã điều khiển không đúng." : "Không thao tác được phiên.");
  return response.status === 204 ? null : response.json();
}

async function showSessions() {
  const { sessions } = await sessionRequest();
  const list = get("session-list");
  list.replaceChildren();
  for (const session of sessions.filter((item) => item.status !== "CLOSED")) {
    const row = document.createElement("div");
    const caption = document.createElement("span");
    const stop = document.createElement("button");
    caption.textContent = session.status + " · đến " + date.format(new Date(session.expires_at));
    stop.textContent = "Dừng";
    stop.addEventListener("click", async () => {
      try {
        await sessionRequest("DELETE", session.session_id);
        await showSessions();
      } catch (error) {
        list.textContent = error.message;
      }
    });
    row.append(caption, stop);
    list.append(row);
  }
  if (!list.childElementCount) list.textContent = "Chưa có phiên mở.";
}

get("session-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = event.submitter;
  button.disabled = true;
  try {
    if (button.value === "start") await sessionRequest("POST");
    await showSessions();
  } catch (error) {
    get("session-list").textContent = error.message;
  } finally {
    button.disabled = false;
  }
});
if (!embedded) {
  fetch("/api/v1/live/session-controls")
    .then((response) => response.ok ? response.json() : null)
    .then((controls) => { get("session-controls").hidden = !controls?.enabled; })
    .catch(() => {});
}
