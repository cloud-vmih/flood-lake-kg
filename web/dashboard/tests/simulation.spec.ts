import { test, expect, type Page } from "@playwright/test";

const label = "MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH";
const start = "2026-12-18T01:00:00Z";
const simulation_id = "sim-demo";
const target = { simulation_id, release_id: "rel-demo", target_time: start };
const signal = { value_mm: 5, threshold_mm: 1, exceeds: true };
const row = {
  rainfall: { 1: signal, 3: signal, 6: signal }, cn_ii: 75,
  excess: { value_mm: 0, threshold_mm: 0.1, exceeds: false },
  rainfall_excess_policy: { priority_level: "MONITOR", policy_data_status: "OK" },
  upstream: [{ basin_id: "12", window_hours: 3, window_end: start, ...signal }],
};
const frame = {
  simulation_id, sequence: 1, revision: "v1", graph_version: "g", target_time: start,
  basins: { 11: row, 12: { ...row, upstream: [] } },
};
const ready = {
  simulation_id, source: "synthetic", status: "ready", sequence: 0, hours: 10, start,
  basin_version: "b", frame: null, impacts: {}, cn_ii: { 11: 75, 12: 78 },
  thresholds: { rain_1h_mm: 0.5, rain_3h_mm: 1, rain_6h_mm: 2, excess_3h_mm: 0.1, initial_abstraction_ratio: 0.2 },
};
const saved = {
  ...ready, status: "paused", sequence: 1, frame,
  impacts: { 1: { status: "published", release_id: target.release_id, revision: "v1" } },
};

async function setup(page: Page, gold = true) {
  await page.route("**/api/v1/simulations/capabilities", route =>
    route.fulfill({ json: { enabled: true, gold_enabled: gold } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    scope_id: new URL(route.request().url()).searchParams.get("scope_id"), basin_version: "b",
    type: "FeatureCollection", features: [103, 104].map((x, i) => ({
      type: "Feature", properties: { basin_id: String(11 + i) },
      geometry: { type: "Polygon", coordinates: [[[x, 21], [x, 22], [x+1, 22], [x+1, 21], [x, 21]]] },
    })),
  } }));
  await page.addInitScript(() => {
    window.EventSource = class extends EventTarget {
      constructor(public url: string) {
        super();
        window.addEventListener("refresh-sim", () => this.dispatchEvent(new Event("open")));
      }
      close() { document.body.dataset.closed = this.url; }
    } as unknown as typeof EventSource;
  });
}

test("a mode URL alone cannot enable simulation", async ({ page }) => {
  await page.route("**/api/v1/simulations/capabilities", route => route.fulfill({ status: 404 }));
  await page.goto("/?mode=simulation");
  await expect(page.getByRole("button", { name: "Trực tiếp" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Mô phỏng", exact: true })).toHaveCount(0);
});

test("recovers the simulation link when the API starts after the dashboard", async ({ page }) => {
  await setup(page);
  let available = false;
  await page.route("**/api/v1/simulations/capabilities", route => available
    ? route.fallback() : route.fulfill({ json: { enabled: false, gold_enabled: false } }));
  await page.goto("/?mode=simulation");
  const simulation = page.getByRole("button", { name: "Mô phỏng", exact: true });
  await expect(simulation).toHaveCount(0);
  available = true;
  await expect(simulation).toHaveAttribute("aria-pressed", "true", {timeout: 8500});
  await expect(page.getByLabel("Mã điều khiển")).toBeVisible();
});

test("creates a dry scenario with local times and separate hourly arrays, then steps without Gold", async ({ page }) => {
  await setup(page, false);
  const requests: object[] = [];
  let status: object = ready;
  await page.route("**/api/v1/simulations", route => {
    requests.push(route.request().postDataJSON(), route.request().headers().authorization);
    return route.fulfill({ status: 201, json: ready });
  });
  await page.route("**/api/v1/simulations/sim-demo", route => {
    expect(route.request().headers().authorization).toBeUndefined();
    return route.fulfill({ json: status });
  });
  await page.route("**/api/v1/simulations/sim-demo/commands", route => {
    requests.push(route.request().postDataJSON(), route.request().headers().authorization);
    status = { ...saved, impacts: {} };
    return route.fulfill({ json: status });
  });
  await page.goto("/?mode=simulation");
  await expect(page.getByRole("button", { name: "Mô phỏng", exact: true })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByLabel("Giờ kết thúc đầu tiên")).toBeVisible();
  await expect(page.getByLabel("Chọn lưu vực").getByRole("option", { name: "11", exact: true })).toHaveCount(1);
  await page.getByLabel("Giờ kết thúc đầu tiên").fill("2026-12-18T08:00");
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await page.getByLabel("Mưa giờ 1 (mm)", { exact: true }).fill("5");
  await page.getByLabel("Chọn lưu vực").selectOption("12");
  await page.getByLabel("Mưa giờ 1 (mm)", { exact: true }).fill("8");
  await page.getByLabel("Mã điều khiển").fill("test-operator");
  const create = page.getByRole("button", { name: "Tạo phiên" });
  await expect(create).toBeDisabled();
  await page.getByText(/Xác nhận nền khô/).click();
  await create.click();
  await expect(page.getByText(/CN II.*78/).first()).toBeVisible();
  await page.getByRole("button", { name: "Bước 1 giờ" }).click();
  await expect(page.getByRole("button", { name: "Tính tác động", exact: true })).toBeDisabled();
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await expect(page.getByText(/12 · 5 mm/)).toBeVisible();
  expect(requests).toEqual([
    expect.objectContaining({
      source: "synthetic", start: "2026-12-18T01:00:00.000Z", dry_background: true,
      rainfall_mm: { 11: [5,5,30,0,0,0,0,0,0,0], 12: [8,0,0,35,0,0,0,0,0,0] },
      seconds_per_hour: 10, hours: 10, impact_steps: [], request_id: expect.any(String),
    }), "Bearer test-operator", expect.objectContaining({ command: "step", request_id: expect.any(String) }),
    "Bearer test-operator",
  ]);
  await page.getByRole("button", { name: "Trực tiếp" }).click();
  await expect(page.getByText(label)).toHaveCount(0);
  await expect(page.locator("body")).toHaveAttribute("data-closed", "/api/v1/simulations/sim-demo/events");
});

test("opens saved impact and routing only for this release and drops them on reconnect to a revised frame", async ({ page }) => {
  await setup(page);
  let status = saved;
  await page.route("**/api/v1/simulations/sim-demo", route => route.fulfill({ json: status }));
  await page.route("**/api/v1/impact/basins/11/explain?*", route => {
    expect(route.request().headers()["x-simulation-id"]).toBe(simulation_id);
    const query = Object.fromEntries(new URL(route.request().url()).searchParams);
    expect(query).toMatchObject({ release_id: target.release_id, target_time: start });
    expect(query).not.toHaveProperty("simulation_id");
    return route.fulfill({ json: {
      ...target, basin_id: "11", impact: { facility_count: 31 }, graph: { status: "OK", graph_version: "g", rows: [{
        root: { id: "root", key: "11" }, depth: 1,
        node: { id: "f", key: "f", kind: "FacilityNode", label: "Trạm B" },
        edges: [{ id: "edge", source: "f", target: "root", label: "LOCATED_IN", evidence_id: "proof" }],
      }] },
      overlay: { type: "FeatureCollection", features: [] }, warnings: [], roads: [],
    } });
  });
  await page.route("**/api/v1/routing/release-points?*", route => {
    expect(route.request().headers()["x-simulation-id"]).toBe(simulation_id);
    return route.fulfill({ json: { ...target, points: [
      { access_point_id: "a", name: "Bản A", point_type: "settlement", coordinates: [103.5, 21.5] },
      { access_point_id: "b", name: "Trạm B", point_type: "facility", coordinates: [104.5, 21.5], is_simulation_destination: true },
    ] } });
  });
  await page.route("**/api/v1/impact/route-graph?*", route => {
    expect(route.request().headers()["x-simulation-id"]).toBe(simulation_id);
    return route.fulfill({ json: { ...target, graph: { status: "OK", graph_version: "g", rows: [] } } });
  });
  await page.route("**/api/v1/routing/release-compare", route => {
    expect(route.request().headers()["x-simulation-id"]).toBe(simulation_id);
    expect(route.request().postDataJSON()).toEqual({ release_id: "rel-demo", target_time: start, origin: "a", destination: "b" });
    return route.fulfill({ json: {
      ...target, origin: "a", destination: "b", graph_version: "g", status: "OK",
      risk_aware: { ordered_edge_refs: [{ edge_id: "e" }], length_m: 820, travel_time_s: 120, geometry: { type: "MultiLineString", coordinates: [[[103.5,21.5],[104.5,21.5]]] } },
    } });
  });
  await page.goto("/?mode=simulation");
  await page.getByLabel("Mã phiên đã lưu").fill(simulation_id);
  await page.getByRole("button", { name: "Mở phiên" }).click();
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await page.getByRole("button", { name: "Tác động và KG" }).click();
  await expect(page.getByText("31", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Mở rộng đồ thị" }).click();
  await expect(page.getByRole("dialog")).toContainText(label);
  await expect(page.getByRole("dialog")).toContainText("Mưa tự tạo");
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Định tuyến" }).click();
  for (const [side, name] of [["đi", "Bản A"], ["đến", "Trạm B"]]) {
    await page.getByRole("button", { name: "Chọn điểm " + side + " trên bản đồ" }).click();
    await page.getByRole("button", { name: "Chọn trên bản đồ " + name }).click();
  }
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/820 m/)).toBeVisible();
  await page.getByText("Đồ thị tuyến chính và lưu vực").click();
  await expect(page.getByText(/Chưa tìm thấy quan hệ giao lưu vực/)).toBeVisible();
  status = { ...saved, frame: { ...frame, revision: "v2" } };
  await page.evaluate(() => window.dispatchEvent(new Event("refresh-sim")));
  await expect(page.getByText(/820 m/)).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Định tuyến" })).toBeDisabled();
  await expect(page.getByText(/đã cũ/)).toBeVisible();
});

test("PDIR keeps observations untouched and a stopped session cannot request impact", async ({ page }) => {
  await setup(page);
  const stopped = { ...saved, status: "stopped", source: "pdir_copy", impacts: {} };
  await page.route("**/api/v1/simulations/sim-demo", route => route.fulfill({ json: stopped }));
  await page.route("**/api/v1/simulations", route => {
    expect(route.request().postDataJSON()).toMatchObject({
      source: "pdir_copy", rainfall_mm: {}, dry_background: false, impact_steps: [3],
    });
    return route.fulfill({ json: stopped });
  });
  await page.goto("/?mode=simulation");
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await page.getByLabel("Nguồn mưa").selectOption("pdir_copy");
  await page.getByLabel("Mã điều khiển").fill("operator");
  await page.getByRole("button", { name: "Tạo phiên" }).click();
  await expect(page.getByText(/Đã dừng/)).toBeVisible();
  await expect(page.getByRole("button", { name: "Tính tác động" })).toBeDisabled();
});

test("shows provisional exposure for this revision until Gold publishes", async ({ page }) => {
  await setup(page);
  const revision = "a".repeat(64);
  const preview = { ...frame, revision, status: "PROVISIONAL", basins: {
    11: { impact_status: "POTENTIAL_EXPOSURE", facility_count: 17, crossing_count: null,
      population_estimate: 1200, road_length_m: 2000, coverage_summary: { facility: "partial" } },
    12: { impact_status: "NOT_FLAGGED", coverage_summary: {} },
  } };
  let status: object = { ...saved, frame: { ...frame, revision, preview },
    impacts: { 1: { status: "assessing", revision } } };
  await page.route("**/api/v1/simulations/sim-demo", route => route.fulfill({ json: status }));
  await page.route("**/api/v1/impact/basins/11/explain?*", route => route.fulfill({ json: {
    ...target, basin_id: "11", impact: { facility_count: 31 }, graph: { status: "OK", graph_version: "g", rows: [] },
    overlay: { type: "FeatureCollection", features: [] }, warnings: [], roads: [],
  } }));
  await page.route("**/api/v1/simulations/sim-demo/previews/1/*", route => {
    const { action, origin, destination, node_kind, node_id, target_time } = route.request().postDataJSON();
    const signature = { simulation_id, preview_id: "preview-1-" + revision, result_stage: "PROVISIONAL",
      target_time: start, graph_version: "g" };
    const graph = { status: "OK", graph_version: "g", rows: [] };
    const root = { id: "basin11", kind: "BasinNode", key: "11" };
    const road = { id: "road11", kind: "RoadEdgeNode", key: "r-road-11", label: "Đường thử A" };
    const crossing = { id: "crossing11", kind: "CrossingNode", key: "x11", label: "Điểm giao thử B" };
    const river = { id: "river11", kind: "RiverReachNode", key: "h11", label: "Đoạn sông thử C" };
    if (action === "graph-links") {
      expect(target_time).toBe(start);
      expect(route.request().headers()["x-simulation-id"]).toBe(simulation_id);
      const fromRoad = node_kind === "RoadEdgeNode";
      expect(node_id).toBe(fromRoad ? road.id : crossing.id);
      return route.fulfill({ json: { ...signature, graph: { ...graph, rows: [{
        root: fromRoad ? road : crossing, depth: 1, node: fromRoad ? crossing : river,
        edges: [fromRoad
          ? { id: "b", source: crossing.id, target: road.id, label: "ON_ROAD" }
          : { id: "c", source: crossing.id, target: river.id, label: "CROSSES" }],
      }] } } });
    }
    if (action === "explain") return route.fulfill({ json: {
      ...signature, basin_id:"11", impact: preview.basins[11],
      graph: { ...graph, rows: [{ root, node: road, depth: 1, edges: [
        { id: "a", source: road.id, target: root.id, label: "INTERSECTS" },
      ] }] },
      facilities: [{ id: "f", label: "Trạm xã A" }], warnings: [],
      roads: [{ road_edge_id: "r-road-11", highway_class:"primary", direction:"forward", hazard_flags:["AVOID_BY_POLICY"] }],
      overlay: { type:"FeatureCollection", features:[] },
    } });
    if (action === "points") return route.fulfill({ json: { ...signature, points: [
      {access_point_id:"from", point_type:"settlement", coordinates:[103.5,21.5], name:"Bản C"},
      {access_point_id:"to", point_type:"facility", coordinates:[104.5,21.5], name:"Trạm D", is_simulation_destination:true},
    ] } });
    return route.fulfill({ json: { ...signature, origin, destination, graph, status:"OK",
      risk_aware: {ordered_edge_refs:[{edge_id:"r"}], length_m: 730, travel_time_s: 60,
          geometry:{type:"MultiLineString",coordinates:[[[103.5,21.5],[104.5,21.5]]]}} } });
  });
  await page.goto("/?mode=simulation");
  await page.getByLabel("Mã phiên đã lưu").fill(simulation_id);
  await page.getByRole("button", { name: "Mở phiên" }).click();
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await page.getByRole("button", { name: "Tác động và KG" }).click();
  await expect(page.getByText("17", { exact: true })).toBeVisible();
  await expect(page.getByText("Chưa đủ dữ liệu", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Xem điểm giao", exact: true }).click();
  await page.getByRole("button", { name: "Xem đoạn sông", exact: true }).click();
  await expect(page.locator(".graph-directory").getByRole("button", { name: /Đoạn sông thử C/ })).toBeVisible();
  await page.getByText(/Danh sách công trình/).click();
  await expect(page.getByText("Trạm xã A", {exact:true})).toBeVisible();
  await page.getByText(/Đoạn đường tạm tính/).click();
  await expect(page.getByText(/primary/)).toBeVisible();
  await page.getByRole("button", { name: "Định tuyến" }).click();
  for (const [side, name] of [["đi", "Bản C"], ["đến", "Trạm D"]]) {
    await page.getByRole("button", { name: "Chọn điểm " + side + " trên bản đồ" }).click();
    await page.getByRole("button", { name: "Chọn trên bản đồ " + name }).click();
  }
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/730 m/)).toBeVisible();
  await page.getByRole("button", { name: "Tác động và KG" }).click();
  status = { ...saved, frame: { ...frame, revision }, impacts: {1: {...saved.impacts[1], revision}} };
  await page.evaluate(() => window.dispatchEvent(new Event("refresh-sim")));
  await expect(page.getByText("31", { exact: true })).toBeVisible();
  await expect(page.getByText("17", { exact: true })).toHaveCount(0);
  await expect(page.getByText("Đoạn sông thử C", { exact: true })).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Định tuyến" })).toBeEnabled();
});

test("impact and routing stay on the most recent ready hour while rain keeps playing", async ({ page }) => {
  await setup(page);
  const revision = "b".repeat(64);
  const first = { ...frame, revision, preview: { ...frame, revision, status: "PROVISIONAL",
    basins: { 11: {impact_status:"POTENTIAL_EXPOSURE", facility_count: 25, coverage_summary:{}},
      12: {impact_status:"NOT_FLAGGED", coverage_summary:{}} } } };
  let sequence = 2;
  await page.route("**/api/v1/simulations/sim-demo", route => route.fulfill({ json: {
    ...saved, status: "running", sequence, impact_steps: [1, 2],
    impacts: { 1: {status:"computing",revision,preview_ready:true}, 2: {status:"queued",revision:"v2"} },
    frame: {...frame, sequence, revision:"v" + sequence, target_time:new Date(Date.parse(start) + (sequence-1)*3600000).toISOString()},
  } }));
  await page.route("**/simulations/sim-demo/frames/1", route => route.fulfill({json:first}));
  await page.route("**/simulations/sim-demo/previews/1/*", route => route.fulfill({ json: {
    simulation_id, preview_id:"preview-1-"+revision, result_stage:"PROVISIONAL", target_time:start,
    graph_version:"g", points:[], basin_id:"11", graph:{status:"OK",graph_version:"g",rows:[]},
    impact:first.preview.basins[11], roads:[], warnings:[], overlay:{type:"FeatureCollection",features:[]},
  } }));
  await page.goto("/?mode=simulation");
  await page.getByLabel("Mã phiên đã lưu").fill(simulation_id);
  await page.getByRole("button", {name:"Mở phiên"}).click();
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  await expect(page.getByRole("button", {name:"Tác động và KG"})).toBeEnabled();
  await page.getByRole("button", {name:"Tác động và KG"}).click();
  await expect(page.getByLabel("Mốc mô phỏng")).toHaveValue("1");
  await expect(page.getByText("25", {exact:true})).toBeVisible();
  sequence = 3;
  await page.evaluate(() => window.dispatchEvent(new Event("refresh-sim")));
  await expect(page.getByText(/Đang phát · 3\/10/)).toBeVisible();
  await expect(page.getByText("25", {exact:true})).toBeVisible();
  await page.getByRole("button", {name:"Theo giờ đang phát", exact:true}).click();
  await expect(page.getByLabel("Mốc mô phỏng")).toHaveValue("0");
  await expect(page.getByText("25", {exact:true})).toHaveCount(0);
  await page.getByRole("button", {name:"Định tuyến",exact:true}).click();
  await expect(page.getByLabel("Mốc mô phỏng")).toHaveValue("1");
  await expect(page.getByText(/Tuyến tạm tính/)).toBeVisible();
});

test("can wait in the impact tab before the first result and keep it as playback advances", async ({ page }) => {
  await setup(page);
  let running = { ...saved, status: "running", impact_steps: [1], impacts: {
    1: { status: "queued", revision: frame.revision, release_id: "" },
  }};
  await page.route("**/api/v1/simulations/sim-demo", route => route.fulfill({json:running}));
  await page.route("**/simulations/sim-demo/frames/1", route => route.fulfill({json:frame}));
  await page.route("**/api/v1/impact/basins/11/explain?*", route => route.fulfill({ json: {
    ...target, basin_id: "11", impact: { facility_count: 31 }, graph: { status: "OK", graph_version: "g", rows: [] },
    overlay: { type: "FeatureCollection", features: [] }, warnings: [], roads: [],
  } }));
  await page.goto("/?mode=simulation");
  await page.getByLabel("Mã phiên đã lưu").fill(simulation_id);
  await page.getByRole("button", { name: "Mở phiên" }).click();
  await page.getByLabel("Chọn lưu vực").selectOption("11");
  const impact = page.getByRole("button", { name: "Tác động và KG" });
  await impact.click();
  await expect(impact).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByText(/Đang tính tác động mốc 1/)).toBeVisible();
  running = { ...running, sequence: 2, impacts: saved.impacts,
    frame: { ...frame, sequence: 2, target_time: "2026-12-18T02:00:00Z" } };
  await page.evaluate(() => window.dispatchEvent(new Event("refresh-sim")));
  await expect(page.getByText("31", { exact: true })).toBeVisible();
  await expect(page.getByLabel("Mốc mô phỏng")).toHaveValue("1");
});
