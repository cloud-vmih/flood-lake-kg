import { test, expect, type Page } from "@playwright/test";

const release_id = "route-history";
const times = ["2025-07-26T19:00:00Z", "2025-07-26T20:00:00Z"];
const basin_id = "4120068000";
const url = "?release=" + release_id + "&target=" + encodeURIComponent(times[0]);

async function choosePoint(page: Page, side: "đi" | "đến", name: string) {
  await page.getByRole("button", { name: `Chọn điểm ${side} trên bản đồ` }).click();
  await page.getByRole("button", { name: `Chọn trên bản đồ ${name}`, exact: true }).click();
}

test.beforeEach(async ({ page }) => {
  await page.route("**/geography/route-candidates.json", (route) => route.fulfill({ json: { candidates: [] } }));
  await page.route("**/api/v1/impact/releases/" + release_id, (route) =>
    route.fulfill({
      json: {
        status: "PUBLISHED",
        release: {
          release_id,
          target_times: times,
          scope_id: "basins-2c75c47118ca1bb22cf92dbd",
          run_mode: "retrospective",
          product_view: "CURRENT",
          published_at: times[1],
          basin_version: "v1",
        },
      },
    }),
  );
  await page.route("**/api/v1/map/layers/basins?*", (route) =>
    route.fulfill({
      json: {
        release_id,
        target_time: new URL(route.request().url()).searchParams.get("target_time"),
        status: "PUBLISHED",
        type: "FeatureCollection",
        features: [
          {
            type: "Feature",
            id: basin_id,
            properties: { basin_id, priority_level: "PRIORITY_REVIEW", data_status: "OK" },
            geometry: {
              type: "Polygon",
              coordinates: [
                [
                  [104, 21],
                  [104, 22],
                  [105, 21],
                  [104, 21],
                ],
              ],
            },
          },
        ],
      },
    }),
  );
});

test("recalculates a submitted pair at the next hour with the selected policy", async ({ page }) => {
  await page.route("**/api/v1/routing/release-points?*", (route) =>
    route.fulfill({
      json: {
        release_id,
        target_time: new URL(route.request().url()).searchParams.get("target_time"),
        points: [
          { access_point_id: "a", name: "Bản A", point_type: "settlement", coordinates: [104.1, 21.1] },
          {
            access_point_id: "b",
            name: "Trạm B",
            point_type: "facility",
            is_simulation_destination: true,
            coordinates: [104.2, 21.2],
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/routing/release-compare", (route) => {
    const params = route.request().postDataJSON();
    expect(params).toMatchObject({ origin: "a", destination: "b", policy_mode: "strict", lookahead_hours: 1 });
    return route.fulfill({
      json: {
        ...params,
        status: "OK",
        routing_basis: "experimental",
        alternative: null,
        detour: null,
        risk_aware: {
          length_m: params.target_time === times[0] ? 810 : 970,
          travel_time_s: 120,
          ...(params.target_time === times[0] && {
            terrain: { max_uphill_grade_p95_pct: 12.4, steep_grade_threshold_pct: 8, steep_length_m: 180,
              grade_unknown_length_m: 200, dem_coverage_fraction: 0.75, mountain_coverage_fraction: 0.5,
              mountain_fraction_of_covered: 0.8 },
            surface: { length_m_by_surface: { asphalt: 405, dirt: 162 }, unknown_length_m: 243 },
          }),
          geometry: {
            type: "MultiLineString",
            coordinates: [
              [
                [104.1, 21.1],
                [104.2, 21.2],
              ],
            ],
          },
        },
      },
    });
  });
  await page.goto("/routing" + url);
  await choosePoint(page, "đi", "Bản A");
  await choosePoint(page, "đến", "Trạm B");
  await page.getByLabel("Cách chọn tuyến").selectOption("strict");
  await page.getByLabel("Kiểm tra các mốc tiếp theo").selectOption("1");
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/810 m/)).toBeVisible();
  const summary = page.getByRole("region", { name: "Tuyến chính", exact: true });
  await expect(summary).toContainText("12,4% cao nhất ước tính");
  await expect(summary).toContainText("180 m thuộc đoạn có dốc lên từ 8%");
  await expect(summary).toContainText("Nhựa 50% · Đất 20%");
  await expect(summary).toContainText("40% chiều dài tuyến");
  await expect(summary.getByText("Cao độ DEM phủ 75% tuyến.")).toBeHidden();
  await summary.getByText("Độ phủ và cách tính", { exact: true }).click();
  await expect(summary.getByText("Cao độ DEM phủ 75% tuyến.")).toBeVisible();
  await page.getByLabel("Giờ hồi cứu").selectOption(times[1]);
  await expect(page.getByText(/970 m/)).toBeVisible();
  await expect(summary.getByText("Chưa có dữ liệu", { exact: true })).toHaveCount(3);
  await expect(page.getByText(/810 m/)).toHaveCount(0);
  const visibility = page.getByRole("checkbox", { name: /Tuyến chính/ });
  await visibility.uncheck();
  await expect(visibility).not.toBeChecked();
  const pick = page
    .getByRole("region", { name: "Định tuyến theo mốc hiện tại" })
    .getByRole("button", { name: "Chọn điểm đi trên bản đồ" });
  await pick.click();
  await expect(pick).toHaveAttribute("aria-pressed", "true");
  await page.getByRole("button", { name: "Xóa điểm đi" }).click();
  await expect(pick).toHaveAttribute("aria-pressed", "false");
  await expect(page.getByText(/970 m/)).toHaveCount(0);
});

test("expanded graph filters related features and preserves the pinned evidence", async ({ page }) => {
  await page.route("**/api/v1/impact/basins/*/explain?*", (route) =>
    route.fulfill({
      json: {
        release_id,
        target_time: times[0],
        basin_id,
        impact: { population_estimate: 123 },
        roads: [],
        warnings: [],
        overlay: { type: "FeatureCollection", features: [] },
        graph: {
          status: "OK",
          graph_version: "kg-1234",
          rows: ["FacilityNode", "RiverReachNode"].map((kind, index) => ({
            root: { id: "root", key: basin_id },
            depth: 1,
            node: { id: kind, key: kind, kind, label: index ? "Suối B" : "Trạm A" },
            edges: [
              {
                id: "edge-" + index,
                source: kind,
                target: "root",
                label: index ? "INTERSECTS" : "LOCATED_IN",
                evidence_id: "proof-" + index,
              },
            ],
          })),
        },
      },
    }),
  );
  await page.goto("/impact" + url);
  await expect(page.locator(".map-host canvas")).toBeVisible();
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin_id);
  await expect(page.locator(".impact-graph canvas").first()).toBeVisible();
  await page.getByRole("button", { name: "Mở rộng đồ thị" }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.locator("canvas").first()).toBeVisible();
  await dialog.getByLabel("Loại đối tượng").selectOption("FacilityNode");
  await expect(dialog.getByText("Suối B")).toHaveCount(0);
  await dialog.getByRole("button", { name: /Trạm A/ }).click();
  await expect(dialog.getByText(/proof-0/)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(dialog).toHaveCount(0);
  await expect(page.getByText(/kg-1234/)).toBeVisible();
});

test("map pins coexist with existing places and report a failed road match", async ({ page }) => {
  await page.route("**/api/v1/routing/release-points?*", (route) =>
    route.fulfill({
      json: {
        release_id,
        target_time: times[0],
        points: [{ access_point_id: "a", name: "Bản A", point_type: "settlement", coordinates: [104.1, 21.1] }],
      },
    }),
  );
  await page.route("**/api/v1/routing/release-compare", (route) => {
    const params = route.request().postDataJSON();
    expect(params.destination).toMatchObject({ longitude: expect.any(Number), latitude: expect.any(Number) });
    return route.fulfill({
      json:
        typeof params.origin === "string"
          ? { ...params, status: "PIN_UNAVAILABLE", side: "destination", reason: "too_far", max_distance_m: 100 }
          : { ...params, status: "OK", pins: { origin: { coordinates: [104.4, 21.4], distance_m: 14 } } },
    });
  });
  await page.goto("/routing" + url);
  const panel = page.getByRole("region", { name: "Định tuyến theo mốc hiện tại" });
  await choosePoint(page, "đi", "Bản A");
  const map = page.locator(".maplibregl-canvas");
  await map.waitFor();
  await panel.getByRole("button", { name: "Chọn điểm đến trên bản đồ" }).click();
  await map.click({ position: { x: 175, y: 165 } });
  await panel.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(panel.getByRole("alert")).toContainText("chưa có ranh định tuyến để tìm điểm nối xa hơn");
  await panel.getByRole("button", { name: "Chọn điểm đi trên bản đồ" }).click();
  await map.click({ position: { x: 255, y: 192 } });
  await panel.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(panel.getByText(/A cách điểm nối 14 m theo đường thẳng/)).toBeVisible();
});

test("supplemental place is submitted as a simulation pin, never as a release ID", async ({ page }) => {
  await page.route("**/api/v1/routing/release-points?*", (route) =>
    route.fulfill({
      json: {
        release_id,
        target_time: times[0],
        points: [
          {
            access_point_id: "b",
            name: "Bệnh viện",
            point_type: "facility",
            coordinates: [104, 21],
            is_simulation_destination: true,
          },
        ],
      },
    }),
  );
  await page.route("**/geography/route-candidates.json", (route) =>
    route.fulfill({
      json: {
        candidates: [
          { id: "geonames/1", name: "Bản Thử", commune: "Xã Ngọc Chiến", longitude: 104.5, latitude: 21.5 },
        ],
      },
    }),
  );
  await page.route("**/api/v1/routing/release-compare", (route) => {
    const params = route.request().postDataJSON();
    expect(params.origin).toEqual({ longitude: 104.5, latitude: 21.5 });
    expect(params.destination).toEqual("b");
    return route.fulfill({ json: { ...params, status: "NO_VERIFIED_ROUTE", excluded_baseline_segments: [{
      road_edge_id: "test-road-01", direction: "forward",
      reasons: [{ target_time: times[0], code: "BASIN_WARNING", basin_ids: [basin_id] }],
    }] } });
  });
  await page.goto("/routing" + url);
  await choosePoint(page, "đến", "Bệnh viện");
  await choosePoint(page, "đi", "Bản Thử · Xã Ngọc Chiến");
  await page.getByLabel("Cách chọn tuyến").selectOption("strict");
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await page.getByText(/Lý do loại đoạn trên tuyến đối chứng/).click();
  await expect(page.getByText("Đoạn test-road-01 · Chiều thuận")).toBeVisible();
  await expect(page.getByText(/Giao lưu vực được gắn cờ.*4120068000/)).toBeVisible();
});

test("opens a road crossing and river without duplicating graph nodes", async ({ page }) => {
  const graphVersion = "kg-test";
  const road = { id: "road-A", key: "a", label: "Đường A", kind: "RoadEdgeNode" };
  const crossing = { id: "cross-A", key: "b", label: "Điểm giao B", kind: "CrossingNode" };
  const river = { id: "river-A", key: "c", label: "Sông C", kind: "RiverReachNode" };
  const downstream = { id: "river-D", key: "d", label: "Sông D", kind: "RiverReachNode" };
  const otherBasin = { id: "basin-Z", key: "4120068010", label: "Lưu vực 4120068010", kind: "BasinNode" };
  const edge = (id: string, label: string, source: string, target: string) => ({ id, label, source, target });
  await page.route("**/api/v1/impact/basins/*/explain?*", route =>
    route.fulfill({ json: {
      release_id, target_time: times[0], basin_id, impact: {}, roads: [], warnings: [],
      graph: { status: "OK", graph_version: graphVersion, rows: [
        { root: { id: "root", key: basin_id }, node: road, depth: 1, edges: [edge("a", "INTERSECTS", road.id, "root")] },
      ] },
      overlay: { type: "FeatureCollection", features: [] },
    } }));
  await page.route("**/api/v1/impact/graph/links?*", route => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get("release_id")).toBe(release_id);
    const key = query.get("node_id");
    const branch = key === road.id ? { root: road, node: crossing, depth: 1, edges: [edge("b", "ON_ROAD", crossing.id, road.id)] }
      : key === crossing.id ? { root: crossing, node: river, depth: 1, edges: [edge("c", "CROSSES", crossing.id, river.id)] }
      : key === river.id ? { root: river, node: downstream, depth: 1, edges: [edge("d", "RIVER_FLOWS_TO", river.id, downstream.id)] }
      : { root: downstream, node: otherBasin, depth: 1, edges: [edge("e", "INTERSECTS", downstream.id, otherBasin.id)] };
    return route.fulfill({ json: {
      release_id, target_time: times[0],
      graph: { status: "OK", graph_version: graphVersion, rows: [branch] },
    } });
  });
  await page.goto("/map" + url);
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin_id);
  await page.getByRole("button", { name: "Xem tác động và KG" }).click();
  await expect(page.locator(".map-panel .maplibregl-canvas")).toBeVisible();
  const legend = page.getByLabel("Chú giải bản đồ");
  await expect(legend).toContainText(/Ưu tiên rà soát\s*1/);
  await expect(page.locator(".impact-basin")).toContainText("Ưu tiên rà soát");
  const directory = page.locator(".graph-directory");
  await directory.getByRole("button", { name: "Xem điểm giao", exact: true }).click();
  await directory.getByRole("button", { name: "Xem đoạn sông", exact: true }).click();
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(1);
  await directory.locator("li").filter({ hasText: "Sông C" }).getByRole("button", { name: "Mở nhánh sông" }).click();
  await directory.locator("li").filter({ hasText: "Sông D" }).getByRole("button", { name: "Mở nhánh sông" }).click();
  await expect(directory.getByRole("button", { name: /Lưu vực 4120068010/ })).toHaveCount(1);
  await expect(directory).toContainText("6 nút · 5 quan hệ");
  const toggle = page.getByRole("checkbox", { name: "Liên kết KG" });
  await expect(toggle).toBeChecked();
  await toggle.uncheck();
  await expect(page.locator(".map-panel .maplibregl-canvas")).toBeVisible();
  await expect(legend).toContainText(/Ưu tiên rà soát\s*1/);
  await toggle.check();
  await page.getByRole("button", { name: "Mở rộng đồ thị" }).click();
  const dialog = page.getByRole("dialog", { name: "Đồ thị quan hệ" });
  await expect(dialog.locator("canvas").first()).toBeVisible();
  await expect(dialog).toContainText("6 nút · 5 quan hệ");
  await dialog.getByRole("button", { name: "Đóng", exact: true }).click();
  await expect(page.locator(".map-panel .maplibregl-canvas")).toBeVisible();
  await expect(directory.getByRole("button", { name: /Lưu vực 4120068010/ })).toHaveCount(1);
  await page.getByLabel("Loại quan hệ", { exact: true }).selectOption("ON_ROAD");
  await expect(directory.getByRole("button", { name: /Điểm giao B/ })).toHaveCount(1);
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(0);
  await page.getByLabel("Loại quan hệ", { exact: true }).selectOption("CROSSES");
  await expect(directory.getByRole("button", { name: /Điểm giao B/ })).toHaveCount(0);
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(1);
  await page.getByLabel("Loại quan hệ", { exact: true }).selectOption("");
  await directory.locator("li").filter({ hasText: "Đường A" })
    .getByRole("button", { name: "Thu gọn liên kết" }).click();
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(0);
  await directory.getByRole("button", { name: "Xem điểm giao", exact: true }).click();
  await expect(directory.getByRole("button", { name: /Điểm giao B/ })).toHaveCount(1);
});

test("risk map filters nearby KG nodes by type independently from the graph panel", async ({ page }) => {
  const root = { id: "root", key: basin_id };
  const roads = Array.from({ length: 10 }, (_, i) => ({ id: `road-${i}`, name: `Đường ${i}`, x: 104.1 + i / 50 }));
  await page.route("**/api/v1/impact/basins/*/explain?*", route => route.fulfill({ json: {
    release_id, target_time: times[0], basin_id, impact: {}, roads: [], warnings: [],
    graph: { status: "OK", graph_version: "graph-v1", rows: roads.map(road => ({
      root, depth: 1, node: { id: road.id, key: road.id, label: road.name, kind: road.id === "road-0" ? "RiverReachNode" : "RoadEdgeNode" },
      edges: [{ id: road.id, source: road.id, target: root.id, label: "INTERSECTS" }],
    })) },
    locations: { type: "FeatureCollection", features: roads.map(road => ({
      type: "Feature", properties: { node_id: road.id },
      geometry: { type: "LineString", coordinates: [[road.x, 21.15], [road.x, 21.2]] },
    })) },
    overlay: { type: "FeatureCollection", features: [] },
  } }));
  await page.goto("/impact" + url);
  await expect(page.locator(".map-host canvas")).toBeVisible();
  await page.getByLabel("Chọn lưu vực").selectOption(basin_id);
  const caption = page.locator(".map-caption");
  const directory = page.locator(".graph-directory");
  await expect(caption).toContainText("11 nút KG trên bản đồ");
  await expect(directory).toContainText("11 nút · 10 quan hệ");
  const filter = page.getByRole("combobox", { name: "Loại nút liên quan" });
  await filter.selectOption("RiverReachNode");
  await expect(caption).toContainText("2/11 nút KG trên bản đồ");
  await expect(directory).toContainText("11 nút · 10 quan hệ");
  await filter.selectOption("");
  await directory.getByRole("button", { name: /Đường 9/ }).click();
  await expect(caption).toContainText("Đường 9 · 11 nút KG trên bản đồ");
  await expect(directory).toContainText("11 nút · 10 quan hệ");
});

test("keeps KG filters while opening nodes and explains both directions", async ({ page }) => {
  const root = { id: "basin-root", key: basin_id, kind: "BasinNode" };
  const upstream = { id: "basin-up", key: "4120067990", kind: "BasinNode", label: "4120067990" };
  const downstream = { id: "basin-down", key: "4120068010", kind: "BasinNode", label: "4120068010" };
  const flow = { node_id: root.id, basin_id, upstream_count: 1, downstream_count: 1, edge_status: "internal" };
  const edges = [
    { id: "r1", source: upstream.id, target: root.id, label: "FLOWS_TO", evidence_id: "source-1" },
    { id: "r2", source: root.id, target: downstream.id, label: "FLOWS_TO", evidence_id: "source-2" },
  ];
  await page.route("**/api/v1/impact/basins/*/explain?*", route => route.fulfill({ json: {
    release_id, target_time: times[0], basin_id, impact: {}, roads: [], warnings: [],
    graph: { status: "OK", graph_version: "graph-v1", flow, rows: [
      { root, node: upstream, depth: 1, edges: [edges[0]] },
      { root, node: downstream, depth: 1, edges: [edges[1]] },
    ] },
    overlay: { type: "FeatureCollection", features: [] },
  } }));
  await page.route("**/api/v1/impact/graph/links?*", route => route.fulfill({ json: {
    release_id, target_time: times[0],
    graph: { status: "OK", graph_version: "graph-v1", rows: [], flow: {
      node_id: downstream.id, basin_id: downstream.key, upstream_count: 1, downstream_count: 0,
      source_downstream_id: "4120068020", edge_status: "exits_AOI", terminal_type: "non_terminal",
    } },
  } }));
  await page.goto("/impact" + url);
  await page.getByLabel("Chọn lưu vực").selectOption(basin_id);
  const directory = page.locator(".graph-directory");
  await expect(directory).toContainText("Từ thượng lưu");
  await expect(directory).toContainText("Về hạ lưu");
  const info = page.getByRole("region", { name: "Hướng dòng chảy trực tiếp" });
  await expect(info).toContainText("1 lưu vực nhận dòng chảy trực tiếp");
  const graphKind = page.getByLabel("Loại đối tượng", { exact: true });
  const relation = page.getByLabel("Loại quan hệ", { exact: true });
  await graphKind.selectOption("BasinNode");
  await relation.selectOption("FLOWS_TO");
  await directory.locator("li").filter({ hasText: downstream.key })
    .getByRole("button", { name: "Mở nhánh lưu vực" }).click();
  await expect(graphKind).toHaveValue("BasinNode");
  await expect(relation).toHaveValue("FLOWS_TO");
  await expect(info).toContainText("Dòng chảy ra ngoài phạm vi đồ thị");
  await expect(info).toContainText("4120068020");
});

test("an unavailable or empty KG keeps Gold totals and old links cannot replace another release", async ({ page }) => {
  const root = { id: "basin", key: basin_id };
  const road = { id: "road-A", key: "a", label: "Đường A", kind: "RoadEdgeNode" };
  const version = (target: string) => target === times[0] ? "graph-first" : "graph-second";
  const second = "route-history-next";
  const replay = "route-history-replay";
  const spatial_scope_id = "basins-2c75c47118ca1bb22cf92dbd";
  const run = { replay_run_id: replay, spatial_scope_id, event_revision: 1, flood_event_id: "event",
    timeline_start: times[0], timeline_end: "2025-07-26T21:00:00Z" };
  const slots = times.map((target_time, slot_index) => ({ slot_index, slot_time: target_time, data_status: "OK",
    release_refs: [{ target_time, product_view: "CURRENT", release_id: slot_index ? second : release_id }] }));
  await page.route("**/api/v1/replays?*", route => route.fulfill({ json: { runs: [run] } }));
  await page.route(`**/api/v1/replays/${replay}/slots`, route => route.fulfill({ json: { run, slots } }));
  await page.route(`**/api/v1/impact/releases/${second}`, route => route.fulfill({ json: { status: "PUBLISHED", release: {
    release_id: second, scope_id: spatial_scope_id, run_mode: "retrospective", product_view: "CURRENT",
    target_times: [times[1]], published_at: times[1], basin_version: "v1", graph_version: "graph-second",
  } } }));
  await page.route("**/api/v1/map/layers/basins?*", async route => {
    if (new URL(route.request().url()).searchParams.get("release_id") !== second) return route.fallback();
    return route.fulfill({ json: { release_id: second, target_time: times[1], status: "PUBLISHED", type: "FeatureCollection",
      features: [{ type: "Feature", id: basin_id, properties: { basin_id }, geometry: {
        type: "Polygon", coordinates: [[[104, 21], [104, 22], [105, 21], [104, 21]]],
      } }] } });
  });
  let linkRequests = 0;
  let finishOld: () => void = () => undefined;
  const oldResponse = new Promise<void>(resolve => { finishOld = resolve; });
  await page.route("**/api/v1/impact/basins/*/explain?*", route => {
    const query = new URL(route.request().url()).searchParams;
    const target_time = query.get("target_time")!;
    return route.fulfill({ json: {
      release_id: query.get("release_id"), target_time, basin_id, impact: { population_estimate: 123 }, roads: [], warnings: [],
      graph: { status: "OK", graph_version: version(target_time), rows: [
        { root, node: road, depth: 1, edges: [{ id: "e", source: road.id, target: root.id, label: "INTERSECTS" }] },
      ] },
      overlay: { type: "FeatureCollection", features: [] },
    } });
  });
  await page.route("**/api/v1/impact/graph/links?*", async route => {
    const query = new URL(route.request().url()).searchParams;
    const target_time = query.get("target_time")!;
    const count = ++linkRequests;
    expect(query.get("release_id")).toBe(count <= 3 ? release_id : second);
    if (count === 3) await oldResponse;
    await route.fulfill({ json: {
      release_id: query.get("release_id"), target_time,
      graph: {
        graph_version: version(target_time),
        status: count === 1 ? "UNAVAILABLE" : "OK",
        rows: count >= 3 ? [{
          root: road, depth: 1, edges: [],
          node: { id: "c", key: "c", kind: "CrossingNode", label: count === 3 ? "Điểm giao cũ" : "Điểm giao mới" },
        }] : [],
      },
    } }).catch((error) => { if (count !== 3) throw error; });
  });
  await page.goto("/impact?replay=" + replay);
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin_id);
  const directory = page.locator(".graph-directory");
  try {
    await directory.getByRole("button", { name: /Đường A/ }).click();
    const open = directory.getByRole("button", { name: "Xem điểm giao", exact: true });
    await open.click();
    await expect(directory.getByText("Chưa đọc được liên kết. Có thể thử lại.")).toBeVisible();
    await expect(page.getByRole("complementary", { name: "Tác động và đồ thị tri thức" })).toContainText("123");
    await open.click();
    await expect(directory.getByText("Không có liên kết trong phiên bản này.")).toBeVisible();
    await directory.getByRole("button", { name: "Thu gọn liên kết" }).click();
    await open.click();
    await expect.poll(() => linkRequests).toBe(3);
    await page.getByRole("button", { name: /Tới 03:00/ }).click();
    await expect(page.getByText("graph-second", { exact: true })).toBeVisible();
    await directory.getByRole("button", { name: /Đường A/ }).click();
    await open.click();
    await expect(directory.getByText("Điểm giao mới", { exact: true })).toBeVisible();
  } finally {
    finishOld();
  }
  await expect(directory.getByText("Điểm giao cũ", { exact: true })).toHaveCount(0);
});
