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
            properties: { basin_id, priority_level: "NOT_FLAGGED" },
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
  await page.getByLabel("Chính sách tuyến ứng viên").selectOption("strict");
  await page.getByLabel("Kiểm tra các mốc tiếp theo").selectOption("1");
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/810 m/)).toBeVisible();
  await page.getByLabel("Giờ hồi cứu").selectOption(times[1]);
  await expect(page.getByText(/970 m/)).toBeVisible();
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
  await expect(panel.getByRole("alert")).toContainText("trong 100 m");
  await panel.getByRole("button", { name: "Chọn điểm đi trên bản đồ" }).click();
  await map.click({ position: { x: 255, y: 192 } });
  await panel.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(panel.getByText(/A cách đường 14 m/)).toBeVisible();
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
    return route.fulfill({ json: { ...params, status: "NO_VERIFIED_ROUTE" } });
  });
  await page.goto("/routing" + url);
  await choosePoint(page, "đến", "Bệnh viện");
  await choosePoint(page, "đi", "Bản Thử · Xã Ngọc Chiến");
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/Chưa tìm thấy tuyến đủ dữ liệu/)).toBeVisible();
});

test("opens a road crossing and river without duplicating graph nodes", async ({ page }) => {
  const graphVersion = "kg-test";
  const road = { id: "road-A", key: "a", label: "Đường A", kind: "RoadEdgeNode" };
  const crossing = { id: "cross-A", key: "b", label: "Điểm giao B", kind: "CrossingNode" };
  const river = { id: "river-A", key: "c", label: "Sông C", kind: "RiverReachNode" };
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
    const fromRoad = query.get("node_kind") === "RoadEdgeNode";
    return route.fulfill({ json: {
      release_id, target_time: times[0],
      graph: { status: "OK", graph_version: graphVersion, rows: [
        fromRoad
          ? { root: road, node: crossing, depth: 1, edges: [edge("b", "ON_ROAD", crossing.id, road.id)] }
          : { root: crossing, node: river, depth: 1, edges: [edge("c", "CROSSES", crossing.id, river.id)] },
      ] },
    } });
  });
  await page.goto("/impact" + url);
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin_id);
  const directory = page.locator(".graph-directory");
  await directory.getByRole("button", { name: /Đường A/ }).click();
  await directory.getByRole("button", { name: "Xem liên kết" }).click();
  await directory.getByRole("button", { name: /Điểm giao B/ }).click();
  await directory.getByRole("button", { name: "Xem liên kết" }).click();
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(1);
  await directory.getByRole("button", { name: /Đường A/ }).click();
  await directory.getByRole("button", { name: "Thu gọn liên kết" }).click();
  await expect(directory.getByRole("button", { name: /Sông C/ })).toHaveCount(0);
  await directory.getByRole("button", { name: "Xem liên kết" }).click();
  await expect(directory.getByRole("button", { name: /Điểm giao B/ })).toHaveCount(1);
});

test("an unavailable or empty KG keeps Gold totals and old links cannot replace a newer hour", async ({ page }) => {
  const root = { id: "basin", key: basin_id };
  const road = { id: "road-A", key: "a", label: "Đường A", kind: "RoadEdgeNode" };
  const version = (target: string) => target === times[0] ? "graph-first" : "graph-second";
  const time = (url: string) => new URL(url).searchParams.get("target_time")!;
  let linkRequests = 0;
  let finishOld: () => void = () => undefined;
  const oldResponse = new Promise<void>(resolve => { finishOld = resolve; });
  await page.route("**/api/v1/impact/basins/*/explain?*", route => {
    const target_time = time(route.request().url());
    return route.fulfill({ json: {
      release_id, target_time, basin_id, impact: { population_estimate: 123 }, roads: [], warnings: [],
      graph: { status: "OK", graph_version: version(target_time), rows: [
        { root, node: road, depth: 1, edges: [{ id: "e", source: road.id, target: root.id, label: "INTERSECTS" }] },
      ] },
      overlay: { type: "FeatureCollection", features: [] },
    } });
  });
  await page.route("**/api/v1/impact/graph/links?*", async route => {
    const target_time = time(route.request().url());
    const count = ++linkRequests;
    if (count === 3) await oldResponse;
    await route.fulfill({ json: {
      release_id, target_time,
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
  await page.goto("/impact" + url);
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin_id);
  const directory = page.locator(".graph-directory");
  try {
    await directory.getByRole("button", { name: /Đường A/ }).click();
    const open = directory.getByRole("button", { name: "Xem liên kết" });
    await open.click();
    await expect(directory.getByText("Chưa đọc được liên kết. Có thể thử lại.")).toBeVisible();
    await expect(page.getByRole("complementary", { name: "Tác động và đồ thị tri thức" })).toContainText("123");
    await open.click();
    await expect(directory.getByText("Không có liên kết trong phiên bản này.")).toBeVisible();
    await directory.getByRole("button", { name: "Thu gọn liên kết" }).click();
    await open.click();
    await expect.poll(() => linkRequests).toBe(3);
    await page.getByLabel("Giờ hồi cứu").selectOption(times[1]);
    await expect(page.getByText("graph-second", { exact: true })).toBeVisible();
    await directory.getByRole("button", { name: /Đường A/ }).click();
    await open.click();
    await expect(directory.getByText("Điểm giao mới", { exact: true })).toBeVisible();
  } finally {
    finishOld();
  }
  await expect(directory.getByText("Điểm giao cũ", { exact: true })).toHaveCount(0);
});
