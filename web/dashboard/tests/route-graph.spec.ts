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
