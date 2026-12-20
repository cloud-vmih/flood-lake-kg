import { test, expect } from "@playwright/test";

const target = "2025-07-26T19:00:00Z";
const scope = "basins-2c75c47118ca1bb22cf92dbd";
const basin = "4120068000";
test("GIS workspace fits laptop, keeps timeline accessible and opens a basin from search", async ({ page }, info) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const run = { replay_run_id: "gis", spatial_scope_id: scope, timeline_start: target };
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [run] } }));
  await page.route("**/api/v1/replays/gis/slots", (route) =>
    route.fulfill({
      json: {
        run,
        slots: [
          {
            slot_time: target,
            slot_index: 0,
            data_status: "OK",
            release_refs: [{ release_id: "gis1", target_time: target, product_view: "CURRENT" }],
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/impact/releases/gis1", (route) =>
    route.fulfill({
      json: {
        status: "PUBLISHED",
        release: {
          release_id: "gis1",
          scope_id: scope,
          run_mode: "retrospective",
          product_view: "CURRENT",
          target_times: [target],
          published_at: target,
          basin_version: "v1",
        },
      },
    }),
  );
  await page.route("**/api/v1/map/layers/basins?*", (route) =>
    route.fulfill({
      json: {
        type: "FeatureCollection",
        release_id: "gis1",
        target_time: target,
        status: "PUBLISHED",
        features: [
          {
            type: "Feature",
            properties: { basin_id: basin, priority_level: "MONITOR", data_status: "OK" },
            geometry: {
              type: "Polygon",
              coordinates: [
                [
                  [103.5, 21],
                  [104, 21],
                  [104, 21.5],
                  [103.5, 21.5],
                  [103.5, 21],
                ],
              ],
            },
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/impact/basins/*", (route) => route.fulfill({ status: 404 }));
  await page.goto("/");
  await expect(page.getByText(/1 lưu vực · Đánh giá/)).toBeVisible();
  await expect(page.locator(".map-stage")).toBeInViewport({ ratio: 0.98 });
  await expect(page.locator(".map-host canvas")).toBeVisible();
  await expect(page.getByRole("region", { name: "Timeline phát lại" })).toBeInViewport({ ratio: 0.98 });
  await expect(page.locator(".workspace-sidebar")).toBeInViewport({ ratio: 0.98 });
  await page.getByRole("button", { name: "Lớp bản đồ" }).click();
  const relief = page.getByRole("checkbox", { name: "Địa hình" });
  await expect(relief).toBeChecked();
  await relief.uncheck();
  await page.keyboard.press("Escape");
  const search = page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" });
  await search.fill("412006");
  await search.press("Enter");
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("heading", { name: "Lưu vực " + basin })).toBeVisible();
  const views = page.getByRole("group", { name: "Góc nhìn nghiệp vụ" });
  await views.getByRole("button", { name: "Điều phối di chuyển" }).click();
  await expect(page.getByRole("region", { name: "Định tuyến theo mốc hiện tại" })).toBeVisible();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("button", { name: /Tới 02:00/ })).toHaveAttribute("aria-pressed", "true");
  await views.getByRole("button", { name: "Theo dõi địa bàn" }).click();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("button", { name: /Tới 02:00/ })).toHaveAttribute("aria-pressed", "true");
  await search.fill("moc chau");
  await expect(page.getByRole("button", { name: /Mộc Châu/ }).first()).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Về toàn vùng" }).click();
  await page.getByRole("button", { name: "Phóng to bản đồ" }).click();
  await expect(views).toBeHidden();
  await page.keyboard.press("Escape");
  await expect(views).toBeVisible();
  await page.emulateMedia({ media: "print" });
  await expect(views).toBeHidden();
  await expect(page.getByRole("region", { name: "Bản đồ lưu vực" })).toBeVisible();
  await expect(page.getByRole("region", { name: "Timeline phát lại" })).toBeVisible();
  if (process.env.DASHBOARD_VERIFY_PDF)
    await page.pdf({ path: info.outputPath("gis-a4.pdf"), preferCSSPageSize: true, printBackground: true });
  await page.emulateMedia({ media: "screen" });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
});

test("event catalog filters by year, category and replay without fabricating a time", async ({ page }) => {
  const records = ["flash_flood", "inundation"].map((event_type, i) => ({
    flood_event_id: "e" + i,
    event_type,
    start_time: 2024 + i + "-07-26T17:00:00Z",
    time_precision: "day",
    replay_runs: i ? ["replay"] : [],
    basins: 1,
  }));
  await page.route("**/api/v1/events?*", (route) => route.fulfill({ json: { events: records } }));
  await page.route("**/api/v1/events/e*", (route) =>
    route.fulfill({
      json: {
        event: records.find((row) => route.request().url().includes(row.flood_event_id)),
        evidence: [],
        basins: [],
      },
    }),
  );
  await page.goto("/events");
  await page.getByLabel("Có bản phát lại").check();
  await expect(page.locator(".event-list li")).toHaveCount(1);
  await expect(page.locator(".event-list")).not.toContainText("00:00");
  await expect(page.getByText("Mở phát lại trận này")).toBeVisible();
  await page.getByLabel("Năm xảy ra").selectOption("2024");
  await expect(page.locator(".event-list li")).toHaveCount(0);
  await expect(page.getByText("Mở phát lại trận này")).toHaveCount(0);
});

test("Live map separates missing values, zero, reference terrain and facility groups", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/v1/impact/releases/latest?*", (r) =>
    r.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid/events?*", (r) =>
    r.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" }),
  );
  await page.route("**/api/v1/live/grid?*", (r) => r.fulfill({ json: { sources: [], basin_ids: [basin] } }));
  await page.route("**/api/v1/map/layers/basins/base?*", (r) =>
    r.fulfill({
      json: {
        type: "FeatureCollection",
        basin_version: "v1",
        scope_id: scope,
        features: [
          {
            type: "Feature",
            properties: { basin_id: basin },
            geometry: {
              type: "Polygon",
              coordinates: [
                [
                  [103.5, 21],
                  [104, 21],
                  [104, 21.5],
                  [103.5, 21.5],
                  [103.5, 21],
                ],
              ],
            },
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/live/grid/map?*", (r) =>
    r.fulfill({
      json: r.request().url().includes("source=rain")
        ? { basin_version: "v1", source: "pdir_now", status: "SILVER", window_end: target, values: { [basin]: 0 } }
        : { values: {} },
    }),
  );
  await page.route("**/api/v1/map/layers/facilities?*", (r) =>
    r.fulfill({
      json: {
        type: "FeatureCollection",
        basin_version: "v1",
        features: [
          {
            type: "Feature",
            geometry: { type: "Point", coordinates: [103.75, 21.25] },
            properties: { name: "Trạm y tế A", category: "healthcare", basins: [basin], center: [103.75, 21.25] },
          },
        ],
      },
    }),
  );
  await page.goto("/?mode=live");
  const tab = (name: string) => page.locator(".theme-tabs").getByRole("button", { name, exact: true }).click();
  await tab("Lượng mưa");
  await expect(page.locator(".map-caption")).toContainText("1/1 lưu vực");
  await expect(page.locator(".legend")).toContainText("Mưa tích lũy · 0");
  await tab("Runoff");
  await expect(page.locator(".map-caption")).toContainText("Không có số liệu");
  await tab("Lớp phủ");
  await expect(page.locator(".legend")).toContainText("Canh tác");
  await tab("Độ cao");
  await expect(page.locator(".map-caption")).toContainText("Copernicus");
  await tab("Công trình");
  const group = page.locator(".asset-filter").getByRole("button", { name: /Y tế/ });
  await expect(group).toHaveAttribute("aria-pressed", "true");
  await group.click();
  await expect(group).toHaveAttribute("aria-pressed", "false");
  await group.click();
  await page.getByRole("searchbox").fill("tram y te");
  await expect(page.getByRole("button", { name: "Trạm y tế A" })).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Phóng to bản đồ" }).click();
  await expect(page.locator(".map-panel")).toBeInViewport({ ratio: 0.98 });
  await page.keyboard.press("Escape");
  await expect(page.getByRole("button", { name: "Phóng to bản đồ" })).toBeVisible();
  expect(errors).toEqual([]);
});
