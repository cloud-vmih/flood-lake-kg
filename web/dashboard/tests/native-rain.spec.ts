import { expect, test } from "@playwright/test";

const scope = "basins-2c75c47118ca1bb22cf92dbd";
const end = "2025-07-26T20:00:00Z";
const bounds = [103.5, 21, 104, 21.5];

test("native Bronze rain stays pinned to the selected hour and requests map tiles", async ({ page }) => {
  const release = { release_id: "native-rain", scope_id: scope, run_mode: "retrospective",
    product_view: "CURRENT", target_times: [end], published_at: end, basin_version: "v1" };
  const geometry = { type: "FeatureCollection", release_id: "native-rain", target_time: end, status: "PUBLISHED",
    features: [{ type: "Feature", properties: { basin_id: "4120068000", priority_level: "MONITOR" },
      geometry: { type: "Polygon", coordinates: [[[103.5, 21], [104, 21], [104, 21.5], [103.5, 21.5], [103.5, 21]]] } }] };
  await page.route("**/api/v1/impact/releases/native-rain", route => route.fulfill({ json: { status: "PUBLISHED", release } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: geometry }));
  await page.route("**/api/v1/map/rain?*", route => route.fulfill({ json: { status: "NO_DATA", values: {} } }));
  await page.route("**/api/v1/analysis/raster/frame?*", route => {
    const args = new URL(route.request().url()).searchParams;
    expect(args.get("window_end")).toBe(end);
    expect(args.get("source")).toBe("pdir_now");
    return route.fulfill({ json: {
      source_product: "pdir_now_hourly", window_start: "2025-07-26T19:00:00Z", window_end: end,
      value_kind: "interval_sum", unit: "mm", quality_status: "pass", cells_valid: 1, cells_total: 2,
      bounds, thresholds: [0, 1, 5, 10, 25, 50], max_zoom: 15, bronze_snapshot_id: "256",
      tile_url: "/api/v1/analysis/raster/tiles/example/{z}/{x}/{y}.png",
    } });
  });
  await page.route("**/api/v1/analysis/raster/tiles/example/**", route => route.fulfill({
    contentType: "image/png",
    body: Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j2ioAAAAASUVORK5CYII=", "base64"),
  }));
  await page.goto("/?release=native-rain&target=" + encodeURIComponent(end));
  await page.getByRole("button", { name: "Mưa đã qua" }).click();
  await expect(page.getByRole("combobox", { name: "Độ phân giải mưa" })).toBeVisible();
  const tile = page.waitForRequest("**/api/v1/analysis/raster/tiles/example/**", { timeout: 25000 });
  await page.getByRole("combobox", { name: "Độ phân giải mưa" }).selectOption("pdir_now");
  await expect(page.locator(".map-caption")).toContainText("Mưa theo ô nguồn · PDIR-Now");
  await expect(page.locator(".map-caption")).toContainText("1/2 ô có dữ liệu");
  expect((await tile).url()).toMatch(/example\/\d+\/\d+\/\d+\.png$/);
  await page.getByRole("combobox", { name: "Độ phân giải mưa" }).selectOption("");
  await expect(page.locator(".map-caption")).toContainText("Mưa trung bình theo lưu vực");
});
