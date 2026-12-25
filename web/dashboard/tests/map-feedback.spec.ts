import { expect, test, type Page } from "@playwright/test";

const scope = "basins-2c75c47118ca1bb22cf92dbd";
const target = "2025-07-26T23:00:00Z";
const releaseId = "son-la-rain";
const basinIds = ["4121025390", "4121027490", "4121027500", "4121027510"];
const release = { release_id: releaseId, scope_id: scope, run_mode: "retrospective", product_view: "CURRENT",
  target_times: [target], published_at: target, basin_version: "son-la-v1" };

async function mockMap(page: Page) {
  const features = ["PRIORITY_REVIEW", "MONITOR", "NOT_FLAGGED", "UNKNOWN"].map((priority_level, i) => {
    const lon = 103.85 + i * 0.1;
    return { type: "Feature", id: basinIds[i], properties: {
      basin_id: basinIds[i], priority_level, data_status: i === 3 ? "MISSING" : "OK", runoff_mm: i === 3 ? null : 0.75 + i,
    }, geometry: {
      type: "Polygon", coordinates: [[[lon, 21.2], [lon + 0.09, 21.2], [lon + 0.09, 21.3], [lon, 21.3], [lon, 21.2]]],
    } };
  });
  await page.route("**/api/v1/impact/releases/" + releaseId, route =>
    route.fulfill({ json: { status: "PUBLISHED", release } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: {
    type: "FeatureCollection", release_id: releaseId, target_time: target, status: "PUBLISHED", features,
  } }));
  await page.route("**/api/v1/map/layers/basins/communes?*", route => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get("reference_release_id")).toBe(releaseId);
    return route.fulfill({ json: {
      status: "OK", scope_id: scope, basin_version: release.basin_version, admin_snapshot_id: "72",
      admin_is_release_pinned: true, rows: [
        { admin_id: "chieng-so", name: "Xã Chiềng Sơ", basin_ids: basinIds.slice(0, 2) },
        { admin_id: "bo-sinh", name: "Xã Bó Sinh", basin_ids: basinIds.slice(1, 3) },
      ],
    } });
  });
  await page.route("**/api/v1/map/rain?*", route => {
    expect(new URL(route.request().url()).searchParams.get("target_time")).toBe(target);
    return route.fulfill({ json: { source: "era5_rain", status: "SILVER", basin_version: release.basin_version,
      window_end: target, values: { [basinIds[0]]: 0, [basinIds[1]]: 0.15, [basinIds[3]]: 85 },
      coverage: { [basinIds[1]]: 0.9 },
    } });
  });
  await page.route("**/api/v1/map/layers/moisture?*", route => {
    expect(new URL(route.request().url()).searchParams.get("target_time")).toBe(target);
    return route.fulfill({ json: { source: "era5_land", status: "SILVER", basin_version: release.basin_version,
      window_end: target, snapshot_id: "90", values: { [basinIds[0]]: 0.215, [basinIds[1]]: 0.34 },
    } });
  });
  await page.route("**/api/v1/map/layers/facilities?*", route => route.fulfill({ json: {
    type: "FeatureCollection", basin_version: release.basin_version, features: [{
      type: "Feature", geometry: { type: "Point", coordinates: [103.89, 21.25] },
      properties: { name: "Trường học Sơn La", category: "education", center: [103.89, 21.25], basins: [basinIds[0]] },
    }],
  } }));
  await page.route("**/geography/places.geojson", route => route.fulfill({ json: {
    type: "FeatureCollection", features: [{ type: "Feature", geometry: { type: "Point", coordinates: [103.94, 21.28] },
      properties: { name: "Sơn La", code: "son-la", rank: 1 } }],
  } }));
}

test("officer starts with all levels and communes filter the basin list and map", async ({ page }) => {
  await mockMap(page);
  await page.goto("/dieu-phoi?release=" + releaseId);
  const legend = page.getByLabel("Chú giải bản đồ");
  const caption = page.locator(".map-caption");
  const filter = page.getByRole("region", { name: "Lọc theo mức ưu tiên" });
  await expect(caption).toContainText("Đang hiển thị 4/4 lưu vực");
  await expect(filter.getByRole("button", { name: /Tổng lưu vực/ })).toHaveAttribute("aria-pressed", "true");
  for (const label of ["Ưu tiên rà soát", "Theo dõi", "Không gắn cờ", "Thiếu dữ liệu"]) {
    await expect(legend).toContainText(label + " 1");
  }
  await expect(page.getByRole("button", { name: "Mở dự phóng lịch sử" })).toHaveCount(0);
  await filter.getByRole("button", { name: /Theo dõi/ }).click();
  await expect(caption).toContainText("Đang hiển thị 1/4 lưu vực · Theo dõi");
  await expect(legend).not.toContainText("Ưu tiên rà soát");
  await filter.getByRole("button", { name: /Theo dõi/ }).click();
  await expect(caption).toContainText("Đang hiển thị 4/4 lưu vực");

  const communes = page.getByRole("combobox", { name: "Lọc lưu vực theo xã/phường" });
  const basins = page.getByRole("combobox", { name: "Chọn lưu vực" });
  await communes.selectOption({ label: "Xã Chiềng Sơ" });
  await expect(caption).toContainText("Đang hiển thị 2/2 lưu vực");
  await expect(basins.getByRole("option")).toHaveText(["Lưu vực", ...basinIds.slice(0, 2)]);
  await basins.selectOption(basinIds[1]);
  await communes.selectOption({ label: "Xã Bó Sinh" });
  await expect(basins).toHaveValue(basinIds[1]);
  await expect(basins.getByRole("option")).toHaveText(["Lưu vực", ...basinIds.slice(1, 3)]);
  await communes.selectOption({ label: "Chưa xác định xã/phường" });
  await expect(basins).toHaveValue("");
  await expect(basins.getByRole("option")).toHaveText(["Lưu vực", basinIds[3]]);
  await expect(caption).toContainText("Đang hiển thị 1/1 lưu vực");
  await page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" }).fill(basinIds[0]);
  await page.getByRole("button", { name: "Lưu vực " + basinIds[0] }).click();
  await expect(communes).toHaveValue("");
  await expect(basins).toHaveValue(basinIds[0]);
});

test("map overlays use the displayed hour and preserve risk and accessible search in light and dark themes", async ({ page }) => {
  await page.setViewportSize({ width: 1040, height: 768 });
  await mockMap(page);
  const errors: string[] = [];
  page.on("console", message => { if (message.type() === "error" && /basin-data-/.test(message.text())) errors.push(message.text()); });
  await page.goto("/?release=" + releaseId);
  const search = page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" });
  for (const theme of ["light", "dark"]) {
    await page.locator("html").evaluate((node, next) => { node.dataset.theme = next; }, theme);
    await search.fill("Sơn La");
    const place = page.getByRole("button", { name: "Sơn La", exact: true });
    await expect(place.getByText("Địa danh")).toBeVisible();
    const contrast = await place.evaluate(node => {
      const foreground = getComputedStyle(node).color;
      const background = getComputedStyle(node.parentElement!).backgroundColor;
      const lightness = (color: string) => color.match(/\d+/g)!.slice(0, 3)
        .map(Number).reduce((sum, channel) => sum + channel, 0) / 3;
      return Math.abs(lightness(foreground) - lightness(background));
    });
    expect(contrast).toBeGreaterThan(100);
    await search.fill("trường học");
    const result = page.getByRole("button", { name: "Trường học Sơn La" });
    await expect(result.getByText("Giáo dục")).toBeVisible();
    await search.press("Tab");
    await expect(result).toBeFocused();
    await result.press("Enter");
    const close = page.getByRole("button", { name: "Đóng thông tin công trình" });
    await expect(close).toBeVisible();
    await expect(page.locator(".asset-popup")).toContainText("Trường học Sơn La");
    await close.click();
  }

  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basinIds[1]);
  const picker = page.locator(".map-data-picker summary");
  await picker.click();
  const stack = page.getByRole("region", { name: "Chồng lớp dữ liệu bản đồ" });
  const [menuBounds, mapBounds] = await Promise.all([
    stack.boundingBox(), page.getByRole("region", { name: "Bản đồ lưu vực" }).boundingBox(),
  ]);
  expect(menuBounds!.x).toBeGreaterThanOrEqual(mapBounds!.x);
  expect(menuBounds!.x + menuBounds!.width).toBeLessThanOrEqual(mapBounds!.x + mapBounds!.width);
  for (const name of ["Mưa", "Runoff bề mặt", "Độ ẩm đất 0–7 cm", "Lớp phủ bề mặt", "Độ cao"]) {
    await stack.getByRole("checkbox", { name, exact: true }).check();
  }
  await expect(stack.getByText(basinIds[1] + " · 0,15 mm")).toBeVisible();
  await expect(stack.getByText(basinIds[1] + " · 1,75 mm")).toBeVisible();
  await expect(stack.getByText(basinIds[1] + " · 0,34 m³/m³")).toBeVisible();
  await expect(stack.getByText("Độ phủ dữ liệu mưa tại lưu vực 90%")).toBeVisible();
  await expect(stack.getByText("Snapshot Silver 90")).toBeVisible();
  await expect(stack.getByRole("group", { name: "Thang màu lượng mưa" }).or(stack.locator(".native-rain-legend")))
    .toContainText("0,1–<0,5");
  await stack.getByRole("slider", { name: "Độ đậm Mưa" }).press("Home");
  await expect(stack.getByRole("slider", { name: "Độ đậm Mưa" })).toHaveValue("0");
  await expect(picker).toContainText("5");
  await picker.click();
  await expect(page.getByLabel("Chú giải bản đồ")).toContainText("Theo dõi");
  await page.locator(".map-appearance > summary").click();
  await page.getByRole("combobox", { name: "Nền bản đồ" }).selectOption("light");
  await expect(page.locator(".map-host canvas")).toBeVisible();
  await page.getByRole("combobox", { name: "Nền bản đồ" }).selectOption("satellite");
  await expect(page.locator(".map-host canvas")).toBeVisible();
  expect(errors).toEqual([]);
});
