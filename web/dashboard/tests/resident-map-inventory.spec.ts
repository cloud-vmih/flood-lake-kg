import { expect, test } from "@playwright/test";

test("resident can find a named facility and switch reference layers and Sơn La charts", async ({ page }) => {
  const id = "4121027490";
  await page.route("**/api/v1/**", route => route.fulfill({ status: 404, json: {} }));
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    type: "FeatureCollection", scope_id: new URL(route.request().url()).searchParams.get("scope_id"),
    basin_version: "sonla", features: [{
      type: "Feature", properties: { basin_id: id }, geometry: { type: "Polygon", coordinates: [
        [[104, 21], [104.1, 21], [104.1, 21.1], [104, 21.1], [104, 21]],
      ] },
    }],
  } }));
  await page.route("**/api/v1/map/layers/facilities?*", route => route.fulfill({ json: {
    type: "FeatureCollection", basin_version: "sonla", features: [{
      type: "Feature", geometry: { type: "Point", coordinates: [104.04, 21.04] },
      properties: { name: "Trạm y tế Chiềng An", category: "healthcare", center: [104.04, 21.04], basins: [id] },
    }],
  } }));
  await page.route("**/api/v1/map/inventory/population?*", route => route.fulfill({ json: {
    rows: [{ label: "Chiềng An", population_count: 1234, reference_year: 2025, coverage_fraction: 1 }],
  } }));
  await page.goto("/tra-cuu");
  const search = page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" });
  await search.fill("tram y te chieng an");
  await page.getByRole("button", { name: /Trạm y tế Chiềng An/ }).click();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(id);
  await expect(page.locator(".maplibregl-popup")).toContainText("Trạm y tế Chiềng An");
  await page.getByRole("button", { name: "Độ cao địa hình", exact: true }).click();
  await expect(page.getByText("Độ cao địa hình · Mét trên mực nước biển")).toBeVisible();
  const layers = page.getByRole("group", { name: "Lớp bản đồ người dân" });
  for (const name of ["Sông, suối", "Ranh giới xã/phường", "Đường giao thông"]) {
    const toggle = layers.getByRole("button", { name, exact: true });
    await expect(toggle).toHaveAttribute("aria-pressed", "true");
    await toggle.click();
    await expect(toggle).toHaveAttribute("aria-pressed", "false");
  }
  await page.getByRole("button", { name: "Lớp bản đồ" }).click();
  await expect(page.getByRole("checkbox", { name: "Sông", exact: true })).not.toBeChecked();
  await expect(page.getByRole("checkbox", { name: "Đường giao thông", exact: true })).not.toBeChecked();
  await expect(page.getByRole("checkbox", { name: "Địa giới xã", exact: true })).not.toBeChecked();
  await page.getByRole("checkbox", { name: "Đường giao thông", exact: true }).check();
  await expect(layers.getByRole("button", { name: "Đường giao thông" })).toHaveAttribute("aria-pressed", "true");
  await page.getByRole("button", { name: "Đóng lớp bản đồ" }).click();
  await page.getByRole("button", { name: "Sơn La", exact: true }).click();
  await expect(page.getByRole("heading", { name: "So sánh dân số" })).toBeVisible();
  await page.getByRole("searchbox", { name: "Tìm xã, phường" }).fill("chieng an");
  await expect(page.getByRole("row", { name: /Chiềng An/ })).toBeVisible();
});
