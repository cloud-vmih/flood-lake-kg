import { expect, test } from "@playwright/test";

test("Sơn La filters, sorts and pages communes while keeping other inventories independent", async ({ page }) => {
  const rows = Array.from({ length: 7 }, (_, i) => ({
    label: i === 0 ? "Phường Mộc Châu" : "Xã " + i,
    population_count: i * 100, coverage_fraction: 1 - i / 10, reference_year: 2025,
  }));
  let unavailable = true;
  await page.route("**/api/v1/**", route => {
    const path = new URL(route.request().url()).pathname;
    if (path.endsWith("/inventory/population")) return route.fulfill({ json: { rows } });
    if (path.endsWith("/inventory/facilities")) {
      if (unavailable) return route.fulfill({ status: 503 });
      return route.fulfill({ json: { rows: [{ label: "education", count: 25 }] } });
    }
    return route.fulfill({ json: { rows: [], runs: [] } });
  });
  await page.goto("/tra-cuu");
  await page.getByRole("button", { name: "Sơn La", exact: true }).click();
  const atlas = page.getByRole("region", { name: "Thông tin Sơn La" });
  await expect(atlas).toBeVisible();
  await expect(atlas.getByRole("navigation")).toHaveCount(0);
  const table = atlas.getByRole("table").first();
  await expect(table.locator("tbody tr")).toHaveCount(6);
  await atlas.getByRole("button", { name: "Trang sau" }).click();
  await expect(table).toContainText("Phường Mộc Châu");
  await atlas.getByRole("button", { name: "Độ phủ" }).click();
  await expect(table.locator("tbody tr").first()).toContainText("100%");
  await atlas.getByRole("searchbox").fill("moc chau");
  await expect(table.locator("tbody tr")).toHaveCount(1);
  await expect(atlas.locator(".sl-series")).toContainText("Phường Mộc Châu");
  unavailable = false;
  await atlas.getByRole("button", { name: "Thử lại" }).click();
  await expect(atlas.locator(".sl-ring")).toContainText("25");
  await expect(atlas.getByRole("searchbox")).toHaveValue("moc chau");
  const terrain = atlas.getByRole("region", { name: "Độ cao địa hình" });
  await expect(terrain.getByRole("listitem")).toHaveCount(7);
  await terrain.getByRole("button", { name: "Xem độ cao trên bản đồ" }).click();
  await expect(page.getByRole("button", { name: "Độ cao địa hình" })).toHaveAttribute("aria-pressed", "true");
  await page.getByRole("button", { name: "Sơn La", exact: true }).click();
  await page.setViewportSize({ width: 390, height: 844 });
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
});
