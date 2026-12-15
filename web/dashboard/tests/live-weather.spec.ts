import { expect, test } from "@playwright/test";

test("shows provisional weather before Gold and keeps it out of Replay", async ({ page }) => {
  const basin = "4121024750";
  const now = new Date(Math.floor(Date.now() / 3_600_000) * 3_600_000);
  const later = new Date(now.getTime() + 3_600_000);
  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/live/grid/events?*", (route) => route.fulfill({
    contentType: "text/event-stream",
    body: "event: provisional.updated\ndata: {}\n\n",
  }));
  await page.route("**/api/v1/live/grid?*", (route) => {
    const selected = new URL(route.request().url()).searchParams.get("basin_id");
    return route.fulfill({ json: {
      basin_ids: [basin],
      sources: [{
        source: "gfs_surface", status: "PROVISIONAL", event_id: "fixture", model_run_time: now.toISOString(),
        windows: [{
          window_start: now.toISOString(), window_end: later.toISOString(),
          value_mm: selected === basin ? 1.25 : null, coverage: 0.95,
        }],
      }],
    } });
  });
  await page.goto("/?mode=live");
  await expect(page.getByText("Chưa có release Live cho Sơn La.")).toBeVisible();
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await expect(weather).toContainText("Runoff dự báo GFS");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  await expect(weather).toContainText("1,25 mm");
  await expect(weather).toContainText("Phủ 95%");
  await page.getByRole("combobox", { name: "Giờ kết thúc cửa sổ dự báo" }).selectOption("2");
  await expect(weather).toContainText("Thiếu mốc dự báo đã chọn");
  await expect(weather).not.toContainText("1,25 mm");
  await page.getByRole("button", { name: "Phát lại lịch sử" }).click();
  await expect(weather).toHaveCount(0);
});
