import { expect, test } from "@playwright/test";

test("opens the selected point and displays a zero-rain update in React Live", async ({ page }) => {
  const basin = "4120068000";
  const location = "sonla-pilot-01";
  const scope = "sonla-pilot";
  const forecast = {
    provisional_id: "test",
    retrieved_at: new Date().toISOString(),
    expires_at: new Date(Date.now() + 120_000).toISOString(),
    forecast: [
      { valid_start: new Date().toISOString(), rain_rate_mm_h: 0 },
      { valid_start: new Date(Date.now() + 60_000).toISOString(), rain_rate_mm_h: null },
    ],
  };
  let ready = false;
  let notify!: () => void;
  const updated = new Promise<void>((resolve) => { notify = resolve; });

  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/live/grid?*", (route) => route.fulfill({ json: { basin_ids: [], sources: [] } }));
  await page.route("**/api/v1/live/points", (route) => route.fulfill({ json: { points: [
    { basin_id: basin, location_id: location, scope_id: scope },
  ] } }));
  await page.route("**/api/v1/live/session-controls", (route) =>
    route.fulfill({ json: { enabled: true } }));
  await page.route("**/api/v1/live/provisional?*", (route) => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get("scope_id")).toBe(scope);
    expect(query.get("location_id")).toBe(location);
    return route.fulfill({ json: {
      status: ready ? "PROVISIONAL" : "NO_DATA", forecast: ready ? forecast : null,
      outlook: ready ? {
        status: "NO_DATA", window_start: forecast.retrieved_at, window_end: forecast.expires_at,
        rainfall_mm: null, threshold_mm: null, exceeds: null, valid_minutes: 1,
      } : undefined,
    } });
  });
  await page.route("**/api/v1/live/events?*", async (route) => {
    await updated;
    await route.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" });
  });
  await page.route("**/api/v1/live/sessions", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().postDataJSON()).toEqual({ basin_id: basin, location_id: location });
    expect(route.request().headers().authorization).toBe("Bearer test-token");
    await route.fulfill({ status: 201, json: { session_id: "test" } });
    ready = true;
    notify();
  });

  await page.goto("/?mode=live");
  const panel = page.getByRole("region", { name: "Dự báo mưa theo phút" });
  await panel.getByLabel("Lưu vực lấy dự báo").selectOption(basin);
  await expect(panel.getByLabel("Điểm theo dõi")).toHaveValue(location);
  await expect(panel).toContainText("Chưa có dự báo còn hiệu lực");
  await panel.getByLabel("Mã điều khiển").fill("test-token");
  await panel.getByRole("button", { name: "Xem dự báo" }).click();
  await expect(panel.getByRole("img", { name: "Cường độ mưa dự báo theo phút" })).toBeVisible();
  await expect(panel).toContainText("0 mm/h");
  await expect(panel).toContainText("1/2");
  await expect(panel.getByRole("region", { name: "Sàng lọc mưa tại điểm" })).toContainText("1/60 phút có dữ liệu");
  await page.getByRole("button", { name: "Phát lại lịch sử" }).click();
  await expect(panel).toHaveCount(0);
});
