import { expect, test } from "@playwright/test";

test.skip(!process.env.DASHBOARD_DATA_SMOKE, "Requires the local lakehouse and the published Sơn La replay");

test("reads the published Sơn La replay, graph, route and event in the browser", async ({ page, request }) => {
  test.setTimeout(240_000);
  const scope = "basins-2c75c47118ca1bb22cf92dbd";
  const basin = "4120068000";
  const run = "replay-7f3ce13f9d965cb70b8b278ea99c5e9c06b1db45c940b7b30fc1b083f3a3af49";
  const timelineResponse = await request.get(`/api/v1/replays/${run}/slots`);
  expect(timelineResponse.ok()).toBeTruthy();
  const timeline = await timelineResponse.json();
  const reference = timeline.slots.flatMap((slot: { release_refs: Array<{ product_view: string }> }) =>
    slot.release_refs).find((ref: { product_view: string }) => ref.product_view === "CURRENT");
  const params = { release_id: reference.release_id, target_time: reference.target_time };
  for (const window_hours of [1, 3, 6]) {
    const mapResponse = await request.get("/api/v1/map/layers/basins", { params: { ...params, window_hours } });
    expect(mapResponse.ok()).toBeTruthy();
    const map = await mapResponse.json();
    expect(map.window_hours).toBe(window_hours);
    expect(map.features).toHaveLength(179);
  }
  const eventId = timeline.run.flood_event_id;
  const eventResponse = await request.get(`/api/v1/events/${eventId}`, {
    params: { scope_id: scope, replay_run_id: run },
  });
  expect(eventResponse.ok()).toBeTruthy();
  const event = await eventResponse.json();
  expect(event.evidence.length).toBeGreaterThan(0);
  expect(event.basins.length).toBeGreaterThan(0);

  await page.goto(`/?replay=${run}`);
  await expect(page.getByText(/179 lưu vực · Đánh giá CURRENT 3 giờ/)).toBeVisible({ timeout: 45_000 });
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  await expect(page.getByText("Ngưỡng và mốc tham chiếu")).toBeVisible({ timeout: 45_000 });
  await expect(page.locator(".replay-chart canvas").first()).toBeVisible();
  await page.getByRole("button", { name: "6 giờ", exact: true }).click();
  await expect(page.getByText(/179 lưu vực · Đánh giá CURRENT 6 giờ/)).toBeVisible({ timeout: 45_000 });
  await page.getByRole("button", { name: "Phơi nhiễm và KG", exact: true }).click();
  await expect(page.locator(".impact-graph canvas").first()).toBeVisible({ timeout: 45_000 });
  await expect(page.getByRole("checkbox", { name: "Sông", exact: true })).toBeVisible();

  await page.getByRole("button", { name: "So sánh tuyến", exact: true }).click();
  for (const [side, name] of [["đi", "Xốp Cộp"], ["đến", "Bệnh viện Đa khoa khu vực Phù Yên"]]) {
    await page.getByRole("button", { name: `Chọn điểm ${side} trên bản đồ` }).click({ timeout: 45_000 });
    await page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" }).fill(name);
    await page.getByRole("button", { name, exact: true }).first().click();
    await page.getByRole("button", { name: `Chọn trên bản đồ ${name}`, exact: true }).click();
  }
  await page.getByRole("button", { name: "Tìm tuyến", exact: true }).click();
  await expect(page.getByText("Tuyến ngắn nhất để đối chứng")).toBeVisible({ timeout: 115_000 });
  await expect(page.getByText("Tuyến chính", { exact: true })).toBeVisible();
  await page.getByRole("combobox", { name: "Kiểm tra các mốc tiếp theo" }).selectOption("6");
  await page.getByRole("button", { name: "Tìm tuyến", exact: true }).click();
  await expect(page.getByText(/Chưa có tuyến ứng viên/)).toBeVisible({ timeout: 45_000 });

  await page.goto(`/events/${eventId}`);
  await expect(page.getByRole("heading", { name: "Bằng chứng" })).toBeVisible({ timeout: 45_000 });
  await expect(page.getByRole("link", { name: "Đọc nguồn" }).first()).toBeVisible();
  await page.getByRole("button", { name: "Trực tiếp", exact: true }).click();
  await page.getByRole("button", { name: "Bản đồ và lưu vực", exact: true }).click();
  await expect(page.getByRole("region", { name: "Timeline phát lại" })).toHaveCount(0);
});
