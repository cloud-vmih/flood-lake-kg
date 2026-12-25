import { expect, test, type Page } from "@playwright/test";

const runId = process.env.DASHBOARD_REPLAY_ID;
const fullRunId = process.env.DASHBOARD_FULL_REPLAY_ID;
const analystState = process.env.DASHBOARD_ANALYST_STATE;
const officerState = process.env.DASHBOARD_OFFICER_STATE;
const liveSmoke = process.env.DASHBOARD_DATA_SMOKE === "1" && !!process.env.DASHBOARD_TEST_URL;
const basinCount = Number(process.env.DASHBOARD_BASIN_COUNT || "179");
const analystSmoke = test.extend({ storageState: analystState });

test.skip(!liveSmoke, "Set DASHBOARD_DATA_SMOKE=1 and DASHBOARD_TEST_URL to run against a published lakehouse");

test("reads a published replay using only public API access", async ({ request }) => {
  test.skip(!runId, "Set DASHBOARD_REPLAY_ID to a published replay in the configured public scope");
  const identity = await request.get("/api/v1/me");
  expect(identity.ok()).toBeTruthy();
  expect((await identity.json()).authenticated).toBe(false);
  const timeline = await request.get(`/api/v1/public/replays/${runId}/slots`);
  expect(timeline.ok(), "Replay must be visible in the configured public scope").toBeTruthy();
  const { slots } = await timeline.json();
  const current = slots.flatMap((slot: { release_refs: { product_view: string }[] }) => slot.release_refs)
    .find((ref: { product_view: string }) => ref.product_view === "CURRENT");
  expect(current, "Public replay must contain a published CURRENT release").toBeDefined();
  const layer = await request.get("/api/v1/public/basins", {
    params: { release_id: current.release_id, target_time: current.target_time, window_hours: 3 },
  });
  expect(layer.ok()).toBeTruthy();
  const { features } = await layer.json();
  expect(features).toHaveLength(basinCount);
  expect(features.some(({ properties }: { properties: { rainfall_mm?: number } }) =>
    Number.isFinite(properties.rainfall_mm))).toBeTruthy();
});

async function chooseRouteEndpoints(page: Page) {
  for (const [side, name] of [["đi", "Xốp Cộp"], ["đến", "Bệnh viện Đa khoa khu vực Phù Yên"]]) {
    await page.getByRole("button", { name: `Chọn điểm ${side} trên bản đồ` }).click({ timeout: 45_000 });
    await page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" }).fill(name);
    await page.getByRole("button", { name, exact: true }).first().click();
    await page.getByRole("button", { name: `Chọn trên bản đồ ${name}`, exact: true }).click();
  }
}

analystSmoke("reads the published Sơn La replay, graph, route and event in the browser", async ({ page, request }) => {
  test.setTimeout(240_000);
  test.skip(!runId, "Set DASHBOARD_REPLAY_ID to the published short replay");
  test.skip(!analystState, "Set DASHBOARD_ANALYST_STATE to the disposable OIDC analyst storage state");
  const identity = await request.get("/api/v1/me");
  expect((await identity.json()).roles, "The smoke browser needs a signed-in analyst").toContain("analyst");
  const scope = process.env.DASHBOARD_SMOKE_SCOPE || "basins-2c75c47118ca1bb22cf92dbd";
  const basin = process.env.DASHBOARD_SHORT_REPLAY_BASIN || "4120068000";
  const run = runId;
  const timelineResponse = await request.get(`/api/v1/replays/${run}/slots`);
  expect(timelineResponse.ok()).toBeTruthy();
  const timeline = await timelineResponse.json();
  const reference = timeline.slots.flatMap((slot: { release_refs: Array<{ product_view: string }> }) =>
    slot.release_refs).find((ref: { product_view: string }) => ref.product_view === "CURRENT");
  expect(reference, "Analyst replay must contain a published CURRENT release").toBeDefined();
  const params = { release_id: reference.release_id, target_time: reference.target_time };
  const expectedWindows = (process.env.DASHBOARD_EXPECT_WINDOWS ?? "3").split(",").map(Number);
  let sixHourMissing = false;
  for (const window_hours of [1, 3, 6]) {
    const mapResponse = await request.get("/api/v1/map/layers/basins", { params: { ...params, window_hours } });
    expect(mapResponse.ok()).toBeTruthy();
    const map = await mapResponse.json();
    expect(map.window_hours).toBe(window_hours);
    expect(map.features).toHaveLength(basinCount);
    if (window_hours === 6) sixHourMissing = map.assessment_window_status === "MISSING";
    if (expectedWindows.includes(window_hours)) {
      expect(map.assessment_window_status).not.toBe("MISSING");
      expect(map.features.some(({ properties }: { properties: { rainfall_mm?: number } }) =>
        Number.isFinite(properties.rainfall_mm))).toBeTruthy();
    }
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
  await expect(page.getByText(new RegExp(`${basinCount} lưu vực · Đánh giá 3 giờ`))).toBeVisible({ timeout: 45_000 });
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  await expect(page.getByText("Ngưỡng và mốc tham chiếu")).toBeVisible({ timeout: 45_000 });
  await expect(page.locator(".replay-chart canvas").first()).toBeVisible({ timeout: 45_000 });
  await page.getByRole("button", { name: "6 giờ", exact: true }).click();
  const sixHourLabel = sixHourMissing ? "Chưa có đánh giá 6 giờ trong bản công bố này"
    : `${basinCount} lưu vực · Đánh giá 6 giờ`;
  await expect(page.getByText(sixHourLabel, { exact: true })).toBeVisible({ timeout: 45_000 });
  await page.getByRole("button", { name: "Phơi nhiễm và KG", exact: true }).click();
  await expect(page.locator(".impact-graph canvas").first()).toBeVisible({ timeout: 45_000 });
  await expect(page.getByRole("checkbox", { name: "Sông", exact: true })).toBeVisible();

  await page.getByRole("button", { name: "So sánh tuyến", exact: true }).click();
  await chooseRouteEndpoints(page);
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

analystSmoke("checks all twelve published hours, priority filters, terrain and routing roles", async ({
  page, request, browser, baseURL,
}, info) => {
  test.setTimeout(420_000);
  test.skip(!analystState, "Set DASHBOARD_ANALYST_STATE to the disposable OIDC analyst storage state");
  test.skip(!fullRunId || !officerState, "Set DASHBOARD_FULL_REPLAY_ID and DASHBOARD_OFFICER_STATE for this case");
  await page.setViewportSize({ width: 1366, height: 768 });
  const run = fullRunId;
  const basin = process.env.DASHBOARD_FULL_REPLAY_BASIN || "4121025390";
  const response = await request.get(`/api/v1/replays/${run}/slots`);
  expect(response.ok()).toBeTruthy();
  const { slots } = await response.json() as { slots: Array<{
    slot_time: string; release_refs: { release_id: string; target_time: string; product_view: string }[];
  }> };
  expect(slots).toHaveLength(12);
  const expected = slots.map(slot => slot.release_refs.find(ref => ref.product_view === "CURRENT")!);
  expect(expected.every(Boolean)).toBeTruthy();
  const observed = new Set<string>();
  function referenceKey(ref: { release_id: string; target_time: string }) {
    return `${ref.release_id}/${Date.parse(ref.target_time)}`;
  }
  function recordResponses(targetPage: Page) {
    targetPage.on("response", async res => {
      const path = new URL(res.url()).pathname;
      const kind = path.endsWith("/map/layers/basins") ? "map"
        : path.endsWith(`/impact/basins/${basin}`) ? "detail"
          : path.endsWith("/routing/release-compare") ? "route" : "";
      if (!kind || !res.ok() || res.request().redirectedFrom()) return;
      const ref = await res.json().catch(() => null);
      if (ref?.release_id && ref?.target_time) observed.add(`${kind}/${referenceKey(ref)}`);
    });
  }
  recordResponses(page);
  await page.goto(`/?replay=${run}`);
  const timeline = page.getByRole("region", { name: "Timeline phát lại" });
  const tick = (i: number) => timeline.getByRole("button", { name: /^Tới/ }).nth(i);
  const selector = page.getByRole("combobox", { name: "Chọn lưu vực" });
  const detail = page.getByRole("complementary", { name: "Chi tiết lưu vực" });
  const clock = new Intl.DateTimeFormat("vi-VN", { timeZone: "Asia/Ho_Chi_Minh", timeStyle: "short" });
  await expect(timeline.getByRole("button", { name: /^Tới/ })).toHaveCount(12, { timeout: 45_000 });
  await selector.selectOption(basin, { timeout: 45_000 });
  await expect(detail.locator(".basin-stamp")).toContainText("19:00", { timeout: 45_000 });
  const rendered = await page.evaluateHandle(() => {
    const seen = new Set<string>();
    const read = () => {
      const stamp = document.querySelector(".basin-stamp")?.textContent?.trim().slice(0, 5);
      if (stamp) seen.add(stamp);
    };
    read();
    const observer = new MutationObserver(read);
    observer.observe(document.body, { childList: true, subtree: true, characterData: true });
    return { seen, observer };
  });
  async function checkSlot(index: number, timeout = 45_000) {
    const key = referenceKey(expected[index]);
    await expect.poll(() => observed.has(`map/${key}`) && observed.has(`detail/${key}`), { timeout }).toBeTruthy();
    await expect(selector).toHaveValue(basin);
    await expect(detail.locator(".basin-stamp")).toContainText(clock.format(new Date(slots[index].slot_time)), { timeout: 45_000 });
  }
  await timeline.getByRole("combobox", { name: "Tốc độ phát" }).selectOption("1000");
  await timeline.getByRole("button", { name: "Phát", exact: true }).click();
  await checkSlot(11, 120_000);
  await expect(tick(11)).toHaveAttribute("aria-pressed", "true");
  expect(await rendered.evaluate(({ seen, observer }) => { observer.disconnect(); return [...seen]; }))
    .toEqual(slots.map(slot => clock.format(new Date(slot.slot_time))));
  expect(expected.every(ref => observed.has(`map/${referenceKey(ref)}`) && observed.has(`detail/${referenceKey(ref)}`))).toBeTruthy();
  for (const index of [0, 6, 10, 8]) await tick(index).click();
  await checkSlot(8);

  const legend = page.locator(".legend");
  const kpi = page.getByRole("region", { name: "Lọc theo mức ưu tiên" });
  await expect(kpi.getByRole("button", { name: /Tổng lưu vực\s*179/ })).toBeVisible();
  for (const [label, count] of [["Ưu tiên rà soát", 78], ["Theo dõi", 17], ["Không gắn cờ", 78], ["Thiếu dữ liệu", 6]] as const) {
    const name = new RegExp(`${label}\\s*${count}`);
    await kpi.getByRole("button", { name }).click();
    await expect(page.locator(".rank-list").getByRole("button")).toHaveCount(count);
    await expect(legend).toContainText(name);
  }
  await kpi.getByRole("button", { name: /Tổng lưu vực/ }).click();
  await page.getByRole("button", { name: "Độ cao", exact: true }).click();
  await page.getByLabel("Hiển thị bản đồ").click();
  const overlay = page.getByRole("checkbox", { name: "Địa hình + nguy cơ" });
  await overlay.check();
  await tick(5).click();
  await expect(overlay).toBeChecked({ timeout: 45_000 });
  await expect(legend).toContainText("Ưu tiên rà soát");
  await expect(legend).toContainText("Độ cao (m)");
  await tick(8).click();
  await expect(overlay).toBeChecked({ timeout: 45_000 });
  await page.screenshot({ path: info.outputPath("monitoring-role.png") });

  const officer = await browser.newContext({
    baseURL, storageState: officerState, viewport: { width: 1366, height: 768 },
  });
  try {
    const officerIdentity = await officer.request.get("/api/v1/me");
    expect((await officerIdentity.json()).roles, "Routing smoke requires a signed-in officer").toContain("officer");
    const routingPage = await officer.newPage();
    recordResponses(routingPage);
    await routingPage.goto(`/dieu-phoi?replay=${run}`);
    const routingTimeline = routingPage.getByRole("region", { name: "Timeline phát lại" });
    const routingTick = (i: number) => routingTimeline.getByRole("button", { name: /^Tới/ }).nth(i);
    await routingTick(8).click();
    await routingPage.getByRole("button", { name: "Điều phối di chuyển" }).click();
    await expect(routingTick(8)).toHaveAttribute("aria-pressed", "true");
    await chooseRouteEndpoints(routingPage);
    await routingPage.getByLabel("Cách chọn tuyến").selectOption("strict");
    await routingPage.getByRole("button", { name: "Tìm tuyến", exact: true }).click();
    await expect.poll(() => observed.has(`route/${referenceKey(expected[8])}`), { timeout: 115_000 }).toBeTruthy();
    await routingPage.getByText(/Lý do loại đoạn trên tuyến đối chứng/).click({ timeout: 45_000 });
    await expect(routingPage.locator(".route-exclusions li").first()).toContainText(/Lưu vực|Thiếu dữ liệu|chính sách/);
    await routingPage.screenshot({ path: info.outputPath("routing-role.png") });
    await routingTick(5).click();
    await expect(routingPage.getByRole("heading", { name: "Định tuyến", exact: true })).toBeVisible();
    await expect.poll(() => observed.has(`route/${referenceKey(expected[5])}`), { timeout: 115_000 }).toBeTruthy();
    await expect(routingTick(5)).toHaveAttribute("aria-pressed", "true");
  } finally {
    await officer.close();
  }
});
