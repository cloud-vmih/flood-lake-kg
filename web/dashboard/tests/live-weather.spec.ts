import { expect, test } from "@playwright/test";

test("compares the two Live decisions separately from the GSMaP NOW reading", async ({ page }) => {
  const basin = "4121027490";
  const stamp = "2027-07-26T15:00:00Z";
  const pdir = { value_mm: 24, threshold_mm: 20, exceeds: true };
  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid/events?*", (route) =>
    route.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" }),
  );
  await page.route("**/api/v1/live/grid?*", (route) =>
    route.fulfill({
      json: {
        basin_ids: [basin],
        sources: [{
          source: "gsmap_now", status: "SILVER", model_run_time: null, event_id: "reading",
          windows: [{ window_start: "2027-07-26T14:00:00Z", window_end: stamp, value_mm: 7, coverage: 1 }],
        }],
      },
    }),
  );
  await page.route("**/api/v1/live/threshold-trial?*", (route) =>
    route.fulfill({
      json: {
        status: "EXPERIMENTAL", target_time: stamp, threshold_version: "live-rainy-experimental-test",
        dry_gap_hours: 5, priority_level: "MONITOR", policy_data_status: "OK",
        rainfall_excess_policy: { priority_level: "PRIORITY_REVIEW", policy_data_status: "OK" },
        rainfall: { "1": pdir, "3": pdir, "6": pdir },
        excess: { value_mm: 1.2, threshold_mm: 0.594, exceeds: true },
        runoff: { value_mm: 0.07, threshold_mm: 0.233, exceeds: false },
      },
    }),
  );
  await page.goto("/?mode=live");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await expect(weather).toContainText(/Mưa GSMaP NOW.*7 mm/);
  await expect(weather).toContainText("Thử nghiệm ngưỡng Live");
  await expect(weather).toContainText(/P95 mưa dư 3 giờ.*Vượt ngưỡng/);
  await expect(weather).toContainText("Mưa PDIR‑Now + mưa dư · Ưu tiên rà soát");
  await expect(weather).toContainText("Policy A · Mưa dư + runoff GFS · Theo dõi");
});

test("updates the provisional threshold and upstream evidence after an SSE revision", async ({ page }) => {
  const basin = "4121027490";
  const stamp = "2027-07-26T15:00:00Z";
  let revised = false;
  await page.addInitScript(() => {
    const OriginalEventSource = window.EventSource;
    window.EventSource = class extends EventTarget {
      inner: EventSource | null;
      constructor(url: string) {
        super();
        this.inner = url.includes("/live/grid/events?") ? null : new OriginalEventSource(url);
        if (!this.inner) {
          const scope = new URL(url, window.location.origin).searchParams.get("scope_id");
          window.addEventListener("test-threshold-revision", () => this.dispatchEvent(new MessageEvent(
            "live_assessment.updated", { data: JSON.stringify({ scope_id: scope, revision: "new" }) },
          )));
        }
      }
      close() { this.inner?.close(); }
    } as unknown as typeof EventSource;
  });
  await page.route("**/api/v1/live/points", (route) => route.fulfill({ json: { points: [] } }));
  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid?*", (route) =>
    route.fulfill({ json: { basin_ids: [basin], sources: [] } }),
  );
  await page.route("**/api/v1/live/threshold-trial?*", (route) => {
    const rain = { value_mm: revised ? 27 : 1, threshold_mm: 20, exceeds: revised };
    return route.fulfill({ json: {
      status: "EXPERIMENTAL", publication: "PROVISIONAL", target_time: stamp, threshold_version: "test",
      dry_gap_hours: 5, graph_version: "graph", upstream_status: "OK",
      rainfall_excess_policy: { priority_level: revised ? "MONITOR" : "NOT_FLAGGED", policy_data_status: "OK" },
      rainfall: { "1": rain, "3": rain, "6": rain },
      excess: { value_mm: 0, threshold_mm: 0.5, exceeds: false },
      upstream: revised ? [{ basin_id: "4121024750", window_hours: 3, window_end: stamp, ...rain }] : [],
    } });
  });
  await page.goto("/?mode=live");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await expect(weather).toContainText("Mưa PDIR‑Now + mưa dư · Không gắn cờ");
  revised = true;
  await page.evaluate(() => window.dispatchEvent(new Event("test-threshold-revision")));
  await expect(weather).toContainText("Mưa PDIR‑Now + mưa dư · Theo dõi");
  await expect(weather).toContainText(/4121024750 · 3 giờ.*Vượt ngưỡng/);
});

test("shows provisional weather before Gold and keeps it out of Replay", async ({ page }) => {
  const basin = "4121024750";
  const now = new Date(Math.floor(Date.now() / 3_600_000) * 3_600_000);
  const later = new Date(now.getTime() + 3_600_000);
  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/live/grid/events?*", (route) =>
    route.fulfill({
      contentType: "text/event-stream",
      body: "event: provisional.updated\ndata: {}\n\n",
    }),
  );
  await page.route("**/api/v1/live/grid?*", (route) => {
    const selected = new URL(route.request().url()).searchParams.get("basin_id");
    return route.fulfill({
      json: {
        basin_ids: [basin],
        sources: [
          {
            source: "gfs_surface",
            status: "PROVISIONAL",
            event_id: "fixture",
            model_run_time: now.toISOString(),
            windows: [
              {
                window_start: now.toISOString(),
                window_end: later.toISOString(),
                value_mm: selected === basin ? 1.25 : null,
                coverage: 0.95,
              },
              {
                window_start: new Date(now.getTime() + 11 * 3_600_000).toISOString(),
                window_end: new Date(now.getTime() + 12 * 3_600_000).toISOString(),
                value_mm: selected === basin ? 2.75 : null,
                coverage: 0.95,
              },
            ],
          },
        ],
      },
    });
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
  await page.getByRole("combobox", { name: "Giờ kết thúc cửa sổ dự báo" }).selectOption("12");
  await expect(weather).toContainText("2,75 mm");
  await page.getByRole("button", { name: "Phát lại lịch sử" }).click();
  await expect(weather).toHaveCount(0);
});

test("expired weather never appears as a current reading, even after an SSE update", async ({ page }) => {
  const basin = "4121024750";
  const time = new Date();
  await page.route("**/api/v1/impact/releases/latest?*", (r) =>
    r.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid/events?*", (r) =>
    r.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" }),
  );
  await page.route("**/api/v1/live/grid?*", (r) =>
    r.fulfill({
      json: {
        basin_ids: [basin],
        sources: [
          {
            source: "gsmap_now",
            status: "PROVISIONAL",
            expires_at: new Date(time.getTime() - 60000).toISOString(),
            model_run_time: null,
            event_id: "old",
            windows: [
              {
                window_start: new Date(time.getTime() - 3600000).toISOString(),
                window_end: time.toISOString(),
                value_mm: 18.5,
                coverage: 1,
              },
            ],
          },
        ],
      },
    }),
  );
  await page.goto("/?mode=live");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await expect(weather).toContainText("Bản tạm đã hết hạn");
  await expect(weather).not.toContainText("18,5 mm");
  await expect(page.getByText("Chỉ thời tiết", { exact: true })).toHaveCount(0);
});

test("shows a Vietnam clock and waits for the new basin before reporting no readings", async ({ page }) => {
  const ids = ["4121028660", "4121028770", "4121551780"];
  await page.clock.install({ time: new Date("2026-12-16T05:45:00Z") });
  await page.route("**/api/v1/impact/releases/latest?*", (r) =>
    r.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid/events?*", (r) =>
    r.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" }),
  );
  let unlock!: () => void;
  const blocked = new Promise<void>((resolve) => (unlock = resolve));
  await page.route("**/api/v1/live/grid?*", async (r) => {
    const basin = new URL(r.request().url()).searchParams.get("basin_id");
    if (basin === ids[1]) await blocked;
    await r.fulfill({
      json: {
        basin_ids: ids,
        sources:
          basin && basin !== ids[2]
            ? [
                {
                  status: "SILVER",
                  source: "pdir_now",
                  model_run_time: null,
                  event_id: "reading",
                  windows: [
                    {
                      window_start: "2026-12-15T10:00:00Z",
                      window_end: "2026-12-15T11:00:00Z",
                      value_mm: basin === ids[0] ? 1 : 2,
                      coverage: 1,
                    },
                  ],
                },
              ]
            : [],
      },
    });
  });
  await page.goto("/?mode=live");
  const select = page.getByRole("combobox", { name: "Chọn lưu vực" });
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await select.selectOption(ids[0]);
  await expect(weather).toContainText("1 mm");
  await select.selectOption(ids[1]);
  try {
    await expect(weather).toContainText("Đang tải thời tiết");
    await expect(weather).not.toContainText("Chưa có số liệu");
    await expect(weather).not.toContainText("1 mm");
  } finally {
    unlock();
  }
  await expect(weather).toContainText("2 mm");
  await expect(weather).toContainText("18 giờ 45 phút trước");
  await expect(page.getByTestId("current-time")).toHaveText("12:45 16/12/2026");
  await expect(page.getByTestId("target-time")).toHaveText("18:00 15/12/2026");
  await page.clock.fastForward(60000);
  await expect(page.getByTestId("current-time")).toHaveText("12:46 16/12/2026");
  await select.selectOption(ids[2]);
  await expect(weather).toContainText("Chưa có số liệu");
});

test("the first weather event refreshes a stale GET and repeated events reuse that revision", async ({ page }) => {
  const basin = "4121027490";
  let revision = "old";
  await page.addInitScript(() => {
    const OriginalEventSource = window.EventSource;
    window.EventSource = class extends EventTarget {
      inner: EventSource | null;
      constructor(url: string) {
        super();
        this.inner = url.includes("/live/grid/events?") ? null : new OriginalEventSource(url);
        if (!this.inner) {
          const scope = new URL(url, window.location.origin).searchParams.get("scope_id");
          window.addEventListener("test-weather-event", () => this.dispatchEvent(new MessageEvent(
            "provisional.updated", { data: JSON.stringify({ scope_id: scope, revisions: { gsmap_now: "r2" } }) },
          )));
        }
      }
      close() { this.inner?.close(); }
    } as unknown as typeof EventSource;
  });
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/live/grid?*", route => {
    const now = Date.now();
    return route.fulfill({ json: { basin_ids: [basin], sources: [{
      status: "PROVISIONAL", source: "gsmap_now", model_run_time: null, event_id: revision,
      expires_at: new Date(now + 3600000).toISOString(), windows: [{
        window_start: new Date(now - 3600000).toISOString(),
        window_end: new Date(now).toISOString(),
        value_mm: revision === "old" ? 2 : 14, coverage: 1,
      }],
    }] } });
  });
  await page.goto("/?mode=live");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const weather = page.getByRole("region", { name: "Thời tiết theo lưu vực" });
  await expect(weather.getByText(/Mưa GSMaP NOW.*2 mm/)).toBeVisible();
  revision = "r2";
  await page.evaluate(() => window.dispatchEvent(new Event("test-weather-event")));
  await expect(weather.getByText(/Mưa GSMaP NOW.*14 mm/)).toBeVisible();
  const unexpected = page.waitForRequest((req) => req.url().includes("/api/v1/live/grid?"), { timeout: 350 })
    .then(() => true, () => false);
  await page.evaluate(() => window.dispatchEvent(new Event("test-weather-event")));
  expect(await unexpected).toBe(false);
  await expect(weather.getByText(/Mưa GSMaP NOW.*14 mm/)).toBeVisible();
});
