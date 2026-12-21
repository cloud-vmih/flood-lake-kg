import { expect, test } from "@playwright/test";

const scope = "basins-2c75c47118ca1bb22cf92dbd";
const basin = "4120068000";
const version = "son-la-v1";
const time = "2025-07-26T19:00:00Z";
const gap = "2025-07-26T20:00:00Z";
const releaseId = "story-release-1";
const feature = {
  type: "Feature", id: basin, properties: { basin_id: basin, basin_area_km2: 52.3, upstream_area_km2: 87 },
  geometry: { type: "Polygon", coordinates: [[[103.8, 21.1], [103.9, 21.1], [103.9, 21.2], [103.8, 21.2], [103.8, 21.1]]] },
};
const base = {
  type: "FeatureCollection", scope_id: scope, basin_version: version, snapshot_id: "123", features: [feature],
};

test("Live allows a basin selection and displays Silver before any Gold release", async ({ page }) => {
  await page.route("**/api/v1/impact/releases/latest?*", (route) =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", (route) => route.fulfill({ json: base }));
  await page.route("**/api/v1/live/grid/events?*", (route) => route.fulfill({
    contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n",
  }));
  await page.route("**/api/v1/live/grid?*", (route) => {
    const selected = new URL(route.request().url()).searchParams.get("basin_id");
    return route.fulfill({ json: { basin_ids: [], sources: selected === basin ? [{
      status: "SILVER", source: "pdir_now", event_id: "reading-a", model_run_time: null,
      windows: [{ window_start: time, window_end: gap, value_mm: 0, coverage: 1 }],
    }] : [] } });
  });
  await page.goto("/?mode=live");
  await expect(page.getByText("1 lưu vực · Ranh giới tham khảo")).toBeVisible();
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  await expect(page.getByText(/Mưa PDIR‑Now.*0 mm.*Silver/)).toBeVisible();
  await expect(page.getByText("52,3 km²")).toBeVisible();
  await expect(page.getByText("Mốc này chưa có đánh giá đã công bố.")).toBeVisible();
});

test("Replay chart keeps selected basin and removes assessment at a missing slot", async ({ page }) => {
  const run = {
    replay_run_id: "replay-chart", flood_event_id: "event", event_revision: 1, spatial_scope_id: scope,
    timeline_start: time, timeline_end: "2025-07-26T21:00:00Z",
  };
  const assessment = {
    window_hours: 3, rainfall_mm: 7, excess_rainfall_mm: 1, runoff_mm: 0, cn_selected: 71,
    priority_level: "MONITOR", data_status: "OK", calibration_status: "experimental", reason_codes: [],
  };
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [run] } }));
  await page.route("**/api/v1/replays/replay-chart/slots", (route) => route.fulfill({ json: { run, slots: [
    { slot_index: 0, slot_time: time, data_status: "OK",
      release_refs: [{ release_id: releaseId, product_view: "CURRENT", target_time: time }] },
    { slot_index: 1, slot_time: gap, data_status: "NO_DATA", release_refs: [] },
  ] } }));
  await page.route("**/api/v1/replays/replay-chart/basins/*", (route) => route.fulfill({ json: {
    replay_run_id: run.replay_run_id, basin_id: basin, slots: [
      { slot_index: 0, slot_time: time, data_status: "OK", release_id: releaseId, windows: [assessment] },
      { slot_index: 1, slot_time: gap, data_status: "NO_DATA", release_id: null, windows: [] },
    ],
  } }));
  await page.route("**/api/v1/impact/releases/" + releaseId, (route) => route.fulfill({ json: {
    status: "PUBLISHED", release: {
      release_id: releaseId, scope_id: scope, run_mode: "retrospective", product_view: "CURRENT",
      target_times: [time], published_at: time, freshness_deadline: gap, basin_version: version,
    },
  } }));
  await page.route("**/api/v1/map/layers/basins?*", (route) => route.fulfill({ json: {
    ...base, release_id: releaseId, target_time: time, status: "PUBLISHED",
  } }));
  await page.route("**/api/v1/map/layers/basins/base?*", (route) => route.fulfill({ json: base }));
  await page.route("**/api/v1/impact/basins/*", (route) => route.fulfill({ json: {
    release_id: releaseId, target_time: time, status: "PUBLISHED", assessments: [assessment],
    missing_window_hours: [1, 6], impact: { basin_id: basin, impact_status: "NOT_FLAGGED" },
  } }));
  await page.goto("/");
  const dropdown = page.getByRole("combobox", { name: "Chọn lưu vực" });
  await dropdown.selectOption(basin);
  const plot = page.getByRole("region", { name: "Biểu đồ diễn biến hồi cứu" });
  await expect(plot.getByText("Runoff bề mặt 0 mm")).toBeVisible();
  await plot.getByRole("button", { name: /Thiếu đánh giá/ }).click();
  await expect(plot.getByText("Mốc này chưa có release hồi cứu.")).toBeVisible();
  await expect(dropdown).toHaveValue(basin);
  await expect(page.getByText("Tác động tiềm năng")).toHaveCount(0);
});

test("the 12-hour Replay shows every label and keeps midnight gaps selectable", async ({ page }) => {
  const clock = Date.parse("2025-07-26T12:00:00Z");
  const run = {
    replay_run_id: "replay-12h", spatial_scope_id: scope, event_revision: 1, flood_event_id: "event",
    timeline_start: new Date(clock).toISOString(), timeline_end: new Date(clock + 12 * 3600000).toISOString(),
  };
  const slots = Array.from({ length: 12 }, (_, slot_index) => ({
    slot_index, slot_time: new Date(clock + slot_index * 3600000).toISOString(),
    data_status: "NO_DATA", release_refs: [], counts: null,
  }));
  await page.route("**/api/v1/replays?*", route => route.fulfill({ json: { runs: [run] } }));
  await page.route("**/api/v1/replays/replay-12h/slots", route => route.fulfill({ json: { run, slots } }));
  await page.route("**/api/v1/replays/replay-12h/priority-trend", route =>
    route.fulfill({ json: { replay_run_id: run.replay_run_id, slots } }));
  await page.goto("/?replay=replay-12h");
  const timeline = page.getByRole("region", { name: "Timeline phát lại" });
  await expect(timeline.getByRole("button", { name: /^Tới/ })).toHaveCount(12);
  for (const tick of await timeline.getByRole("button", { name: /^Tới/ }).all()) {
    await expect(tick).toHaveText(/^\d\d:\d\d/);
  }
  await timeline.getByRole("button", { name: /Tới 00:00.*Thiếu dữ liệu/ }).click();
  await expect(timeline.getByRole("slider", { name: "Tua timeline" })).toHaveValue("5");
});

test("trial map and KPI filter use one data revision without a Gold release", async ({ page }) => {
  const other = "4120068010";
  const trialBase = {
    ...base,
    features: [
      { ...feature, properties: { ...feature.properties, priority_level: "NOT_FLAGGED", data_status: "OK" } },
      { ...feature, id: other, properties: { ...feature.properties, basin_id: other, priority_level: "PRIORITY_REVIEW", data_status: "OK" } },
    ],
  };
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: trialBase }));
  await page.route("**/api/v1/live/threshold-map?*", route => {
    const target_time = new URL(route.request().url()).searchParams.get("demo_target");
    return route.fulfill({ json: {
      status: "EXPERIMENTAL", publication: "DEMO", scope_id: scope, basin_version: version,
      target_time, threshold_version: "trial", revision: "rev-1",
      levels: { [basin]: "PRIORITY_REVIEW", [other]: "NO_DATA" },
    } });
  });
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: { basin_ids: [], sources: [] } }));
  await page.goto("/?mode=live&threshold_demo=2025-07");
  await expect(page.getByRole("group", { name: "Chú giải bản đồ" }).or(page.locator(".legend")).first())
    .toContainText(/Ưu tiên rà soát\s*1/);
  const kpi = page.getByRole("region", { name: "Lọc theo mức ưu tiên" });
  await kpi.getByRole("button", { name: /Ưu tiên rà soát/ }).click();
  await expect(page.locator(".rank-list").getByRole("button")).toHaveCount(1);
  await expect(page.locator(".rank-list")).toContainText(basin);
  await expect(page.locator(".rank-list")).not.toContainText(other);
});

test("a Live revision replaces the trial map, legend and ranking together while Gold is published", async ({ page }) => {
  let revision = 1;
  let notify = () => {};
  const event = new Promise<void>(resolve => { notify = resolve; });
  const published = {
    ...base, release_id: releaseId, target_time: time, status: "PUBLISHED",
    features: [{ ...feature, properties: { ...feature.properties, priority_level: "NOT_FLAGGED", data_status: "OK" } }],
  };
  await page.route("**/api/v1/impact/releases/latest?*", route => route.fulfill({ json: {
    status: "PUBLISHED", release: {
      release_id: releaseId, scope_id: scope, run_mode: "operational", product_view: "CURRENT",
      target_times: [time], published_at: time, freshness_deadline: "2099-01-01T00:00:00Z", basin_version: version,
    },
  } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: published }));
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: { basin_ids: [], sources: [] } }));
  await page.route("**/api/v1/live/grid/events?*", async route => {
    await event;
    await route.fulfill({ contentType: "text/event-stream", body:
      "event: live_assessment.updated\ndata: " + JSON.stringify({ scope_id: scope, revision: "rev-2" }) + "\n\n",
    });
  });
  await page.route("**/api/v1/live/threshold-map?*", route => route.fulfill({ json: {
    status: "EXPERIMENTAL", publication: "DEMO", scope_id: scope, basin_version: version,
    target_time: new URL(route.request().url()).searchParams.get("demo_target"), threshold_version: "trial",
    revision: `rev-${revision}`, levels: { [basin]: revision === 1 ? "PRIORITY_REVIEW" : "MONITOR" },
  } }));
  await page.goto("/?mode=live&threshold_demo=2025-07");
  const kpi = page.getByRole("region", { name: "Lọc theo mức ưu tiên" });
  const legend = page.locator(".legend");
  try {
    await expect(legend).toContainText(/Ưu tiên rà soát\s*1/);
    await expect(kpi.getByRole("button", { name: /Ưu tiên rà soát\s*1/ })).toBeVisible();
  } finally {
    revision = 2;
    notify();
  }
  await expect(legend).toContainText(/Theo dõi\s*1/);
  await kpi.getByRole("button", { name: /Theo dõi\s*1/ }).click();
  await expect(page.locator(".rank-list").getByRole("button")).toHaveCount(1);
  await expect(page.locator(".rank-list")).toContainText(basin);
  await kpi.getByRole("button", { name: /Không gắn cờ/ }).click();
  await expect(page.locator(".rank-list").getByRole("button")).toHaveCount(0);
});

test("a delayed Live trial response cannot replace the selected demo hour", async ({ page }) => {
  let finishOld: () => void = () => undefined;
  const oldResponse = new Promise<void>(resolve => { finishOld = resolve; });
  let requests = 0;
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: base }));
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: { basin_ids: [], sources: [] } }));
  await page.route("**/api/v1/live/threshold-map?*", async route => {
    const target_time = new URL(route.request().url()).searchParams.get("demo_target");
    const old = ++requests === 1;
    if (old) await oldResponse;
    await route.fulfill({ json: {
      status: "EXPERIMENTAL", publication: "DEMO", scope_id: scope, basin_version: version,
      target_time, threshold_version: "trial", revision: old ? "old" : "current",
      levels: { [basin]: old ? "PRIORITY_REVIEW" : "MONITOR" },
    } }).catch((error) => { if (!old) throw error; });
  });
  await page.goto("/?mode=live&threshold_demo=2025-07");
  try {
    await expect.poll(() => requests).toBe(1);
    await page.getByRole("combobox", { name: "Mốc mô phỏng ngưỡng Live" }).selectOption("21");
    await expect(page.locator(".legend")).toContainText(/Theo dõi\s*1/);
  } finally {
    finishOld();
  }
  const kpi = page.getByRole("region", { name: "Lọc theo mức ưu tiên" });
  await expect(kpi.getByRole("button", { name: /Theo dõi\s*1/ })).toBeVisible();
  await expect(page.locator(".legend")).not.toContainText(/Ưu tiên rà soát\s*1/);
});
