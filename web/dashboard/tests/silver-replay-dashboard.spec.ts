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
  await expect(page.getByText("1 lưu vực · Ranh giới Silver")).toBeVisible();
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
