import { expect, test } from "@playwright/test";

test("expanded basin history keeps distinct thresholds, units and missing readings", async ({ page }) => {
  const basin = "4120068000";
  const time = "2025-07-26T19:00:00Z";
  const end = "2025-07-26T20:00:00Z";
  const run = {
    replay_run_id: "test-run",
    spatial_scope_id: "basins-2c75c47118ca1bb22cf92dbd",
    timeline_start: time,
    timeline_end: end,
    flood_event_id: "test-event",
    event_revision: 1,
  };
  const ref = { release_id: "test-release", product_view: "CURRENT", target_time: time };
  const slot = { slot_index: 0, slot_time: time, data_status: "PARTIAL", release_refs: [ref] };
  const metric = {
    window_hours: 3,
    rainfall_mm: 9,
    excess_rainfall_mm: 0,
    runoff_mm: null,
    cn_selected: 81,
    cn_base: 81,
    cn_fallback: true,
    soil_moisture_at_event_start: null,
    excess_ratio: 0,
    thresholds_mm: { excess_rainfall_mm: 4.5, runoff_mm: 8 },
    weather_sources: { rainfall: ["gsmap"], runoff: [] },
    data_status: "PARTIAL",
    priority_level: "NOT_FLAGGED",
    calibration_status: "experimental",
    reason_codes: [],
  };
  const responses: Record<string, unknown> = {
    replays: { runs: [run] },
    "replays/test-run/slots": { run, slots: [slot] },
    ["replays/test-run/basins/" + basin]: {
      replay_run_id: run.replay_run_id,
      basin_id: basin,
      slots: [{ ...slot, ...ref, windows: [metric] }],
    },
    "impact/releases/test-release": {
      status: "PUBLISHED",
      release: {
        ...ref,
        run_mode: "retrospective",
        scope_id: run.spatial_scope_id,
        target_times: [time],
        basin_version: "v1",
        published_at: time,
        freshness_deadline: end,
      },
    },
    "map/layers/basins": {
      ...ref,
      status: "PUBLISHED",
      type: "FeatureCollection",
      features: [
        {
          type: "Feature",
          id: basin,
          properties: { basin_id: basin, ...metric },
          geometry: {
            type: "Polygon",
            coordinates: [
              [
                [103.9, 21.3],
                [104.2, 21.3],
                [104.2, 21.5],
                [103.9, 21.3],
              ],
            ],
          },
        },
      ],
    },
    ["impact/basins/" + basin]: {
      ...ref,
      status: "PUBLISHED",
      assessments: [metric],
      impact: { basin_id: basin, impact_status: "UNKNOWN" },
      missing_window_hours: [1, 6],
    },
  };
  await page.route("**/api/v1/**", (route) => {
    const path = new URL(route.request().url()).pathname.slice("/api/v1/".length);
    return route.fulfill(responses[path] ? { json: responses[path] } : { status: 404 });
  });
  await page.goto("/?replay=test-run");
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const panel = page.getByRole("complementary", { name: "Chi tiết lưu vực" });
  await expect(panel.getByText(/CN dự phòng/)).toBeVisible();
  await panel.getByText("Nguồn và độ phủ thời tiết").click();
  await expect(panel.getByText(/GSMaP/).first()).toBeVisible();
  await page.getByRole("button", { name: "Phóng to biểu đồ" }).click();
  const chart = page.getByRole("dialog");
  await expect(chart.locator("canvas").first()).toBeVisible();
  await expect(chart.getByText("Mưa dư SCS–CN 0 mm")).toBeVisible();
  await expect(chart.getByText("Runoff bề mặt Thiếu dữ liệu")).toBeVisible();
  await expect(chart.getByText("Ngưỡng mưa dư 4,5 mm")).toBeVisible();
  await expect(chart.getByText("Ngưỡng runoff 8 mm")).toBeVisible();
  await chart.getByRole("button", { name: "Độ ẩm đất" }).click();
  await expect(chart.getByText("Độ ẩm đầu đợt Thiếu dữ liệu")).toBeVisible();
  await chart.getByRole("button", { name: "Curve Number" }).click();
  await expect(chart.getByText("CN chọn 81", { exact: true })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(chart).toHaveCount(0);
});
