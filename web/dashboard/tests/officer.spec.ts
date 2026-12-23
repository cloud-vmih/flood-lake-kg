import { expect, test, type Page } from "@playwright/test";

const scope = "basins-2c75c47118ca1bb22cf92dbd";
const target = "2025-07-27T02:00:00Z";
const release = {
  release_id: "officer-release", scope_id: scope, run_mode: "operational", product_view: "CURRENT",
  target_times: [target], published_at: target, freshness_deadline: "2099-07-27T03:00:00Z",
  basin_version: "basin-version", graph_version: "graph-version",
};
const event = {
  flood_event_id: "flood-officer", event_revision: 1, event_type: "flash_flood", start_time: target,
  end_time: null, time_precision: "day", admin_id: "xa-muong", footprint_verified: false, basins: 1,
};
const feature = {
  type: "Feature", properties: { basin_id: "100", priority_level: "PRIORITY_REVIEW", data_status: "OK" },
  geometry: { type: "Polygon", coordinates: [[[103.9, 21.3], [104.2, 21.3], [104.2, 21.5], [103.9, 21.3]]] },
};

async function mockDashboard(page: Page, published: boolean) {
  await page.route("**/api/v1/impact/releases/latest?*", route => route.fulfill({
    json: published ? { status: "PUBLISHED", release } : { status: "NO_DATA", release: null },
  }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: {
    type: "FeatureCollection", features: [feature], release_id: release.release_id,
    target_time: target, status: "PUBLISHED", window_hours: 3,
  } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    type: "FeatureCollection", features: [feature], basin_version: release.basin_version, scope_id: scope,
  } }));
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: { basin_ids: ["100"], sources: [] } }));
  await page.route("**/api/v1/live/grid/events?*", route => route.fulfill({ contentType: "text/event-stream", body: ": heartbeat\n\n" }));
  await page.route("**/api/v1/live/impact?*", route => route.fulfill({ status: 404, json: {} }));
  await page.route("**/api/v1/events?*", route => route.fulfill({ json: { events: [event], truncated: false } }));
  await page.route("**/api/v1/events/flood-officer?*", route => route.fulfill({ json: { event, basins: [], evidence: [] } }));
  await page.route("**/api/v1/impact/basins/100?*", route => route.fulfill({ json: {
    release_id: release.release_id, target_time: target, impact: { facility_count: 2 }, assessments: [],
  } }));
  await page.goto("/dieu-phoi");
}

test("cán bộ đọc thống kê xã, mở lưu vực và xuất CSV đúng bản công bố", async ({ page }) => {
  await page.route("**/api/v1/officer/briefing?*", route => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.get("release_id")).toBe(release.release_id);
    expect(params.get("target_time")).toBe(target);
    return route.fulfill({ json: {
      release_id: release.release_id, target_time: target, admin_snapshot: "123", admin_is_release_pinned: true,
      rows: [{
        admin_id: "xa-muong", name: "Xã Mường Chanh", basin_ids: ["100"], priority_basin_ids: ["100"],
        priority_count: 1, monitor_count: 0, unknown_count: 0, not_flagged_count: 0,
      }],
    } });
  });
  await page.route("**/api/v1/officer/accessibility?*", route => route.fulfill({ json: {
    release_id: release.release_id, target_time: target,
    rows: [{ destination_group: "healthcare", vehicle_profile_id: "car", access_status: "DETOUR",
      settlement_count: 4, compared_eta_count: 3, median_delta_travel_time_s: 120 }],
  } }));
  await mockDashboard(page, true);
  const panel = page.getByRole("region", { name: "Tổng hợp nguy cơ và tác động" });
  const area = panel.getByRole("button", { name: /Xã Mường Chanh/ });
  await expect(area).toBeVisible();
  await area.click();
  await expect(panel.getByRole("region", { name: "Phơi nhiễm của lưu vực đã chọn" })).toBeVisible();
  await expect(panel.getByRole("link", { name: "Xuất báo cáo theo xã/phường (CSV)" }))
    .toHaveAttribute("href", "/api/v1/officer/briefing.csv?release_id=officer-release&target_time=" + encodeURIComponent(target));
  await expect(panel.getByRole("region", { name: "Khả năng tiếp cận" }))
    .toContainText("Chênh ETA trung vị +2 phút (3 điểm có đủ ETA)");
  await expect(panel.getByRole("region", { name: "Sự kiện lũ đã ghi nhận" })).toContainText("Lũ quét");
});

test("cán bộ xem sự kiện lịch sử trong khi chưa có bản công bố Live", async ({ page }) => {
  await mockDashboard(page, false);
  const panel = page.getByRole("region", { name: "Tổng hợp nguy cơ và tác động" });
  await expect(panel.getByRole("button", { name: "Xuất báo cáo CSV" })).toBeDisabled();
  await expect(panel.getByRole("region", { name: "Khả năng tiếp cận" })).toContainText("trước và sau");
  await panel.getByRole("region", { name: "Sự kiện lũ đã ghi nhận" }).getByRole("button", { name: /Lũ quét/ }).click();
  await expect(page.getByRole("region", { name: "Sự kiện lũ lịch sử" })).toBeVisible();
  await expect(page.getByText("Chưa xác minh ranh giới vùng ảnh hưởng")).toBeVisible();
});
