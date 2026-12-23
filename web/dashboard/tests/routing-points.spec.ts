import { expect, test } from "@playwright/test";

test("selects a named remote settlement, shows its connector, and explains the detour", async ({ page }) => {
  const target_time = "2025-07-26T19:00:00Z";
  const release_id = "history-route-points";
  const scope_id = "basins-2c75c47118ca1bb22cf92dbd";
  await page.route("**/api/v1/impact/releases/" + release_id, route => route.fulfill({ json: {
    status: "PUBLISHED", release: {
      release_id, scope_id, target_times: [target_time], run_mode: "retrospective", product_view: "CURRENT",
      published_at: target_time, freshness_deadline: target_time, basin_version: "basin-v1",
    },
  } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: {
    type: "FeatureCollection", features: [], release_id, target_time, status: "PUBLISHED",
  } }));
  await page.route("**/api/v1/routing/release-points?*", route => route.fulfill({ json: {
    release_id, target_time, points: [
      { access_point_id: "remote", name: "Bản Phù Yên", point_type: "settlement",
        coordinates: [104.65, 21.2], automatic_snap: true, from_settlement_catalog: true },
      { access_point_id: "unnamed", name: "Điểm chưa có tên", point_type: "settlement",
        coordinates: [104.65, 21.204], has_source_name: false },
      { access_point_id: "clinic", name: "Bệnh viện Phù Yên", point_type: "facility",
        coordinates: [104.652, 21.201], is_verified_evacuation_site: true },
    ],
  } }));
  await page.route("**/api/v1/routing/release-compare", route => {
    const query = route.request().postDataJSON();
    expect(query).toMatchObject({ origin: { longitude: 104.65, latitude: 21.2 }, destination: "clinic" });
    const main = {
      length_m: 750, travel_time_s: 300, warning_distance_m: 20,
      geometry: { type: "MultiLineString", coordinates: [[[104.65, 21.198], [104.652, 21.201]]] },
    };
    return route.fulfill({ json: {
      ...query, status: "OK", routing_basis: "experimental", main_matches_baseline: true,
      pins: { origin: {
        original_coordinates: [104.65, 21.2], coordinates: [104.65, 21.198],
        connection_kind: "STRAIGHT_LINE", distance_m: 215,
      } },
      risk_aware: main, baseline: main, alternative: null,
      detour: { ...main, length_m: 910, travel_time_s: 420, warning_distance_m: 60, non_main_distance_m: 440 },
    } });
  });
  await page.goto("/?release=" + release_id);
  await page.getByRole("button", { name: "Cài đặt tài khoản" }).click();
  await page.getByRole("button", { name: "Cán bộ điều phối", exact: true }).click();
  await page.getByRole("button", { name: "Điều phối di chuyển", exact: true }).click();
  await page.getByText("Danh sách điểm đi").click();
  await page.getByRole("searchbox", { name: "Tìm điểm đi theo tên" }).fill("phu yen");
  await page.getByRole("combobox", { name: "Điểm đi từ danh sách" }).selectOption("remote");
  await page.getByText("Danh sách điểm đến").click();
  await page.getByRole("combobox", { name: "Điểm đến từ danh sách" }).selectOption("clinic");
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/215 m theo đường thẳng/)).toBeVisible();
  await expect(page.getByText("Tuyến chính trùng với tuyến ngắn nhất theo quãng đường ở mốc này.")).toBeVisible();
  await expect(page.getByText(/440 m ngoài tuyến chính.*thêm 160 m.*lâu hơn 2 phút.*thêm 40 m qua vùng cảnh báo/)).toBeVisible();
});
