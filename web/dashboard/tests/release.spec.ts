import { expect, test } from "@playwright/test";

const target = "2025-07-26T19:00:00Z";
const historical = {
  release_id: "history-1",
  scope_id: "basins-2c75c47118ca1bb22cf92dbd",
  run_mode: "retrospective",
  product_view: "CURRENT",
  target_times: [target],
  published_at: "2026-12-13T00:00:00Z",
  freshness_deadline: "2025-07-26T21:00:00Z",
  basin_version: "basin-v1",
};

test.beforeEach(async ({ page }) => {
  await page.route("**/api/v1/map/layers/basins/base?*", (route) =>
    route.fulfill({ json: { type: "FeatureCollection", basin_version: "basin-v1", features: [] } }));
  await page.route("**/api/v1/live/grid?*", (route) =>
    route.fulfill({ json: { basin_ids: [], sources: [] } }));
});

test("Live routing explains missing assessments and opens the historical route on request", async ({ page }) => {
  const requests: string[] = [];
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/live/impact?*", route => route.fulfill({ status: 404 }));
  await page.route("**/api/v1/replays?*", route => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/impact/releases/history-1", route =>
    route.fulfill({ json: { status: "PUBLISHED", release: historical } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: {
    type: "FeatureCollection", release_id: historical.release_id, target_time: target, status: "PUBLISHED",
    features: [],
  } }));
  await page.route("**/api/v1/routing/release-points?*", route => {
    requests.push(new URL(route.request().url()).searchParams.get("release_id") ?? "");
    return route.fulfill({ json: { release_id: historical.release_id, target_time: target, points: [] } });
  });
  await page.goto("/routing?mode=live&release=history-1");
  const panel = page.getByRole("region", { name: "Định tuyến theo mốc hiện tại" });
  await expect(panel.getByRole("status")).toContainText("Chưa có đánh giá Live còn hiệu lực");
  expect(requests).toEqual([]);
  await panel.getByRole("button", { name: "Xem tuyến theo mốc hồi cứu" }).click();
  await expect(page.getByRole("button", { name: "Phát lại lịch sử" })).toHaveAttribute("aria-pressed", "true");
  await expect(panel.getByRole("button", { name: "Chọn điểm đi trên bản đồ" })).toBeVisible();
  await expect.poll(() => requests).toEqual([historical.release_id]);
});

test("shows basin details from the displayed release and keeps Live separate", async ({ page }) => {
  let history = historical;
  await page.route("**/api/v1/replays?*", async (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/impact/releases/latest?*", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    await route.fulfill({ json: params.get("run_mode") === "retrospective"
      ? { status: "PUBLISHED", release: history }
      : { status: "NO_DATA", release: null } });
  });
  await page.route("**/api/v1/impact/releases/history-1", async (route) => {
    await route.fulfill({ json: { status: "PUBLISHED", release: historical } });
  });
  await page.route("**/api/v1/map/layers/basins?*", async (route) => {
    expect(new URL(route.request().url()).searchParams.get("release_id")).toBe("history-1");
    await route.fulfill({ json: {
      type: "FeatureCollection", release_id: "history-1", target_time: target, status: "PUBLISHED",
      features: [{
        type: "Feature", id: "4120068000",
        geometry: {
          type: "Polygon",
          coordinates: [[[103.9, 21.3], [104.2, 21.3], [104.2, 21.5], [103.9, 21.3]]],
        },
        properties: {
          basin_id: "4120068000", impact_status: "UNKNOWN", priority_level: "NOT_FLAGGED", data_status: "PARTIAL",
        },
      }],
    } });
  });
  await page.route("**/api/v1/impact/basins/4120068000?*", async (route) => {
    const params = new URL(route.request().url()).searchParams;
    expect(params.get("release_id")).toBe("history-1");
    expect(params.get("target_time")).toBe(target);
    await route.fulfill({ json: {
      release_id: "history-1", target_time: target, status: "PUBLISHED",
      impact: { basin_id: "4120068000", impact_status: "UNKNOWN", reason_codes: [] },
      assessments: [{
        window_hours: 3, rainfall_mm: 21.5, data_status: "PARTIAL", priority_level: "NOT_FLAGGED",
        calibration_status: "experimental", reason_codes: [],
      }],
      missing_window_hours: [1, 6],
    } });
  });
  await page.goto("/?release=history-1");
  await expect(page.getByTestId("target-time")).toContainText("02:00");
  await expect(page.locator(".maplibregl-canvas")).toBeVisible();
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption("4120068000");
  await expect(page.getByRole("heading", { name: "Lưu vực 4120068000" })).toBeVisible();
  await expect(page.getByText("21,5 mm")).toBeVisible();
  await expect(page.getByRole("complementary").getByText("Thiếu dữ liệu")).toBeVisible();
  await page.getByRole("button", { name: "6 giờ" }).click();
  await expect(page.getByText("Bản công bố này chưa có đánh giá 6 giờ.")).toBeVisible();
  await page.getByRole("button", { name: "Trực tiếp" }).click();
  await expect(page.getByText("Chưa có release Live cho Sơn La.")).toBeVisible();
  await expect(page.getByRole("heading", { name: "Lưu vực 4120068000" })).toHaveCount(0);
  history = { ...historical, release_id: "history-2" };
  const reload = page.waitForResponse((response) =>
    new URL(response.url()).pathname === "/api/v1/impact/releases/history-1",
  );
  await page.getByRole("button", { name: "Phát lại lịch sử" }).click();
  await reload;
  await expect(page.getByTestId("target-time")).toContainText("02:00");
});

test("a missing replay hour clears the previous release and the player pauses", async ({ page }) => {
  const replay = {
    replay_run_id: "replay-1", spatial_scope_id: historical.scope_id,
    timeline_start: target, timeline_end: "2025-07-26T22:00:00Z",
  };
  const times = [target, "2025-07-26T20:00:00Z", "2025-07-26T21:00:00Z"];
  let mapRequests = 0;
  const basin = "4120068000";
  const baseFeature = { type: "Feature", properties: { basin_id: basin }, geometry: {
    type: "Polygon", coordinates: [[[103.9, 21.3], [104.2, 21.3], [104.2, 21.5], [103.9, 21.3]]],
  } };
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    type: "FeatureCollection", scope_id: historical.scope_id, basin_version: historical.basin_version,
    features: [baseFeature],
  } }));
  await page.route("**/api/v1/map/rain?*", route => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get("target_time")).toBe(times[1]);
    expect(query.get("historical")).toBe("true");
    expect(query.has("release_id")).toBe(false);
    return route.fulfill({ json: {
      source: "era5_rain", basin_version: historical.basin_version, status: "SILVER",
      values: { [basin]: 8 }, window_start: times[0], window_end: times[1],
    } });
  });
  await page.route("**/api/v1/replays?*", async (route) => route.fulfill({ json: { runs: [replay] } }));
  await page.route("**/api/v1/replays/replay-1/slots", async (route) => route.fulfill({ json: {
    run: replay,
    slots: times.map((time, index) => ({
      slot_index: index, slot_time: time, data_status: index === 0 ? "OK" : "NO_DATA",
      release_refs: index === 0 ? [{
        release_id: "history-1", target_time: time, product_view: "CURRENT",
      }] : [],
    })),
  } }));
  await page.route("**/api/v1/impact/releases/history-1", async (route) => {
    await route.fulfill({ json: { status: "PUBLISHED", release: historical } });
  });
  await page.route("**/api/v1/map/layers/basins?*", async (route) => {
    mapRequests += 1;
    await route.fulfill({ json: {
      type: "FeatureCollection", release_id: "history-1", target_time: target,
      status: "PUBLISHED", features: [],
    } });
  });
  await page.goto("/");
  await expect(page.getByText("0 lưu vực", { exact: false })).toBeVisible();
  await page.getByRole("button", { name: "Phát", exact: true }).click();
  await page.getByRole("button", { name: "Tạm dừng" }).click();
  await expect(page.getByText("Mốc 1/3")).toBeVisible();
  await page.getByRole("button", { name: "Mốc sau" }).click();
  await expect(page.getByTestId("target-time")).toContainText("03:00");
  await expect(page.getByText("Giờ này chưa có release hồi cứu.")).toBeVisible();
  await page.getByRole("button", { name: "Mưa đã qua" }).click();
  await expect(page.locator(".map-caption")).toContainText("Mưa ERA5-Land");
  await expect(page.locator(".map-caption")).toContainText("1/1 lưu vực có dữ liệu");
  expect(mapRequests).toBe(1);
});

test("an empty replay catalogue does not fall back to an arbitrary retrospective release", async ({ page }) => {
  let releasesRequested = 0;
  await page.route("**/api/v1/replays?*", async (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/impact/releases/latest?*", async (route) => {
    releasesRequested += 1;
    await route.fulfill({ json: { status: "PUBLISHED", release: historical } });
  });
  await page.goto("/");
  await expect(page.getByText("Chưa có timeline hồi cứu dùng GSMaP Standard hoặc ERA5-Land.")).toBeVisible();
  expect(releasesRequested).toBe(0);
});

test("routes on the current map with both snapped pins and clears the previous hour", async ({ page }) => {
  const next = "2025-07-26T20:00:00Z";
  let includeDetour = false;
  await page.route("**/api/v1/impact/releases/history-1", async (route) => {
    await route.fulfill({ json: { status: "PUBLISHED", release: { ...historical, target_times: [target, next] } } });
  });
  await page.route("**/api/v1/map/layers/basins?*", async (route) => {
    const request = new URL(route.request().url());
    await route.fulfill({ json: {
      type: "FeatureCollection", features: [], release_id: "history-1",
      target_time: request.searchParams.get("target_time"), status: "PUBLISHED",
    } });
  });
  await page.route("**/api/v1/routing/release-points?*", async (route) => {
    const request = new URL(route.request().url());
    const points = request.searchParams.get("target_time") === target ? [
      { access_point_id: "origin-1", name: "Phù Yên", point_type: "settlement",
        is_simulation_destination: true, from_settlement_catalog: true, coordinates: [104.65, 21.2] },
      { access_point_id: "destination-1", name: "Bệnh viện Phù Yên", point_type: "facility",
        is_simulation_destination: true, coordinates: [104.652, 21.201] },
    ] : [];
    await route.fulfill({ json: {
      release_id: "history-1", target_time: request.searchParams.get("target_time"), points,
    } });
  });
  await page.route("**/api/v1/routing/release-compare", async (route) => {
    const query = route.request().postDataJSON();
    expect(query).toEqual({
      release_id: "history-1", target_time: target, origin: "origin-1", destination: "destination-1",
    });
    await route.fulfill({ json: {
      ...query, status: "OK", routing_basis: "experimental", alternative: null,
      alternative_reason: "NO_MEASURABLE_IMPROVEMENT",
      detour: includeDetour ? {
        length_m: 328, travel_time_s: 56,
        geometry: { type: "MultiLineString", coordinates: [[[104.65, 21.2], [104.65, 21.201], [104.652, 21.201]]] },
      } : null,
      risk_aware: {
        length_m: 219, travel_time_s: 38, warning_distance_m: 43, priority_review_distance_m: 12,
        geometry: { type: "MultiLineString", coordinates: [[[104.65, 21.2], [104.652, 21.201]]] },
      },
    } });
  });
  await page.goto("/?release=history-1&target=" + encodeURIComponent(target));
  await page.getByRole("button", { name: "Cài đặt tài khoản" }).click();
  await page.getByRole("button", { name: "Cán bộ điều phối", exact: true }).click();
  await page.getByRole("button", { name: "Điều phối di chuyển", exact: true }).click();
  await page.getByRole("button", { name: "Chọn điểm đi trên bản đồ" }).click();
  await page.getByRole("button", { name: "Chọn trên bản đồ Phù Yên", exact: true }).click();
  await page.getByRole("button", { name: "Chọn điểm đến trên bản đồ" }).click();
  await page.getByRole("button", { name: "Chọn trên bản đồ Bệnh viện Phù Yên", exact: true }).click();
  await expect(page.getByRole("img", { name: "Điểm đi Phù Yên" })).toBeVisible();
  await expect(page.getByRole("img", { name: "Điểm đến Bệnh viện Phù Yên" })).toBeVisible();
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/219 m/)).toBeVisible();
  await expect(page.getByText("43 m qua lưu vực cảnh báo · 12 m ở mức ưu tiên rà soát")).toBeVisible();
  await expect(page.getByText("Chưa tìm được tuyến thay thế cho mốc này.")).toBeVisible();
  await expect(page.getByText("Chưa tìm được tuyến giảm đủ chiều dài đoạn dốc.")).toBeVisible();
  includeDetour = true;
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText("Tuyến vòng", { exact: true })).toBeVisible();
  await expect(page.getByText(/328 m/)).toBeVisible();
  await expect(page.getByText("Chưa tìm được tuyến thay thế cho mốc này.")).toHaveCount(0);
  await page.getByRole("combobox", { name: "Giờ hồi cứu" }).selectOption(next);
  await expect(page.getByText("Mốc này chưa có đủ điểm đi và điểm đến đã nối vào mạng đường.")).toBeVisible();
  await expect(page.getByRole("img", { name: "Điểm đi Phù Yên" })).toHaveCount(0);
  await expect(page.getByRole("img", { name: "Điểm đến Bệnh viện Phù Yên" })).toHaveCount(0);
  await expect(page.getByText(/219 m/)).toHaveCount(0);
  await expect(page.getByText(/328 m/)).toHaveCount(0);
});

test("Live routes use the impact revision and keep A/B when that exact set is published", async ({ page }) => {
  const scope = historical.scope_id;
  const hour = new Date(Math.floor(Date.now() / 3600000) * 3600000).toISOString();
  const expiry = new Date(Date.now() + 3600000).toISOString();
  const revision = "a".repeat(64);
  const preview = { scope_id: scope, target_time: hour, revision, expires_at: expiry,
    graph_version: "graph-1", basin_version: "basin-v1", preview_id: `live-preview-${revision}`,
    result_stage: "PROVISIONAL", assessment_set_id: "assessment-match",
    priorities: { "11": { priority_level: "MONITOR", data_status: "OK" } },
    basins: { "11": { impact_status: "POTENTIAL_EXPOSURE", facility_count: 9 } } };
  const points = [
    { access_point_id: "A", name: "Phù Yên", point_type: "settlement",
      from_settlement_catalog: true, coordinates: [104.65, 21.2] },
    { access_point_id: "B", name: "Bệnh viện Phù Yên", point_type: "facility",
      is_verified_evacuation_site: true, coordinates: [104.652, 21.201] },
  ];
  const geometry = { type: "FeatureCollection", features: [{
    type: "Feature", properties: { basin_id: "11" },
    geometry: { type: "Polygon", coordinates: [[[104.6, 21.1], [104.7, 21.1], [104.7, 21.3], [104.6, 21.1]]] },
  }] };
  let matched = false;
  const matches = () => matched ? "gold-match" : "same-hour-other-set";
  const path = (length_m: number) => ({
    status: "OK", origin: "A", destination: "B", graph_version: "graph-1",
    risk_aware: { length_m, travel_time_s: 65, geometry: {
      type: "MultiLineString", coordinates: [[[104.65, 21.2], [104.652, 21.201]]],
    } },
  });
  await page.route("**/api/v1/impact/releases/latest?*", route => route.fulfill({ json: {
    status: "PUBLISHED", release: {
      ...historical, release_id: matches(), run_mode: "operational", target_times: [hour], freshness_deadline: expiry,
      graph_version: preview.graph_version, assessment_set_ids: [matched ? preview.assessment_set_id : "other"],
    },
  } }));
  await page.route("**/api/v1/map/layers/basins?*", route => route.fulfill({ json: {
    ...geometry, release_id: new URL(route.request().url()).searchParams.get("release_id"),
    target_time: hour, status: "PUBLISHED", window_hours: 3,
  } }));
  await page.route("**/api/v1/live/grid/events?*", route => route.fulfill({
    contentType: "text/event-stream", body: `retry: 100\nevent: release.published\ndata: ${JSON.stringify({
      scope_id: scope, release_id: matches(), run_mode: "operational", product_view: "CURRENT",
    })}\n\n`,
  }));
  await page.route("**/api/v1/live/impact?*", route => route.fulfill({ json: preview }));
  await page.route("**/api/v1/live/impact/query", async route => {
    const body = route.request().postDataJSON();
    expect(body.scope_id).toBe(scope);
    expect(body.revision).toBe(revision);
    expect(body.graph_version).toBe(preview.graph_version);
    expect(body.query.target_time).toBe(hour);
    if (body.query.action === "points") return route.fulfill({ json: { ...preview, points } });
    expect(body.query).toMatchObject({ action: "compare", origin: "A", destination: "B" });
    return route.fulfill({ json: { ...path(219), ...preview } });
  });
  await page.route("**/api/v1/routing/release-points?*", route => route.fulfill({ json: {
    release_id: "gold-match", target_time: hour, points,
  } }));
  await page.route("**/api/v1/routing/release-compare", route => {
    expect(route.request().postDataJSON()).toMatchObject({
      release_id: "gold-match", target_time: hour, origin: "A", destination: "B",
    });
    return route.fulfill({ json: { ...path(328), release_id: "gold-match", target_time: hour } });
  });

  await page.goto("/?mode=live");
  await page.getByRole("button", { name: "Cài đặt tài khoản" }).click();
  await page.getByRole("button", { name: "Cán bộ điều phối", exact: true }).click();
  await page.getByRole("button", { name: "Điều phối di chuyển", exact: true }).click();
  await expect(page.getByText("Tuyến tạm", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: "Chọn điểm đi trên bản đồ" }).click();
  await page.getByRole("button", { name: "Chọn trên bản đồ Phù Yên", exact: true }).click();
  await page.getByRole("button", { name: "Chọn điểm đến trên bản đồ" }).click();
  await page.getByRole("button", { name: "Chọn trên bản đồ Bệnh viện Phù Yên", exact: true }).click();
  await page.getByRole("button", { name: "Tìm tuyến" }).click();
  await expect(page.getByText(/219 m/)).toBeVisible();
  matched = true;
  await expect(page.getByText(/328 m/)).toBeVisible({ timeout: 12_000 });
  await expect(page.getByText("Tuyến tạm", { exact: true })).toHaveCount(0);
  await expect(page.getByText(/219 m/)).toHaveCount(0);
});
