import { test, expect } from "@playwright/test";

const target = "2025-07-26T19:00:00Z";
const scope = "basins-2c75c47118ca1bb22cf92dbd";
const basin = "4120068000";
test("GIS workspace fits laptop, keeps timeline accessible and opens a basin from search", async ({ page }, info) => {
  await page.setViewportSize({ width: 1366, height: 768 });
  const run = { replay_run_id: "gis", spatial_scope_id: scope, timeline_start: target };
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [run] } }));
  await page.route("**/api/v1/replays/gis/slots", (route) =>
    route.fulfill({
      json: {
        run,
        slots: [
          {
            slot_time: target,
            slot_index: 0,
            data_status: "OK",
            release_refs: [{ release_id: "gis1", target_time: target, product_view: "CURRENT" }],
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/impact/releases/gis1", (route) =>
    route.fulfill({
      json: {
        status: "PUBLISHED",
        release: {
          release_id: "gis1",
          scope_id: scope,
          run_mode: "retrospective",
          product_view: "CURRENT",
          target_times: [target],
          published_at: target,
          basin_version: "v1",
        },
      },
    }),
  );
  await page.route("**/api/v1/map/layers/basins?*", (route) =>
    route.fulfill({
      json: {
        type: "FeatureCollection",
        release_id: "gis1",
        target_time: target,
        status: "PUBLISHED",
        features: [
          {
            type: "Feature",
            properties: { basin_id: basin, priority_level: "MONITOR", data_status: "OK" },
            geometry: {
              type: "Polygon",
              coordinates: [
                [
                  [103.5, 21],
                  [104, 21],
                  [104, 21.5],
                  [103.5, 21.5],
                  [103.5, 21],
                ],
              ],
            },
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/impact/basins/*?*", (route) => route.fulfill({ json: {
    release_id: "gis1", target_time: target, status: "PUBLISHED", assessments: [], missing_window_hours: [1, 3, 6],
    impact: { basin_id: basin, facility_count: 2, population_estimate: 143, crossing_count: 1, road_length_m: 3200 },
  } }));
  await page.goto("/");
  await expect(page.getByText(/1 lưu vực · Đánh giá/)).toBeVisible();
  await expect(page.locator(".map-stage")).toBeInViewport({ ratio: 0.98 });
  await expect(page.locator(".map-host canvas")).toBeVisible();
  await expect(page.getByRole("region", { name: "Timeline phát lại" })).toBeInViewport({ ratio: 0.98 });
  await expect(page.locator(".workspace-sidebar")).toBeInViewport({ ratio: 0.98 });
  await page.getByRole("button", { name: "Lớp bản đồ" }).click();
  const relief = page.getByRole("checkbox", { name: "Địa hình" });
  await expect(relief).toBeChecked();
  await relief.uncheck();
  await page.keyboard.press("Escape");
  const search = page.getByRole("searchbox", { name: "Tìm lưu vực hoặc địa danh" });
  await search.fill("412006");
  await search.press("Enter");
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("heading", { name: "Lưu vực " + basin })).toBeVisible();
  const settings = page.getByRole("button", { name: "Cài đặt tài khoản" });
  const views = page.getByRole("group", { name: "Góc nhìn nghiệp vụ" });
  const navigation = page.getByRole("navigation", { name: "Màn hình dashboard" });
  const help = navigation.getByRole("button", { name: "Hướng dẫn" });
  await expect(navigation.getByRole("button", { name: "Cài đặt tài khoản" })).toBeVisible();
  expect((await settings.boundingBox())!.y).toBeGreaterThan((await help.boundingBox())!.y);
  await expect(views).toBeHidden();
  await settings.click();
  await expect(views).toBeVisible();
  await views.getByRole("button", { name: "Cán bộ điều phối" }).click();
  const officer = page.getByRole("region", { name: "Tổng hợp nguy cơ và tác động" });
  await expect(officer).toBeVisible();
  await officer.getByRole("button", { name: "Lưu vực", exact: true }).click();
  await officer.getByRole("combobox", { name: /Mức ưu tiên/ }).selectOption("MONITOR");
  await expect(officer).toContainText("1/1 lưu vực phù hợp");
  await expect(page.locator(".map-caption")).toContainText("Đang hiển thị 1/1 lưu vực");
  await expect(page.getByLabel("Chú giải bản đồ")).toContainText("Thống kê toàn tỉnh");
  await expect(officer).toContainText("143 người");
  await expect(officer).toContainText("3,2 km");
  await officer.getByRole("button", { name: "So sánh tuyến sơ tán" }).click();
  await expect(page.getByRole("region", { name: "Định tuyến theo mốc hiện tại" })).toBeVisible();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("button", { name: /Tới 02:00/ })).toHaveAttribute("aria-pressed", "true");
  await settings.click();
  await views.getByRole("button", { name: "Tra cứu người dân" }).click();
  const lookup = page.getByRole("region", { name: "Tra cứu nguy cơ theo địa bàn" });
  await expect(lookup.getByText("Theo dõi", { exact: true })).toBeVisible();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("button", { name: /Tới 02:00/ })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("button", { name: "Phát lại lịch sử" })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("region", { name: "Định tuyến theo mốc hiện tại" })).toHaveCount(0);
  await expect(page.getByRole("navigation", { name: "Màn hình dashboard" })).toHaveCount(0);
  await settings.click();
  await views.getByRole("button", { name: "Khí tượng thủy văn" }).click();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await expect(page.getByRole("button", { name: /Tới 02:00/ })).toHaveAttribute("aria-pressed", "true");
  await search.fill("moc chau");
  await expect(page.getByRole("button", { name: /Mộc Châu/ }).first()).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Về toàn vùng" }).click();
  await page.getByRole("button", { name: "Phóng to bản đồ" }).click();
  await expect(views).toBeHidden();
  await page.keyboard.press("Escape");
  await expect(settings).toBeVisible();
  await page.emulateMedia({ media: "print" });
  await expect(views).toBeHidden();
  await expect(page.getByRole("region", { name: "Bản đồ lưu vực" })).toBeVisible();
  await expect(page.getByRole("region", { name: "Timeline phát lại" })).toBeVisible();
  if (process.env.DASHBOARD_VERIFY_PDF)
    await page.pdf({ path: info.outputPath("gis-a4.pdf"), preferCSSPageSize: true, printBackground: true });
  await page.emulateMedia({ media: "screen" });
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(views).toBeHidden();
  const mobileMap = (await page.locator(".map-stage").boundingBox())!;
  expect(mobileMap.width).toBeGreaterThanOrEqual(365);
  expect(mobileMap.height).toBeGreaterThanOrEqual(280);
  await settings.click();
  await expect(views).toBeVisible();
  expect((await page.locator(".map-stage").boundingBox())!.width).toBe(mobileMap.width);
  await page.keyboard.press("Escape");
  await expect(settings).toBeFocused();
  await expect(views).toBeHidden();
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
});

test("resident Live opens directly and shows real zero rain separately from a stale assessment", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const end = new Date(Date.now() - 60_000).toISOString();
  const start = new Date(Date.parse(end) - 60 * 60_000).toISOString();
  const release_id = "resident-stale";
  await page.route("**/api/v1/impact/releases/latest?*", route => route.fulfill({ json: new URL(route.request().url())
    .searchParams.get("product_view") === "PROJECTED" ? { status: "NO_DATA", release: null } : {
    status: "STALE", release: {
      release_id, scope_id: scope, run_mode: "operational", product_view: "CURRENT",
      target_times: [end], published_at: end, freshness_deadline: end, basin_version: "v1",
    },
  } }));
  await page.route("**/api/v1/map/layers/basins?*", route => {
    expect(new URL(route.request().url()).searchParams.get("window_hours")).toBe("3");
    return route.fulfill({ json: {
      release_id, target_time: end, status: "STALE", type: "FeatureCollection",
      features: [{ type: "Feature", properties: {
        basin_id: basin, priority_level: "NOT_FLAGGED", data_status: "OK", rainfall_mm: 12,
      }, geometry: { type: "Polygon", coordinates: [
        [[103.5, 21], [104, 21], [104, 21.5], [103.5, 21.5], [103.5, 21]],
      ] } }],
    } });
  });
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: {
    basin_ids: [basin], sources: [{
      source: "gsmap_now", status: "SILVER", model_run_time: null,
      windows: [{ window_start: start, window_end: end, value_mm: 0, coverage: 1 }],
    }],
  } }));
  await page.route("**/api/v1/live/grid/events?*", route => route.fulfill({
    contentType: "text/event-stream", body: "event: heartbeat\ndata: {}\n\n",
  }));
  await page.route("https://api.open-meteo.com/v1/forecast?*", route => route.fulfill({
    headers: { "Access-Control-Allow-Origin": "*" }, json: {
      current: { time: Date.now() / 1000, temperature_2m: 18, relative_humidity_2m: 81, wind_speed_10m: 7 },
      hourly: { time: [Date.now() / 1000 + 3600], precipitation: [0], precipitation_probability: [20] },
    },
  }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    scope_id: scope, basin_version: "v1", type: "FeatureCollection", features: [{
      type: "Feature", properties: { basin_id: basin }, geometry: { type: "Polygon", coordinates: [
        [[103.5, 21], [104, 21], [104, 21.5], [103.5, 21.5], [103.5, 21]],
      ] },
    }],
  } }));
  const toolCalls: string[] = [];
  await page.route("**/geography/places.geojson", route => route.fulfill({ json: {
    type: "FeatureCollection", features: ["Chiềng Sơn", "Chiềng Sơ"].map((name, rank) => ({
      type: "Feature", properties: { name, rank }, geometry: { type: "Point", coordinates: [103.75, 21.25] },
    })),
  } }));
  await page.route(/\/api\/v1\/(routing\/|impact\/graph\/|live\/points)/, route => {
    toolCalls.push(route.request().url());
    return route.abort();
  });
  await page.goto("/tra-cuu");
  const menu = page.getByRole("button", { name: "Cài đặt tài khoản" });
  await menu.click();
  await expect(page.getByRole("button", { name: "Tra cứu người dân" })).toHaveAttribute("aria-pressed", "true");
  await page.keyboard.press("Escape");
  await expect(page.getByRole("button", { name: "Trực tiếp", exact: true })).toHaveAttribute("aria-pressed", "true");
  const map = page.getByRole("region", { name: "Bản đồ lưu vực" });
  await expect(map.getByRole("region", { name: "Xem lại trong Trực tiếp" })).toBeHidden();
  await map.getByText("Xem lại", { exact: true }).click();
  await expect(map.getByRole("region", { name: "Xem lại trong Trực tiếp" })).toBeVisible();
  await map.getByText("Xem lại", { exact: true }).click();
  const search = map.getByRole("searchbox");
  await search.fill("Chiềng Sơ");
  await expect(map.getByRole("button", { name: "Chiềng Sơ", exact: true })).toBeVisible();
  await search.press("Enter");
  const lookup = map.getByRole("region", { name: "Tra cứu nguy cơ theo địa bàn" });
  await expect(lookup.getByRole("heading", { name: "Chiềng Sơ", exact: true })).toBeVisible();
  await expect(lookup).toContainText("Bản đánh giá gần nhất đã quá hạn.");
  await expect(lookup).toContainText("Mưa vệ tinh gần nhất · 0 mm");
  await expect(lookup).not.toContainText(/Không gắn cờ|12 mm/);
  await expect(page.locator(".public-stats")).not.toContainText("12 mm");
  await expect(page.locator(".public-stats article").last()).toContainText("Chưa có dữ liệu");
  await expect(page.locator(".legend")).toContainText("Ranh giới và địa hình tham khảo");
  await expect(page.getByRole("combobox", { name: "Lớp hiển thị" })).toHaveCount(0);
  await expect(page.getByText("Mã điều khiển")).toHaveCount(0);
  await page.getByLabel("Xem nguy cơ").selectOption("PROJECTED");
  await expect(lookup).toContainText("Chưa có dự báo nguy cơ lũ đã công bố");
  const sections = page.getByRole("group", { name: "Chức năng người dân" });
  await sections.getByRole("button", { name: "Thời tiết" }).click();
  const weather = page.getByRole("region", { name: "Thời tiết địa phương" });
  await expect(weather).toContainText("18 °C");
  await expect(weather).toContainText("81 %");
  await expect(weather).toContainText("7 km/h");
  await expect(weather).toContainText("0 mm");
  await expect(weather).toContainText("20 %");
  await weather.getByRole("button", { name: "24 giờ tới" }).click();
  await expect(weather.getByRole("listitem")).toHaveAttribute("aria-label", /0 mm$/);
  await page.route("**/api/v1/events?*", route => route.fulfill({ json: { events: [
    { flood_event_id: "SL-1", event_type: "flash_flood", basins: 1 },
    { flood_event_id: "SL-2", event_type: "inundation", basins: 1 },
  ] } }));
  await page.route("**/api/v1/events/SL-*", route => route.fulfill({ json: {
    event: { event_type: "flash_flood" }, evidence: [], basins: [],
  } }));
  await sections.getByRole("button", { name: "Sự kiện lũ" }).click();
  await page.getByLabel("Tìm sự kiện").fill("lu quet");
  await expect(page.locator(".event-list li")).toHaveCount(1);
  await expect(page.locator(".event-list")).toContainText("SL-1");
  await expect(page.getByRole("region", { name: "Sự kiện lũ lịch sử" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Duyệt bằng chứng" })).toHaveCount(0);
  await sections.getByRole("button", { name: "Sơn La" }).click();
  await expect(page.getByRole("region", { name: "Thông tin Sơn La" })).toBeVisible();
  await sections.getByRole("button", { name: "Thời tiết" }).click();
  await expect(weather).toContainText("18 °C");
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
  expect(toolCalls).toEqual([]);
});

test("all roles can see the same spatial rain layer with zero and missing kept distinct", async ({ page }) => {
  const second = "4120068010";
  await page.route("**/api/v1/impact/releases/latest?*", route => route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    scope_id: scope, basin_version: "v1", type: "FeatureCollection",
    features: [basin, second].map((id, i) => ({ type: "Feature", properties: { basin_id: id }, geometry: { type: "Polygon",
      coordinates: [[[104+i/4, 21], [104.2+i/4, 21], [104.2+i/4, 21.2], [104+i/4, 21.2], [104+i/4, 21]]] } })),
  } }));
  await page.route("**/api/v1/live/grid?*", route => route.fulfill({ json: { basin_ids: [basin, second], sources: [] } }));
  await page.route("**/api/v1/map/rain?*", route => {
    const query = new URL(route.request().url()).searchParams;
    return route.fulfill({ json: query.get("source") === "ifs_precip" ? {
      scope_id: scope, basin_version: "v1", source: "ifs_precip", status: "SILVER",
      window_start: "2026-12-19T20:00:00Z", window_end: "2026-12-19T21:00:00Z",
      model_run_time: "2026-12-19T18:00:00Z", values: { [basin]: 25 }, coverage: { [basin]: 0.95 },
      outlook: { status: "EXPERIMENTAL", basins: {
        [basin]: { status: "EXPERIMENTAL", threshold_mm: 20, exceeds: true },
      } },
    } : {
      scope_id: scope, basin_version: "v1", source: "gsmap_now", status: "SILVER",
      window_start: "2026-12-19T18:00:00Z", window_end: "2026-12-19T19:00:00Z",
      values: { [basin]: 0 }, coverage: { [basin]: 1 },
    } });
  });
  await page.goto("/tra-cuu");
  await page.getByLabel("Chọn lưu vực").selectOption(basin);
  const maps = page.getByRole("group", { name: "Bản đồ mưa" });
  const legend = page.getByLabel("Chú giải bản đồ");
  for (const role of ["Tra cứu người dân", "Cán bộ điều phối", "Khí tượng thủy văn"]) {
    await page.getByRole("button", { name: "Cài đặt tài khoản" }).click();
    await page.getByRole("group", { name: "Góc nhìn nghiệp vụ" }).getByRole("button", { name: role }).click();
    await maps.getByRole("button", { name: "Mưa đã qua" }).click();
    await expect(page.locator(".map-caption")).toContainText("Mưa trung bình theo lưu vực");
    await expect(page.locator(".map-caption")).toContainText("1/2 lưu vực có dữ liệu");
    await expect(legend).toContainText("0 mm");
    await expect(legend).toContainText("Thiếu dữ liệu");
  }
  await maps.getByRole("button", { name: "Mưa dự báo" }).click();
  const outlook = page.getByRole("region", { name: "Sàng lọc mưa dự phóng IFS" });
  await expect(outlook).toContainText("1/1 lưu vực được so sánh chạm hoặc vượt ngưỡng PDIR");
  await expect(outlook).toContainText("Ngưỡng 20 mm");
  await expect(page.locator(".map-caption")).toContainText("Dự báo IFS");
});

test("event catalog filters by year, category and replay without fabricating a time", async ({ page }) => {
  const records = ["flash_flood", "inundation"].map((event_type, i) => ({
    flood_event_id: "e" + i,
    event_type,
    start_time: 2024 + i + "-07-26T17:00:00Z",
    time_precision: "day",
    replay_runs: i ? ["replay"] : [],
    basins: 1,
  }));
  await page.route("**/api/v1/events?*", (route) => route.fulfill({ json: { events: records } }));
  await page.route("**/api/v1/events/e*", (route) =>
    route.fulfill({
      json: {
        event: records.find((row) => route.request().url().includes(row.flood_event_id)),
        evidence: [],
        basins: [],
      },
    }),
  );
  await page.goto("/events");
  await page.getByLabel("Có bản phát lại").check();
  await expect(page.locator(".event-list li")).toHaveCount(1);
  await expect(page.locator(".event-list")).not.toContainText("00:00");
  await expect(page.getByText("Mở phát lại trận này")).toBeVisible();
  await page.getByLabel("Năm xảy ra").selectOption("2024");
  await expect(page.locator(".event-list li")).toHaveCount(0);
  await expect(page.getByText("Mở phát lại trận này")).toHaveCount(0);
});

test("KTTV and officer can view the same 24-hour weather at a selected basin", async ({ page }) => {
  await page.route("**/api/v1/impact/releases/latest?*", route =>
    route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/replays?*", route => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/map/layers/basins/base?*", route => route.fulfill({ json: {
    scope_id: scope, basin_version: "v1", type: "FeatureCollection",
    features: [{ type: "Feature", properties: { basin_id: basin }, geometry: { type: "Polygon",
      coordinates: [[[104, 21], [104.2, 21], [104.2, 21.2], [104, 21]]] } }],
  } }));
  const now = Math.floor(Date.now() / 1000);
  let fetches = 0;
  await page.route("https://api.open-meteo.com/v1/forecast?*", route => {
    fetches++;
    return route.fulfill({ headers: { "Access-Control-Allow-Origin": "*" }, json: {
      current: { time: now, temperature_2m: 21 },
      hourly: {
        time: Array.from({ length: 24 }, (_, index) => now + (index + 1) * 3600),
        precipitation: Array(24).fill(0.5),
      },
    } });
  });
  await page.goto("/?mode=live");
  await page.getByRole("navigation", { name: "Màn hình dashboard" })
    .getByRole("button", { name: "Thời tiết địa phương" }).click();
  await page.getByRole("combobox", { name: "Chọn lưu vực" }).selectOption(basin);
  const panel = page.getByRole("region", { name: "Thời tiết địa phương" });
  await expect(panel.getByRole("heading", { name: "Dự báo đến 24 giờ tới" })).toBeVisible();
  await expect(panel).toContainText("21 °C");
  await page.getByRole("button", { name: "Cài đặt tài khoản" }).click();
  await page.getByRole("group", { name: "Góc nhìn nghiệp vụ" }).getByRole("button", { name: "Cán bộ điều phối" }).click();
  await page.getByRole("group", { name: "Chức năng cán bộ" }).getByRole("button", { name: "Thời tiết" }).click();
  await expect(panel).toContainText("21 °C");
  await panel.getByRole("button", { name: "24 giờ tới" }).click();
  await expect(panel.getByRole("list", { name: "Biểu đồ lượng mưa" }).getByRole("listitem")).toHaveCount(24);
  expect(fetches).toBe(1);
});

test("Live map separates missing values, zero, reference terrain and facility groups", async ({ page }) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  await page.route("**/api/v1/impact/releases/latest?*", (r) =>
    r.fulfill({ json: { status: "NO_DATA", release: null } }),
  );
  await page.route("**/api/v1/live/grid/events?*", (r) =>
    r.fulfill({ contentType: "text/event-stream", body: "event: provisional.updated\ndata: {}\n\n" }),
  );
  await page.route("**/api/v1/live/grid?*", (r) => r.fulfill({ json: { sources: [], basin_ids: [basin] } }));
  await page.route("**/api/v1/map/layers/basins/base?*", (r) =>
    r.fulfill({
      json: {
        type: "FeatureCollection",
        basin_version: "v1",
        scope_id: scope,
        features: [
          {
            type: "Feature",
            properties: { basin_id: basin },
            geometry: {
              type: "Polygon",
              coordinates: [
                [
                  [103.5, 21],
                  [104, 21],
                  [104, 21.5],
                  [103.5, 21.5],
                  [103.5, 21],
                ],
              ],
            },
          },
        ],
      },
    }),
  );
  await page.route("**/api/v1/live/grid/map?*", (r) =>
    r.fulfill({
      json: r.request().url().includes("source=rain")
        ? { basin_version: "v1", source: "pdir_now", status: "SILVER", window_end: target, values: { [basin]: 0 } }
        : { values: {} },
    }),
  );
  await page.route("**/api/v1/map/rain?*", (route) => route.fulfill({ json: {
    scope_id: scope, basin_version: "v1", source: "pdir_now", status: "SILVER",
    window_start: "2025-07-26T18:00:00Z", window_end: target,
    values: { [basin]: 0 }, coverage: { [basin]: 1 },
  } }));
  await page.route("**/api/v1/map/layers/facilities?*", (r) =>
    r.fulfill({
      json: {
        type: "FeatureCollection",
        basin_version: "v1",
        features: [
          {
            type: "Feature",
            geometry: { type: "Point", coordinates: [103.75, 21.25] },
            properties: { name: "Trạm y tế A", category: "healthcare", basins: [basin], center: [103.75, 21.25] },
          },
        ],
      },
    }),
  );
  await page.goto("/?mode=live");
  const tab = (name: string) => page.locator(".theme-tabs").getByRole("button", { name, exact: true }).click();
  await page.getByRole("button", { name: "Mưa đã qua" }).click();
  await expect(page.locator(".map-caption")).toContainText("1/1 lưu vực");
  const rainfallScale = page.getByLabel("Thang màu lượng mưa");
  await expect(rainfallScale.getByText("mm", { exact: true })).toBeVisible();
  await expect(rainfallScale.getByText("0", { exact: true })).toBeVisible();
  await expect(rainfallScale.getByText("Thiếu dữ liệu", { exact: true })).toBeVisible();
  await tab("Dòng chảy mặt");
  await expect(page.locator(".map-caption")).toContainText("Không có số liệu");
  await tab("Lớp phủ");
  await expect(page.locator(".legend")).toContainText("Canh tác");
  await tab("Độ cao");
  await expect(page.locator(".map-caption")).toContainText("Copernicus");
  await tab("Công trình");
  const group = page.locator(".asset-filter").getByRole("button", { name: /Y tế/ });
  await expect(group).toHaveAttribute("aria-pressed", "true");
  await group.click();
  await expect(group).toHaveAttribute("aria-pressed", "false");
  await group.click();
  await page.getByRole("searchbox").fill("tram y te");
  await expect(page.getByRole("button", { name: "Trạm y tế A" })).toBeVisible();
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Phóng to bản đồ" }).click();
  await expect(page.locator(".map-panel")).toBeInViewport({ ratio: 0.98 });
  await page.keyboard.press("Escape");
  await expect(page.getByRole("button", { name: "Phóng to bản đồ" })).toBeVisible();
  expect(errors).toEqual([]);
});
