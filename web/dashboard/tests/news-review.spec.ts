import { expect, test } from "@playwright/test";

test("historical events show the Silver commune and basin before the source", async ({ page }) => {
  const basin = "4121025390";
  const event = {
    flood_event_id: "chiang", event_revision: 2, event_type: "flash_flood", admin_name: "Xã Chiềng Sơ",
    start_time: "2025-07-26T19:00:00Z", time_precision: "range", end_time: "2025-07-26T21:00:00Z",
    footprint_verified: false, basins: 1,
  };
  await page.route("**/api/v1/events?*", (route) => route.fulfill({ json: { events: [event], truncated: false } }));
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [] } }));
  await page.route("**/api/v1/events/chiang?*", (route) => route.fulfill({ json: {
    event, event_snapshot_id: "752304488485987", basins: [{ basin_id: basin, relation_type: "admin_reference" }],
    evidence: [{ title: "Tin địa phương", place_text: "Sông Mã", published_at: "2025-07-27T01:30:00Z" }],
  } }));
  await page.route("**/api/v1/impact/releases/latest?*", (route) => route.fulfill({ json: { status: "NO_DATA", release: null } }));
  await page.route("**/api/v1/map/layers/basins/base?*", (route) => route.fulfill({ json: {
    type: "FeatureCollection", scope_id: "basins-2c75c47118ca1bb22cf92dbd", basin_version: "v1",
    features: [{ type: "Feature", properties: { basin_id: basin }, geometry: { type: "Polygon",
      coordinates: [[[104, 21], [104.2, 21], [104.2, 21.2], [104, 21]]] } }],
  } }));
  await page.goto("/events/chiang");
  await expect(page.locator(".event-list")).toContainText("Xã Chiềng Sơ");
  const detail = page.locator(".event-detail");
  await expect(detail).toContainText(/Thời gian xảy ra · 02:00.*27\/07\/2025.*04:00.*UTC\+7/);
  await expect(detail).toContainText(/Đăng bài · 08:30.*27\/07\/2025.*UTC\+7/);
  await expect(detail.locator("h3")).toHaveText(["Lưu vực liên quan (1)", "Bằng chứng"]);
  await expect(detail).toContainText("Vị trí tham chiếu theo địa giới xã/phường");
  const basinLink = detail.getByRole("link", { name: basin });
  await expect(basinLink).toHaveAttribute("href", `/basins/${basin}`);
  await basinLink.click();
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
  await page.goto(`/basins/${basin}`);
  await expect(page.getByRole("combobox", { name: "Chọn lưu vực" })).toHaveValue(basin);
});

test("review history identifies each excerpt and reports the queued publication", async ({ page }) => {
  const batch = "20261225090000000000-" + "a".repeat(64);
  const run = "review__" + "a".repeat(64) + "__1";
  const common = { title: "Tin lũ Sơn La", reviewer: "Lan", action: "approve", event_type: "flash_flood",
    start_time: "2025-07-26T19:00:00Z", reviewed_at: "2026-12-25T09:00:00Z", precision: "exact" };
  const history = [
    { ...common, mention_id: "a", admin_name: "Xã Chiềng Sơ", excerpt: "Lũ quét xảy ra tại Chiềng Sơ.",
      silver_status: "published", flood_event_id: "chiang", event_revision: 2 },
    { ...common, mention_id: "b", admin_name: "Xã Muổi Nọi", excerpt: "Lũ xảy ra tại Muổi Nọi.", silver_status: "pending" },
    { ...common, mention_id: "c", action: "reject", excerpt: "Tin dự báo nguy cơ.", silver_status: "indexed" },
  ];
  await page.route("**/api/v1/events?*", (route) => route.fulfill({ json: { events: [], truncated: false } }));
  let queued = false;
  const prerequisites = { dag_id: "flood_news_collection", dag_status: "active", spark_status: "ready",
    scheduler: { state: "inactive", heartbeat_at: "2026-12-25T01:00:00Z" }, batch, latest_batch: batch };
  await page.route("**/api/v1/flood-reviews**", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.pathname.endsWith("/publication")) {
      if (request.method() === "POST") {
        expect(request.postDataJSON()).toEqual({ batch });
        queued = true;
      }
      return route.fulfill({ json: { ...prerequisites, state: queued ? "queued" : "ready", can_submit: !queued,
        ...(queued && { run_id: run, wait_seconds: 558, queued_at: "2026-12-25T09:01:00Z" }) } });
    }
    return route.fulfill({ json: { items: [], communes: [], more: false, history } });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("review-test");
  await page.getByLabel("Người duyệt").fill("Lan");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  await page.getByText("Quyết định gần đây (3)").click();
  const published = page.locator("article").filter({ hasText: "Lũ quét xảy ra tại Chiềng Sơ." });
  await expect(published).toContainText("Đã công bố");
  await expect(published).toContainText("Xã Chiềng Sơ");
  await expect(published).toContainText("2025-07-27 02:00 (UTC+7)");
  await expect(published.getByRole("link", { name: /Hồ sơ chiang/ })).toHaveAttribute("href", "/events/chiang");
  await expect(page.locator("article").filter({ hasText: "Lũ xảy ra tại Muổi Nọi." })).toContainText("Chờ công bố");
  await expect(page.locator("article").filter({ hasText: "Tin dự báo nguy cơ." })).toContainText("Đã loại");
  await expect(page.getByText(/Không có heartbeat mới/)).toBeVisible();
  const publish = page.getByRole("button", { name: "Công bố các quyết định đã duyệt" });
  await publish.click();
  await expect(page.getByText(run)).toBeVisible();
  await expect(page.getByText("9 phút 18 giây")).toBeVisible();
  await expect(publish).toBeDisabled();
});

test("review binds the exact evidence, sends VN times, and never stores the token", async ({ page }) => {
  await page.route("**/api/v1/events?*", (r) => r.fulfill({ json: { events: [], truncated: false } }));
  const identity = {
    mention_id: "a".repeat(64),
    document_id: "b".repeat(64),
    document_version: "c".repeat(64),
    evidence_text_hash: "d".repeat(64),
  };
  let posted = false;
  let triggers = 0;
  const batch = "20261219201318123456-" + "e".repeat(64);
  await page.route("**/api/v1/flood-reviews**", (r) => {
    expect(r.request().headers().authorization).toBe("Bearer test-review");
    if (r.request().url().endsWith("/publication")) {
      if (r.request().method() === "POST") {
        expect(r.request().postDataJSON()).toEqual({ batch });
        triggers++;
      }
      return r.fulfill({ json: { batch, state: triggers ? "queued" : posted ? "ready" : "empty" } });
    }
    if (r.request().method() === "POST") {
      expect(r.request().postDataJSON()).toMatchObject({
        ...identity,
        action: "approve",
        start_time: "2025-07-27T02:00:00+07:00",
        end_time: "2025-07-27T04:00:00+07:00",
        admin_id: "sonla_admin_2025:1",
      });
      posted = true;
      return r.fulfill({ json: { ...identity, reviewer: "Test" } });
    }
    const view = new URL(r.request().url()).searchParams.get("view");
    return r.fulfill({
      json: {
        items: posted || view !== "all"
          ? []
          : [
              {
                ...identity,
                title: "Tin Sơn La",
                event_type: "flood",
                evidence_text: "Xảy ra lũ tại Bó Sinh",
                content_text: "Toàn văn bài báo",
                quality_rule_ids: ["mention_time_unknown"],
              },
            ],
        communes: [{ id: "sonla_admin_2025:1", name: "Bó Sinh" }],
        more: false,
        history: [],
      },
    });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("test-review");
  await page.getByLabel("Người duyệt").fill("Test");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  await expect(page.getByText("Chưa có bài phù hợp trên trang này")).toBeVisible();
  await page.getByRole("button", { name: "Xem tất cả đoạn chờ duyệt" }).click();
  await expect(page.getByLabel("Lọc bài chờ duyệt")).toHaveValue("all");
  expect(posted).toBeFalsy();
  await expect(page.getByRole("blockquote")).toHaveText("Xảy ra lũ tại Bó Sinh");
  const button = page.getByRole("button", { name: "Công bố các quyết định đã duyệt" });
  await expect(button).toHaveCount(1);
  await expect(button).toBeDisabled();
  await page.getByLabel("Xã / phường").selectOption("sonla_admin_2025:1");
  await page.getByLabel("Bắt đầu (UTC+7)").fill("2025-07-27T02:00");
  await page.getByLabel("Kết thúc (UTC+7)").fill("2025-07-27T04:00");
  await page.getByLabel("Căn cứ quyết định").fill("Đã đối chiếu địa điểm và thời gian");
  page.on("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Xác nhận sự kiện" }).click();
  await expect(page.getByText(/Đã lưu quyết định/)).toBeVisible();
  expect(posted).toBeTruthy();
  expect(triggers).toBe(0);
  await button.click();
  await expect(page.getByText(/Đang chờ Airflow/)).toBeVisible();
  await expect(button).toBeDisabled();
  expect(triggers).toBe(1);
  expect(await page.evaluate(() => JSON.stringify([localStorage, sessionStorage]))).not.toContain(
    "test-review",
  );
});

test("quick approval and editing a start without a known end", async ({ page }) => {
  await page.route("**/api/v1/events?*", (r) => r.fulfill({ json: { events: [], truncated: false } }));
  const commune = { id: "sonla_admin_2025:1", name: "Xã Chiềng Sơ" };
  const row = {
    mention_id: "a".repeat(64),
    document_id: "b".repeat(64),
    document_version: "c".repeat(64),
    evidence_text_hash: "d".repeat(64),
    title: "Tin địa phương",
    event_type: "flood",
    evidence_text: "Ngày 27/7 lũ ở xã Chiềng Sơ.",
    time_precision: "day",
    start_time: "2025-07-26T17:00:00Z",
    end_time: "2025-07-27T17:00:00Z",
    evidence_count: 2,
    suggested_admin_id: commune.id,
    suggestion_source: "evidence",
    quality_rule_ids: ["mention_place_ambiguous"],
  };
  const posts: Record<string, unknown>[] = [];
  await page.route("**/api/v1/flood-reviews**", (r) => {
    if (r.request().url().endsWith("/publication")) return r.fulfill({ json: { state: "empty" } });
    if (r.request().method() === "POST") {
      const data = r.request().postDataJSON();
      posts.push(data);
      return r.fulfill({ json: { ...data, reviewed_at: "2026-01-01T00:00:00Z" } });
    }
    return r.fulfill({
      json: {
        items: [
          row,
          {
            ...row,
            mention_id: "e".repeat(64),
            suggestion_source: "article",
            time_precision: "unknown",
            start_time: null,
            end_time: null,
            published_at: "2026-01-01T00:00:00Z",
          },
        ],
        communes: [commune],
        more: false,
        history: [],
      },
    });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("test-review");
  await page.getByLabel("Người duyệt").fill("Test");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  await expect(page.getByText("2 lần xuất hiện nguyên văn trong cùng phiên bản bài.")).toBeVisible();
  await expect(page.getByLabel("Xã / phường")).toHaveValue(commune.id);
  await expect(page.getByLabel("Ngày xảy ra")).toHaveValue("2025-07-27");
  await page.getByRole("button", { name: "Duyệt nhanh" }).click();
  await expect(page.getByText(/Đã lưu quyết định/)).toBeVisible();
  expect(posts[0]).toMatchObject({
    admin_id: commune.id,
    precision: "day",
    start_time: "2025-07-27T00:00:00+07:00",
    end_time: null,
    note: "",
  });
  await expect(page.getByRole("button", { name: "Duyệt nhanh" })).toHaveCount(0);
  await page.getByRole("button", { name: "Loại đoạn trích" }).click();
  await expect(page.getByText(/Hãy ghi căn cứ/)).toBeVisible();
  await expect(page.getByLabel("Bắt đầu (UTC+7)")).toHaveValue("");
  await page.getByLabel("Độ chính xác").selectOption("day");
  await expect(page.getByLabel("Ngày xảy ra")).toHaveValue("");
  await page.getByLabel("Ngày xảy ra").fill("2025-07-27");
  await expect(page.getByLabel("Kết thúc (UTC+7)")).toHaveCount(0);
  await page.getByLabel("Độ chính xác").selectOption("range");
  await page.getByLabel("Bắt đầu (UTC+7)").fill("2025-07-27T03:10");
  page.on("dialog", (dialog) => dialog.accept());
  await page.getByRole("button", { name: "Xác nhận sự kiện" }).click();
  await expect.poll(() => posts.length).toBe(2);
  expect(posts[1]).toMatchObject({
    start_time: "2025-07-27T03:10:00+07:00",
    end_time: null,
    precision: "exact",
  });
});

test("selected priority rows are confirmed together and an unsaved row stays in the queue", async ({ page }) => {
  await page.route("**/api/v1/events?*", (r) => r.fulfill({ json: { events: [], truncated: false } }));
  const commune = { id: "sonla_admin_2025:1", name: "Xã Chiềng Sơ" };
  const row = {
    mention_id: "a".repeat(64),
    document_id: "b".repeat(64),
    document_version: "c".repeat(64),
    evidence_text_hash: "d".repeat(64),
    admin_id: commune.id,
    event_type: "flood",
    time_precision: "day",
    start_time: "2025-07-26T17:00:00Z",
    end_time: "2025-07-27T17:00:00Z",
    quality_rule_ids: ["news_independent_review_pending"],
  };
  const posts: Record<string, unknown>[] = [];
  await page.route("**/api/v1/flood-reviews**", (r) => {
    if (r.request().url().endsWith("/publication")) return r.fulfill({ json: { state: "empty" } });
    if (r.request().method() === "POST") {
      const data = r.request().postDataJSON();
      posts.push(data);
      return data.mention_id === row.mention_id
        ? r.fulfill({ json: { ...data, reviewed_at: "2026-01-01T00:00:00Z" } })
        : r.fulfill({ status: 409, json: { detail: "Đoạn trích đã thay đổi." } });
    }
    return r.fulfill({
      json: {
        items: [
          { ...row, title: "Tin A", evidence_text: "Ngày 27/7 lũ ở xã Chiềng Sơ." },
          { ...row, mention_id: "e".repeat(64), title: "Tin B", evidence_text: "Chiềng Sơ bị lũ hôm 27/7." },
          { ...row, mention_id: "f".repeat(64), title: "Tin C", evidence_text: "Lũ ở Chiềng Sơ.",
            quality_rule_ids: ["mention_units_ambiguous"] },
        ],
        communes: [commune],
        more: false,
        history: [],
      },
    });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("test-review");
  await page.getByLabel("Người duyệt").fill("Test");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  const checkboxes = page.getByRole("checkbox", { name: /Xã Chiềng Sơ/ });
  await expect(checkboxes).toHaveCount(2);
  await checkboxes.nth(0).check();
  await checkboxes.nth(1).check();
  expect(posts).toHaveLength(0);
  let confirmations = 0;
  page.on("dialog", (dialog) => {
    confirmations += 1;
    return dialog.accept();
  });
  await page.getByRole("button", { name: "Duyệt 2 đoạn đã chọn" }).click();
  await expect(page.getByText(/Đã lưu 1\/2 quyết định/)).toBeVisible();
  await expect(page.getByRole("button", { name: /Tin A/ })).toHaveCount(0);
  await expect(page.getByRole("button", { name: /Tin B/ })).toBeVisible();
  await expect(page.getByRole("button", { name: "Duyệt 1 đoạn đã chọn" })).toBeVisible();
  expect(confirmations).toBe(1);
  expect(posts.map((post) => post.mention_id)).toEqual([row.mention_id, "e".repeat(64)]);
  expect(posts[0]).toMatchObject({
    action: "approve",
    document_id: row.document_id,
    document_version: row.document_version,
    evidence_text_hash: row.evidence_text_hash,
    start_time: row.start_time,
    end_time: null,
    precision: "day",
  });
});

test("a sourced date fills the form or can be picked without saving a review", async ({ page }) => {
  await page.route("**/api/v1/events?*", (r) => r.fulfill({ json: { events: [], truncated: false } }));
  const commune = { id: "sonla_admin_2025:1", name: "Xã Chiềng Sơ" };
  const row = {
    mention_id: "a".repeat(64),
    title: "Tin có ngày và xã",
    admin_id: commune.id,
    event_type: "flood",
    time_precision: "unknown",
    evidence_text: "Lũ ở xã Chiềng Sơ đã cuốn trôi cây cầu.",
    quality_rule_ids: ["mention_time_unknown"],
    date_prefilled: true,
    date_suggestions: [{
      start_time: "2026-07-26T17:00:00Z",
      end_time: "2026-07-27T17:00:00Z",
      precision: "day",
      quote: "Ngày 27/7, xã Chiềng Sơ xảy ra lũ.",
      same_commune: true,
    }],
  };
  let posts = 0;
  await page.route("**/api/v1/flood-reviews**", (r) => {
    if (r.request().url().endsWith("/publication")) return r.fulfill({ json: { state: "empty" } });
    if (r.request().method() === "POST") posts += 1;
    return r.fulfill({ json: {
      items: [row, {
        ...row,
        mention_id: "b".repeat(64),
        title: "Tin có khoảng ngày gợi ý",
        date_prefilled: false,
        date_suggestions: [{
          start_time: "2026-07-25T17:00:00Z",
          end_time: "2026-07-27T17:00:00Z",
          precision: "range",
          quote: "Trong hai ngày 26 và 27/7, khu vực này xảy ra lũ.",
          same_commune: false,
        }],
      }],
      communes: [commune],
      more: false,
      history: [],
    } });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("test-review");
  await page.getByLabel("Người duyệt").fill("Test");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  await expect(page.getByLabel("Ngày xảy ra")).toHaveValue("2026-07-27");
  await expect(page.getByRole("button", { name: "Dùng ngày 2026-07-27" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Duyệt nhanh" })).toHaveCount(0);
  await page.getByRole("button", { name: /Tin có khoảng ngày gợi ý/ }).click();
  await expect(page.getByLabel("Bắt đầu (UTC+7)")).toHaveValue("");
  await page.getByText("Ngày gợi ý từ bài báo (1)", { exact: true }).click();
  await page.getByRole("button", { name: "Dùng ngày 2026-07-26 đến 2026-07-27" }).click();
  await expect(page.getByLabel("Bắt đầu (UTC+7)")).toHaveValue("2026-07-26T00:00");
  await expect(page.getByLabel("Kết thúc (UTC+7)")).toHaveValue("2026-07-28T00:00");
  expect(posts).toBe(0);
});

test("article filters show the remaining evidence and refresh the group after a decision", async ({ page }) => {
  await page.route("**/api/v1/events?*", (r) => r.fulfill({ json: { events: [], truncated: false } }));
  const commune = { id: "sonla_admin_2025:1", name: "Xã Chiềng Sơ" };
  const core = {
    document_version: "v1",
    evidence_text_hash: "d".repeat(64),
    event_type: "flood",
    has_type: true,
    observed: true,
    quality_rule_ids: ["news_independent_review_pending"],
  };
  const ready = {
    ...core,
    document_id: "article-a",
    mention_id: "a".repeat(64),
    title: "Bài có bằng chứng rõ",
    evidence_text: "Ngày 27/7 lũ ở xã Chiềng Sơ.",
    admin_id: commune.id,
    time_precision: "day",
    start_time: "2025-07-26T17:00:00Z",
    end_time: "2025-07-27T17:00:00Z",
    has_date: true,
    has_commune: true,
    is_easy: true,
    lacks_fields: false,
    article_group: "easy",
    article_pending: 2,
    article_easy: 1,
    article_missing: 1,
  };
  const missing = {
    ...core,
    document_id: ready.document_id,
    mention_id: "b".repeat(64),
    title: ready.title,
    evidence_text: "Lũ đã cuốn trôi hoa màu.",
    time_precision: "unknown",
    has_date: false,
    has_commune: false,
    is_easy: false,
    lacks_fields: true,
    article_group: "easy",
    article_pending: 2,
    article_easy: 1,
    article_missing: 1,
  };
  const check = {
    ...missing,
    document_id: "article-b",
    mention_id: "c".repeat(64),
    title: "Bài cần kiểm tra xã",
    evidence_text: "Ngày 27/7 lũ làm hư hại đường.",
    has_date: true,
    suggested_admin_id: commune.id,
    lacks_fields: false,
    article_group: "check",
    article_pending: 1,
    article_easy: 0,
    article_missing: 0,
  };
  let saved = false;
  const requests: string[] = [];
  await page.route("**/api/v1/flood-reviews**", (r) => {
    if (r.request().url().endsWith("/publication")) return r.fulfill({ json: { state: "empty" } });
    if (r.request().method() === "POST") {
      const data = r.request().postDataJSON();
      expect(data.mention_id).toBe(ready.mention_id);
      saved = true;
      return r.fulfill({ json: { ...data, reviewed_at: "2026-01-01T00:00:00Z" } });
    }
    const current = saved
      ? [check, { ...missing, article_group: "missing", article_pending: 1, article_easy: 0 }]
      : [ready, missing, check];
    const view = new URL(r.request().url()).searchParams.get("view") ?? "";
    requests.push(view);
    return r.fulfill({ json: {
      items: current.filter((row) => view === "all" || row.article_group === view),
      communes: [commune],
      history: [],
      more: false,
    } });
  });
  await page.goto("/events");
  await page.getByRole("button", { name: "Duyệt bằng chứng" }).click();
  await page.getByLabel("Mã duyệt").fill("test-review");
  await page.getByLabel("Người duyệt").fill("Test");
  await page.getByRole("button", { name: "Mở hàng đợi" }).click();
  const filter = page.getByLabel("Lọc bài chờ duyệt");
  await expect(filter).toHaveValue("easy");
  await expect(page.getByRole("heading", { level: 3, name: ready.title })).toHaveCount(1);
  await expect(page.getByText(/2 đoạn chờ · 1 dễ duyệt · 1 thiếu nhiều dữ kiện/)).toBeVisible();
  await expect(page.getByText("Thiếu xã · Thiếu ngày xảy ra", { exact: true })).toBeVisible();
  await filter.selectOption("check");
  await expect(page.getByText("Xác nhận xã gợi ý", { exact: true })).toBeVisible();
  await expect(page.getByRole("heading", { level: 3, name: ready.title })).toHaveCount(0);
  await filter.selectOption("easy");
  await page.getByRole("button", { name: "Duyệt nhanh" }).click();
  await expect(page.getByText("Chưa có bài phù hợp trên trang này")).toBeVisible();
  await filter.selectOption("missing");
  await expect(page.getByRole("heading", { level: 3, name: ready.title })).toBeVisible();
  await expect(page.getByText(/1 đoạn chờ · 1 thiếu nhiều dữ kiện/)).toBeVisible();
  await filter.selectOption("all");
  await expect(page.locator(".review-articles h3")).toHaveText([check.title, missing.title]);
  expect(requests).toEqual(["easy", "check", "easy", "missing", "all"]);
});
