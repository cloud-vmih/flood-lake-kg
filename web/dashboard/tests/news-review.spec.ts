import { expect, test } from "@playwright/test";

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
    return r.fulfill({
      json: {
        items: posted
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
  await expect(page.getByText("Xảy ra lũ tại Bó Sinh", { exact: true })).toBeVisible();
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
