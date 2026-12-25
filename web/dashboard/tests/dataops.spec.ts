import { expect, test } from "@playwright/test";

const scope = "basins-2c75c47118ca1bb22cf92dbd";
const checked_at = "2026-12-25T03:00:00Z";

test("DataOps shows live dependency states, audit runs and published replay", async ({ page }) => {
  let checks = 0;
  await page.route("**/api/v1/dataops?*", (route) => {
    const request = route.request();
    expect(request.method()).toBe("GET");
    expect(new URL(request.url()).searchParams.get("scope_id")).toBe(scope);
    checks += 1;
    if (checks === 2) return route.fulfill({ status: 503, json: { status: "UNAVAILABLE" } });
    return route.fulfill({ json: {
      checked_at,
      audit_status: "OK",
      dependencies: [
        { id: "airflow_scheduler", status: "DEGRADED" },
        { id: "neo4j", status: "OK", ready_versions: 2 },
      ],
      pipelines: [
        { job_name: "flood_news_to_bronze", group: "events", label: "Nạp bài báo lũ", status: "failed",
          started_at: checked_at, last_success_at: "2026-12-24T02:00:00Z", output_row_count: 0 },
        { job_name: "kg_graph_sync", group: "replay", label: "Đồng bộ KG", status: "succeeded",
          started_at: checked_at, last_success_at: checked_at, output_row_count: 12 },
      ],
      publications: [
        { id: "CURRENT", status: "STALE", target_time: checked_at, published_at: checked_at },
        { id: "PROJECTED", status: "NO_DATA" },
        { id: "REPLAY", status: "READY", record_id: "replay-demo", published_at: checked_at },
      ],
    } });
  });
  await page.route("**/api/v1/replays?*", (route) => route.fulfill({ json: { runs: [] } }));
  await page.goto("/");
  await page.getByRole("button", { name: "DataOps", exact: true }).click();
  const view = page.getByRole("region", { name: "DataOps", exact: true });
  await expect(view.getByText("Airflow · lập lịch")).toBeVisible();
  await expect(view.getByText("Suy giảm")).toBeVisible();
  await expect(view.getByText("2 phiên bản KG READY")).toBeVisible();
  await expect(view.getByRole("row", { name: /Nạp bài báo lũ/ })).toContainText("Thất bại");
  await expect(view.getByRole("link", { name: "Mở Historical Replay" }))
    .toHaveAttribute("href", `/?replay=replay-demo&scope=${scope}`);
  await view.getByLabel("Nhóm pipeline").selectOption("replay");
  await expect(view.getByRole("row", { name: /Nạp bài báo lũ/ })).toHaveCount(0);
  await expect(view.getByRole("row", { name: /Đồng bộ KG/ })).toBeVisible();
  await view.getByRole("button", { name: "Làm mới" }).click();
  await expect(view.getByRole("alert")).toContainText("Đang hiển thị lần kiểm tra gần nhất");
  await expect(view.getByRole("row", { name: /Đồng bộ KG/ })).toBeVisible();
  await view.getByRole("button", { name: "Làm mới" }).click();
  await expect(view.getByRole("alert")).toHaveCount(0);
  expect(checks).toBe(3);
});

test("the direct DataOps path opens the workspace and the resident view hides the tab", async ({ page }) => {
  await page.route("**/api/v1/dataops?*", (route) =>
    route.fulfill({ json: { checked_at, audit_status: "NO_DATA", dependencies: [], pipelines: [], publications: [] } }));
  await page.goto("/dataops");
  await expect(page.getByRole("heading", { name: "DataOps", exact: true })).toBeVisible();
  await page.goto("/tra-cuu");
  await expect(page.getByRole("button", { name: "Nguy cơ lũ", exact: true })).toBeVisible();
  await expect(page.getByRole("button", { name: "DataOps", exact: true })).toHaveCount(0);
});

test("DataOps opens Airflow tasks, audit checks and recorded upstream snapshots", async ({ page }) => {
  const run = { dag_id: "flood_news_collection", dag_run_id: "manual__audit", group: "events",
    state: "running", status: "up_for_retry", started_at: checked_at, wait_seconds: 125 };
  await page.route("**/api/v1/dataops?*", (route) => route.fulfill({
    json: { checked_at, audit_status: "OK", dependencies: [], pipelines: [],
      publications: [{ id: "REPLAY", status: "READY", record_id: "replay-demo" }] },
  }));
  await page.route("**/api/v1/dataops/runs?*", (route) => {
    const noRuns = new URL(route.request().url()).searchParams.get("group") === "replay";
    return route.fulfill({ json: { checked_at, status: noRuns ? "DEGRADED" : "OK", has_more: false,
      active_status: "OK", failed_status: "OK", runs: noRuns ? [] : [run],
      signals: [{ id: "airflow_scheduler", status: noRuns ? "DEGRADED" : "OK", heartbeat_at: checked_at }] } });
  });
  await page.route("**/api/v1/dataops/run?*", (route) => {
    expect(new URL(route.request().url()).searchParams.get("run_id")).toBe("manual__audit");
    return route.fulfill({ json: { checked_at, status: "OK", run, tasks: [
      { task_id: "publish", map_index: 1, state: "up_for_retry", try_number: 2, wait_seconds: 65,
        log_url: "https://airflow.example/dags/flood_news_collection/runs/manual__audit/tasks/publish/mapped/1" },
    ], has_more: false } });
  });
  await page.route("**/api/v1/dataops/quality?*", (route) => route.fulfill({ json: {
    checked_at, window_start: "2026-12-18T03:00:00Z", status: "OK", has_more: false,
    options: { dataset: ["gold.flood_replay_slot"], pipeline: ["gold_flood_replay"] },
    summary: { check_count: 1, passed_checks: 0, warning_checks: 1, rejected_checks: 0,
      blocked_checks: 0, other_failed_checks: 0, skipped_checks: 0, failed_row_count: null, checks_with_row_count: 0 },
    results: [{ pipeline_run_id: "replay-demo", check_phase: "pre_publish", dataset_id: "gold.flood_replay_slot",
      job_name: "gold_flood_replay", rule_id: "slot_coverage", rule_version: "v1", scope_key: "all",
      severity: "warning", status: "failed", failed_row_count: null, snapshot_table: "gold.flood_replay_slot",
      snapshot_id: "4460109302258277806", checked_at, expected_value_json: "72" }],
  } }));
  await page.route("**/api/v1/dataops/lineage?*", (route) => {
    const query = new URL(route.request().url()).searchParams;
    const table = query.get("table") ?? "gold.flood_replay_slot";
    const snapshot = query.get("snapshot") ?? "4460109302258277806";
    const slot = table === "gold.flood_replay_slot";
    return route.fulfill({ json: {
      status: slot ? "OK" : "NO_DATA", has_more: false,
      roots: [{ table_name: table, snapshot_id: snapshot, role: "output",
        runs: [{ pipeline_run_id: "replay-demo", job_name: "gold_flood_replay", role: "output", code_git_sha: "commit" }] }],
      edges: slot ? [{ root_position: 0, lineage_edge_id: "edge-1", pipeline_run_id: "replay-demo",
        output_table: table, output_snapshot_id: snapshot, input_kind: "iceberg_snapshot",
        input_table: "silver.observed_flood_event", input_snapshot_id: "500", transform_role: "event", mapping_version: "v1" }] : [],
    } });
  });

  await page.goto("/dataops");
  await page.getByRole("button", { name: "Lượt chạy Airflow", exact: true }).click();
  await expect(page.getByText("Heartbeat ·", { exact: false })).toBeVisible();
  await page.getByRole("button", { name: /flood_news_collection/ }).click();
  const task = page.getByRole("row", { name: /publish/ });
  await expect(task).toContainText("Chờ thử lại");
  await expect(task).toContainText("1 phút 5 giây");
  await expect(task.getByRole("link", { name: "Mở log Airflow" })).toHaveAttribute("href", /mapped\/1$/);
  await page.getByLabel("Nhóm pipeline").selectOption("replay");
  await expect(page.getByText("Không có lượt chưa kết thúc hoặc thất bại trên trang này.")).toBeVisible();

  await page.getByRole("button", { name: "Chất lượng dữ liệu", exact: true }).click();
  await page.getByLabel("Khoảng thời gian").selectOption("30");
  await expect(page.getByText("Lượt dòng vi phạm")).toBeVisible();
  await page.getByRole("button", { name: /slot_coverage/ }).click();
  await expect(page.getByText("72", { exact: true })).toBeVisible();
  await page.getByRole("button", { name: /4460109302258277806 · Truy xuất nguồn gốc/ }).click();
  await page.getByRole("button", { name: /silver.observed_flood_event · 500/ }).click();
  await expect(page.getByText("Chưa có liên kết lineage cho bước này.")).toBeVisible();
  await page.getByRole("navigation", { name: "Đường dẫn truy xuất" })
    .getByRole("button", { name: /4460109302258277806/ }).click();
  await expect(page.getByRole("cell", { name: "event", exact: true })).toBeVisible();

  await page.getByRole("navigation", { name: "Mục DataOps" })
    .getByRole("button", { name: "Tổng quan", exact: true }).click();
  await page.getByRole("listitem").filter({ hasText: "Historical Replay" })
    .getByRole("button", { name: "Truy xuất nguồn gốc" }).click();
  await expect(page.getByRole("navigation", { name: "Đường dẫn truy xuất" })).toContainText("Release Replay · replay-demo");
});
