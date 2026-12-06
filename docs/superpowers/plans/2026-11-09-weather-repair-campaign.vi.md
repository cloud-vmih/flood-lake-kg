# Weather repair campaign — Implementation Plan

> Dùng subagent-driven-development/executing-plans. User đã duyệt triển khai flow nhập phạm vi một lần. Giữ nhánh feature/bronze-to-silver-weather, không commit/merge/push tự động.

**Goal:** source DAG tự nối bounded repair batches, resume bền vững và không skip audit lỗi.
**Architecture:** domain campaign state dưới shared staging; runtime facade; CLI bootstrap trước unpause; source DAG self-trigger sau finalize success.
**Tech Stack:** Python, atomic JSON/flock, Airflow3 TriggerDagRunOperator, existing Weather services.
**Spec:** ../specs/2026-11-09-weather-repair-campaign-design.vi.md

## Global Constraints

- Không DAG mới, không đổi Silver policy hoặc xóa snapshot/volume/data.
- ERA5 max1object/run, source khác max24; UTC bounds cố định, không tự tải dependency hoặc window chưa ingest.
- Current branch, không restart active source tasks, không full historical live backfill.
- Một writer/table theo pool đã có; no-progress không self-chain.

## Task 1 — Campaign engine + runtime facade

Files: create pipelines/weather_ingest/repair_campaign.py; modify runtime.py; tests/unit/pipelines/weather_ingest/test_repair_campaign.py.

Consumes coverage_repair_report, write/read immutable plan, GridRegistration, existing _coverage_repair_plan. Produces four runtime methods và RepairCampaignActive theo spec; plan contains campaign_id,batch_sequence.

- [x] Red tests: prepare first plan then mutate fake inventory publication state, continue returns deterministic successor; retry same parent returns same successor; new instance resumes; complete produces no child.
- [x] Red tests: failed audit/no progress, active conflicting request, config/grid mismatch, unsafe ID, empty scope, no timestamp/dependency expansion.
- [x] Implement state atomic/locked, immutable batch plan paths; facade thin wrappers, no changes default scientific transforms.
- [x] Verify all Weather unit tests. Report exact API behavior to Task2/root; no git operations.

Example contract assertion:
```python
assert first['conf']['batch_sequence'] == 0
assert successor == coordinator.continue_repair_campaign(plan, run_id='parent')
assert successor['trigger_run_id'].endswith('000001')
```

## Task 2 — Airflow self-chain integration

Files: weather_ingest/airflow.py, tests/contract/infra/test_dynamic_weather_dags.py, scoped factory tests.

Consumes runtime APIs. Add campaign conf templates; plan task routes auto campaign or existing standalone. Ordinary source run during active campaign skips. Continuation waits finalize success including all cleanup; TriggerDagRunOperator uses deterministic ID, reset_dag_run=False, skip_when_already_exists=True, wait_for_completion=False. No-child is clean skip without failed leaf; failed upstream remains failed.

- [x] Red contract/behavior tests for conf routing, dependencies, no self-trigger after failure, no-child completion, operator flags.
- [x] Implement thin tasks; no direct Meta DB access in worker.
- [x] Verify tests + actual Airflow DagBag import/serialization. No live triggering by agent.

## Task 3 — CLI + docs + verification (root)

Files: cli/app.py (+ dedicated commands module if clearer), tests/unit/test_coverage_cli.py, README.md, runbooks/aoi_coverage_repair.md and original AOI checkpoint.

- [x] Test start command UTC/source/default limit; prepare-only no Airflow call; trigger idempotent; unpause only after control created; CLI errors preserve recoverable state.
- [x] Implement command; source choice resolves existing four configs; status prints source/range/campaign/conf without credentials.
- [x] Full pytest/Ruff + independent review; real DagBag import/serialization và build/recreate Airflow khi idle.
- [x] Smoke Airflow độc lập: production operator tự tạo run con, batch rỗng vẫn hoàn tất, run cuối dừng; hai run success, file DAG tạm đã gỡ.
- [ ] Positive live source campaign <=3hours/1object perrun: đang chờ quyết định với DagRun nguồn cũ còn running; không tự đổi trạng thái lượt cũ. Source pilot root vẫn queued, source DAG pause.
- [x] Update docs with one start command, pause/resume, timestamp-vs-coverage limit, no-progress failure and source DAG IDs unchanged.

## Checkpoint nghiệm thu 09/11/2026

- Code và docs hoàn thiện: 913 tests passed, 1 skipped; Ruff/diff sạch.
- Independent review đã sửa các lỗi ownership namespace, crash sau plan rỗng, predecessor diagnostic và guard foreign run.
- Actual Airflow3.3 import/serialization bốn DAG đã qua. Smoke tạm hai run dùng production TriggerDagRun operator thành công: run0 trigger run1, run1 no-child skip, cả hai DagRun success. Không provider/table operations; smoke file đã gỡ, giữ metadata/log test làm evidence.
- Installed CLI chặn đúng `scheduled__2026-11-08T06:27:00+00:00` qua preflight, không unpause.
- Chưa nghiệm thu source campaign end-to-end: lượt cũ chiếm max_active_runs=1. Campaign `a55749b1c8c54784ad50958c678d6215` batch0 queued; GSMaP paused; không thay trạng thái lượt cũ hoặc xóa dữ liệu.
