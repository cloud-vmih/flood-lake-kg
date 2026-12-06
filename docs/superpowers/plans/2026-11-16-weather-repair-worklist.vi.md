# Weather repair: audit đầu campaign và danh sách cần sửa — Implementation Plan

> **For agentic workers:** dùng `executing-plans` để thực hiện theo từng task, đọc và kiểm thử trước khi chuyển bước. Chưa triển khai code hoặc đổi trạng thái DAG trong công việc lập kế hoạch này. Không tự commit, merge, đổi branch hoặc xóa dữ liệu.

**Goal:** xác định danh sách window cần sửa một lần, lưu bền vững, sau đó chạy các batch từ danh sách này thay vì mỗi continuation tiếp tục tìm phần thiếu trong inventory toàn nguồn.

**Architecture:** campaign có pha chuẩn bị danh sách công việc, pha thực thi theo batch và pha đối soát. Danh sách bất biến theo một bộ snapshot đầu vào; completion được ghi riêng sau khi có bằng chứng Bronze và publication. Tái sử dụng DAG, parser, publisher, quarantine và writer pool hiện tại.

**Tech Stack:** Python, Pydantic, PyIceberg, Airflow, shared staging hiện có. Không cần Spark, database hàng đợi hoặc bảng Iceberg mới cho coordinator.

**Spec:** thiết kế chi tiết tại mục 1–5 của chính file này; kế thừa các guard trong [plan campaign](2026-11-09-weather-repair-campaign.vi.md) và [tối ưu cursor hiện tại](2026-11-15-gsmap-repair-performance.vi.md).

## Ràng buộc chung

- Triển khai trước cho GSMaP Standard; hỗ trợ chung hai stream GSMaP nhưng phải kiểm thử NOW riêng. Giữ ERA5 ở cơ chế hiện tại, giới hạn một acquisition object tháng/run; IFS không tự chuyển theo.
- Giữ business key, object identity, quy tắc chọn revision, kiểm tra DQ và lineage hiện có. Không append tùy tiện các cell vào một slice đang tồn tại; tái sử dụng parser/publisher hiện hành để tạo kết quả đầy đủ và idempotent.
- Giữ campaign ID, bounds, grid/config digest, inventory window gốc và mọi plan đã ký. Batch đã chuẩn bị không được sửa nội dung hoặc limit.
- GSMaP tối đa 168 object/run, fetch 24 object/task, Bronze 96 object/task; một writer mỗi bảng như hiện tại. Pilot limit 1 vẫn hợp lệ.
- Không restart task đang chạy, không tự unpause/trigger campaign khi triển khai. Recreate chỉ tại ranh giới an toàn đã kiểm tra.
- Không dùng việc có `object_id` hoặc watermark đơn thuần để chứng nhận đầy đủ.
- Snapshot mỗi bảng được pin riêng, không tuyên bố đây là transaction snapshot xuyên nhiều bảng. Đầu vào thay đổi sau khi chuẩn bị được kiểm tra ở batch và đối soát cuối.

## 1. Vì sao cần thay đổi

Hiện `RepairCampaign._gsmap_audit()` dùng `audit_cursor` và audit một chunk chưa xác minh. Đây đã giảm phạm vi evidence, nhưng việc tìm candidate vẫn gọi inventory nguồn và tiếp tục lập danh sách thiếu cho mỗi lượt. `_coverage_repair_plan()` cũng tìm revision tương ứng và xác minh trước khi thực thi.

Đích mới: công việc phát hiện thiếu chạy trong pha chuẩn bị, không lặp lại sau mỗi batch. Batch vẫn phải kiểm tra đúng các mục của mình để an toàn khi retry hoặc khi một writer khác đã hoàn tất dữ liệu.

Lưu ý chính xác về dữ liệu đọc: `_coverage_evidence()` hiện đã project metadata gồm cell indices, biến, thời gian, revision; không đọc mảng weather `values`. Plan này không mô tả chi phí hiện tại là quét mọi giá trị raster.

Các lựa chọn:

| Phương án | Ưu điểm | Chi phí/giới hạn |
| --- | --- | --- |
| Giữ cursor hiện tại | Ít thay đổi, đã giảm audit | Vẫn discovery và planning mỗi batch |
| **Danh sách cần sửa trên shared staging** | Tách discovery/execution, resume rõ, dùng hạ tầng hiện có | Cần checksum, checkpoint và migration an toàn |
| Queue bằng bảng Iceberg mới | Có thể truy vấn bằng Trino | Thêm commits/writer contention chỉ để điều phối |

Chọn phương án shared staging. Không thêm một DAG repair độc lập.

## 2. Workflow đề xuất

```mermaid
flowchart TD
    A[Start hoặc resume campaign] --> B{Danh sách đã chốt?}
    B -- Chưa --> C[Pin snapshot và audit metadata theo chunk]
    C --> D[Ghi segment có checksum, checkpoint chuẩn bị]
    D --> E[Chốt manifest danh sách]
    B -- Rồi --> F[Đọc danh sách đã chốt]
    E --> F
    F --> G[Lấy tối đa 168 mục chưa hoàn tất]
    G --> H[Kiểm tra đúng batch và resolve Raw hoặc cache]
    H --> I[Fetch khi cần, scope, register Raw, parse Bronze]
    I --> J[Xác minh Bronze, DQ và publication của batch]
    J --> K[Ghi receipt hoàn tất, chuyển batch]
    K --> F
    F -- Hết mục --> L[Đối soát phạm vi gốc theo chunk]
    L -- Còn thiếu --> M[Tạo generation bổ sung có checksum]
    M --> F
    L -- Đủ bằng chứng --> N[Campaign completed]
```

“Audit một lần” nghĩa là một lượt chuẩn bị logic, có checkpoint và nhiều chunk đọc giới hạn bộ nhớ; không phải một truy vấn khổng lồ hoặc đưa toàn bộ evidence vào RAM. Không giải nén/tải mọi Raw để lập queue. Việc resolve payload được thực hiện giới hạn trong batch thực thi.

Đối soát cuối cũng đọc theo chunk, không gom toàn bộ lịch sử vào một Python list. Chỉ chạy khi queue hiện tại hết việc; không chạy lại cuối mỗi batch.

## 3. Danh sách lưu gì

Dưới thư mục campaign hiện có:

```text
<campaign_id>/
  000035.json                        # plan cũ, giữ nguyên
  worklist-v1/
    generation-000000/
      build-state.json               # tiến độ chuẩn bị; atomic replace
      segments/000000.json           # tối đa 500 window gốc/segment
      segments/000001.json
      manifest.json                  # chỉ chốt sau khi đủ segment
    receipts/000036.json             # kết quả batch, bất biến
    migration.json                   # marker nối từ batch cũ sang worklist
```

Không lặp full manifest inventory trong từng batch plan. Manifest chỉ chứa reference và checksum segment; segment có thể chứa coverage summary cho window đã đủ và các mục cần xử lý. Batch chỉ nạp segment cần thiết. Chốt segment trước rồi mới cập nhật build-state; crash ở giữa không làm mất phần đã ghi, replay so checksum trước khi reuse.

### Manifest và control

| Field | Ý nghĩa |
| --- | --- |
| `schema_version` | `1`, phiên bản artifact worklist |
| `campaign_id`, `generation` | Danh sách thuộc campaign và lượt đối soát nào |
| `source_id`, `stream_ids`, `bounds` | Phạm vi gốc, không tự mở rộng |
| `config_digest`, `grid_digest`, `inventory_digest` | Khóa cấu hình, yêu cầu cell và danh sách window gốc |
| `input_snapshots` | Snapshot ID từng bảng dùng audit; bảng rỗng được ghi rõ |
| `segments` | URI tương đối, checksum, số window, số mục cần sửa |
| `total_windows`, `complete_windows`, `pending_items` | Counter đã đối soát giữa các segment |
| `checksum` | SHA-256 canonical payload, không chứa chính checksum |

Control bổ sung `execution_mode=worklist_v1`, `worklist_manifest_uri`, `worklist_checksum`, `generation`, `next_item_offset`. Đây là trạng thái điều phối, không thay business key của dữ liệu.

### Một mục cần sửa

| Field | Ý nghĩa |
| --- | --- |
| `work_id` | Hash campaign + generation + logical identity + requirement digest |
| `logical_identity` | Source/version/product/stream/window/variables/cycle/options theo quy tắc grouping hiện tại; không chỉ timestamp |
| `candidate_object_ids` | Revision Raw liên quan tại snapshot chuẩn bị |
| `required_digest` | Yêu cầu grid/cell/biến cần đạt |
| `reason_codes` | Ví dụ `missing_cells`, `missing_variables`, `missing_slices`, `missing_publication`, `unknown_raw_coverage` |
| `action_hint` | `reparse_raw`, `rescope_cached_provider`, `fetch_provider`, hoặc `resolve_in_batch` |
| `evidence_refs` | Snapshot và summary đã dùng để phân loại, không lưu mảng giá trị |

`action_hint` không phải lệnh tải bắt buộc: batch kiểm tra lại và có thể skip nếu revision mới đã đáp ứng đầy đủ. `unknown_raw_coverage` là cần xác minh, không coi là đủ hoặc kết luận chắc chắn phải tải lại.

Receipt ghi `batch_sequence`, manifest checksum, work IDs, object IDs thực tế đã publish/được xác nhận đầy đủ, snapshot refs, parser version và proof digest. Chỉ receipt đã xác minh mới được chuyển offset. Failed batch giữ nguyên vị trí để retry.

## 4. Discovery và kiểm chứng

### Chuẩn bị

1. Giữ nguyên tập window ban đầu của campaign; pin metadata snapshot và Bronze/audit snapshot cần đọc.
2. Discovery inventory một lượt, project các cột cần thiết; ghi candidate index vào segment. Metadata thay đổi giữa các chunk không được âm thầm repin.
3. Với mỗi chunk tối đa 500 window: đọc Bronze evidence bằng filter object IDs, project cell/variable/time/revision, đọc publication evidence tương ứng.
4. Dùng lại `plan_coverage_repairs()` và `complete_slice_evidence()` để phân loại; bảo đảm mọi window gốc đều có kết quả, kể cả unknown/không có inventory khả dụng.
5. Ghi segment và checkpoint; chỉ publish manifest `ready` khi tổng window, checksum và coverage counters khớp toàn phạm vi.

Snapshot bị expire hoặc không đọc được: block preparation với thông báo cụ thể, không đổi snapshot ngầm. Trước khi thực thi cần retention đủ cho preparation; sau manifest ready không cần đọc lại snapshot gốc ở mỗi run, nhưng giữ snapshot refs phục vụ provenance.

### Thực thi

- Nạp tối đa limit mục chưa hoàn tất từ manifest. Không discovery toàn nguồn để chọn batch tiếp theo.
- Lookup candidate bằng object IDs đã lưu; dùng output object IDs của các lần publish/retry cùng work item để tìm kết quả mới. Không thay lookup theo ID bằng đọc toàn bảng rồi lọc Python.
- Dùng revision hiện hành đã tìm được để xác minh trước batch; khi không có kết quả mới trong index, an toàn là xử lý lại idempotent, không suy ra rằng chắc chắn phải fetch.
- Resolve Raw/cache chỉ cho batch; kiểm checksum, phạm vi và khả năng tái sử dụng như hiện tại. Không hash tất cả cache trong lịch sử nếu có exact candidate path; fallback lookup phải được đo riêng, không hứa rằng queue tự loại bỏ chi phí này.
- Tái sử dụng fetch/scope/register/parse hiện tại. Ghi Bronze thành công nhưng audit lỗi thì batch chưa done; retry hoàn tất bằng chứng, không ghi receipt giả.

### Cuối campaign

Pin snapshot mới và đối soát mọi window gốc theo chunk. Nếu có mục chưa đủ, tạo generation mới chỉ gồm các mục đó. Không sửa manifest cũ. Chỉ `completed` khi không thiếu và không unknown; lỗi đọc evidence là blocked, không phải zero missing. Nếu dữ liệu bị một writer sửa sau đối soát, kết luận chỉ có giá trị tại snapshot kiểm tra; lượt audit/campaign sau sẽ phát hiện.

## 5. Tương thích campaign đang chạy

- Mặc định campaign legacy tiếp tục cursor cho tới khi có migration tường minh; không suy mode từ việc thấy một file mới.
- Chuyển tại ranh giới sau batch cũ: hoàn tất proof và receipt trước, giữ nguyên plan hiện tại. Tạo danh sách cho toàn bộ window gốc ở snapshot mới; các window vừa xong tự được phân loại complete.
- Preparation có thể tốn thời gian một lần, nhưng có checkpoint và không tải provider hàng loạt. Không chuyển mode nếu chưa có manifest ready.
- `migration.json` ghi old sequence, original limit, old plan checksum, manifest checksum và next sequence. Ghi trước control switch; replay marker phải cho cùng kết quả.
- Control switch dưới coordinator lock; đúng campaign/config/grid/inventory mới được chấp nhận. Nếu crash, resume theo marker và manifest đã chốt. Không sửa/xóa plan, control hoặc successors để ép chuyển.
- Giữ CLI `--limit` gốc khi resume và `--next-batch-limit` cho batch tương lai. Flag đề xuất: `--repair-strategy worklist-v1` khi tạo campaign mới; `--migrate-to-worklist` là yêu cầu chuyển ở ranh giới kế tiếp, không lập tức thay plan đã chuẩn bị.
- Không tự migrate ERA5 trong đợt này. Không tự chuyển Silver hay chạy lại Silver.

## 6. Bản đồ file và thứ tự đọc

| File | Tình trạng | Trách nhiệm, quan hệ gọi |
| --- | --- | --- |
| `pipelines/weather_ingest/repair_worklist.py` | Tạo | Models, canonical checksum, segment store, manifest và receipts; campaign gọi |
| `pipelines/weather_ingest/repair_campaign.py` | Sửa | State machine prepare/execute/reconcile/migrate; điều phối worklist và runtime |
| `pipelines/weather_ingest/runtime.py` | Sửa | Bridge đọc snapshot/evidence, resolve đúng batch và xác minh kết quả; không sở hữu thuật toán queue |
| `pipelines/weather_ingest/coverage_repair.py` | Tái sử dụng/sửa nhỏ | Quy tắc đầy đủ và grouping revision; thêm summary-only mode nếu cần để tránh enrichment trong preparation |
| `storage/iceberg.py` | Sửa | `available_objects` bổ sung snapshot/projection và bounded ID query, default cũ giữ nguyên |
| `pipelines/weather_ingest/bronze.py` | Sửa khi cần | Publication evidence có thể nhận snapshot refs cho preparation; giữ proof current-state khi xác nhận batch |
| `pipelines/weather_ingest/airflow.py` | Sửa | Route strategy, giới hạn XCom, continuation lấy batch từ queue; không tạo DAG mới |
| `cli/commands/weather_repair.py` | Sửa | Flags strategy/migration, hiển thị ready/pending/done/blocked |
| `tests/unit/pipelines/weather_ingest/test_repair_worklist.py` | Tạo | Artifact, paging, checksum, receipts |
| `tests/unit/pipelines/weather_ingest/test_repair_campaign.py` | Sửa | Queue state machine, migration và replay |
| `tests/unit/pipelines/weather_ingest/test_repair_performance.py` | Sửa | Assert bounded evidence queries và số lần discovery |
| `tests/unit/test_weather_repair_start_cli.py` | Sửa | Flags và guard CLI |
| `tests/contract/infra/test_weather_campaign_tasks.py` | Sửa | DAG routing và không đưa full worklist vào XCom |

Mọi path rút gọn trong bảng thuộc `src/flashflood_data/`, trừ `tests/`. Chỉ thêm một module production mới, giữ các file liên quan cạnh pipeline hiện có.

## 7. Tasks triển khai

Mỗi task thực hiện test fail → code tối thiểu → test pass → review. Không tự commit; để người dùng quyết định khi bàn giao.

### Task 1 — Contract và artifact store

**Files:** tạo `src/flashflood_data/pipelines/weather_ingest/repair_worklist.py`, `tests/unit/pipelines/weather_ingest/test_repair_worklist.py`.

**Interfaces dự kiến:**

```python
class RepairWorklistStore:
    def write_segment(self, generation: int, index: int, payload: dict) -> str: ...
    def finalize(self, generation: int, payload: dict) -> str: ...
    def read_batch(self, manifest_uri: str, offset: int, limit: int) -> list[dict]: ...
    def write_receipt(self, sequence: int, payload: dict) -> str: ...
```

- [x] Viết test: cùng payload tạo cùng checksum; segment đã tồn tại chỉ reuse nếu byte khớp; reject path traversal, checksum sai, segment thiếu.
- [x] Test paging với 400 mục, đọc offset 168 limit 168 chỉ trả mục 168–335; spy xác nhận không đọc segment không liên quan.
- [x] Chạy `.venv/bin/pytest -q tests/unit/pipelines/weather_ingest/test_repair_worklist.py`, xác nhận fail trước khi viết store.
- [x] Implement models và store bằng atomic write/fsync + immutable link theo pattern campaign hiện có. Receipt cùng sequence khác proof phải conflict.
- [x] Chạy lại tests; kiểm tra không có artifact ready khi finalize fail.

### Task 2 — Discovery một lượt và preparation có checkpoint

**Files:** sửa `storage/iceberg.py`, `pipelines/weather_ingest/runtime.py`, khi cần `bronze.py` và `coverage_repair.py`; tạo `tests/unit/pipelines/weather_ingest/test_repair_worklist_discovery.py`.

**Interfaces dự kiến:**

```python
# WeatherRuntime
# Mỗi yield là summary cho một chunk; snapshot_refs không được thay đổi giữa các yield.
def discover_repair_work(self, *, windows: list[list[str]],
                         snapshot_refs: dict[str, int | None],
                         chunk_size: int = 500): ...
```

- [x] Test inventory snapshot thay đổi giữa chunk: vẫn dùng snapshot đã pin; snapshot mất phải block.
- [x] Test đủ cell nhưng thiếu biến/giờ/lifecycle vẫn có mục cần sửa; không có inventory cho window gốc phải unknown/blocked rõ ràng, không biến mất khỏi tổng.
- [x] Test preparation không gọi provider fetch, không download Raw, không đọc cột `values`; memory chỉ giữ chunk evidence và summaries.
- [x] Test crash sau segment trước checkpoint: resume reuse segment đúng checksum, không tạo duplicate work IDs.
- [x] Implement snapshot-aware inventory/proof reads với default API cũ giữ nguyên; discovery metadata một lượt, candidate index trong segments, evidence query filter ID mỗi chunk.
- [x] Chạy `.venv/bin/pytest -q tests/unit/pipelines/weather_ingest/test_repair_worklist_discovery.py tests/unit/pipelines/weather_ingest/test_coverage_repair.py`.

### Task 3 — Chạy batch từ danh sách và xác nhận kết quả

**Files:** sửa `repair_campaign.py`, `runtime.py`; sửa `test_repair_campaign.py`, `test_repair_performance.py`.

**Interfaces dự kiến:**

```python
# RepairCampaign; sử dụng RepairWorklistStore của Task 1
# Existing repair_campaign_plan/continue_repair_campaign giữ signature công khai.
def _worklist_plan(self, state: dict, sequence: int, grid) -> dict: ...
def _confirm_worklist_batch(self, state: dict, plan: dict, proof: dict) -> dict: ...
```

- [x] Test: 1.000 window gồm 600 complete, 400 pending tạo ba batch 168/168/64; continuation không gọi lại discovery toàn nguồn.
- [x] Test current batch đã publish nhưng task chết trước receipt: retry xác minh output cũ, không tải lại; không đủ audit thì chưa tăng offset.
- [x] Test revision mới đáp ứng yêu cầu được skip bằng proof, revision thiếu vẫn xử lý; duplicate plan/retry trả cùng successor.
- [x] Implement đọc queue → resolve batch bằng `_coverage_repair_plan` đã thu hẹp lookup → execution path hiện có → proof → receipt → offset → successor.
- [x] Kiểm tra giới hạn không đếm một logical window thay cho nhiều work item khác biến/product; không truncate action mà vẫn đánh dấu cả window done.
- [x] Chạy `.venv/bin/pytest -q tests/unit/pipelines/weather_ingest/test_repair_campaign.py tests/unit/pipelines/weather_ingest/test_repair_performance.py`.

### Task 4 — Đối soát và generation bổ sung

**Files:** sửa `repair_campaign.py`, `runtime.py`; thêm test reconciliation trong `test_repair_worklist_discovery.py` và `test_repair_campaign.py`.

- [x] Test queue hết nhưng một window cũ mất evidence: campaign chưa completed, generation mới chỉ chứa window đó.
- [x] Test đối soát rỗng hợp lệ thì completed; timeout/unknown thì blocked; retry không tạo hai generation cùng nội dung.
- [x] Implement đối soát bằng snapshot mới và chunk bounded như Task 2; immutable generation mới chỉ publish khi kiểm đủ counters. Sau generation bổ sung hoàn tất phải đối soát lại.
- [x] Chạy ba file test worklist/campaign/discovery và xác nhận không có trường hợp `unknown => complete`.

### Task 5 — Migration, CLI và tích hợp DAG

**Files:** sửa `repair_campaign.py`, `airflow.py`, `cli/commands/weather_repair.py`, tests CLI/campaign/DAG contract hiện có.

- [x] Test campaign legacy có prepared plan24: yêu cầu migrate không đổi byte/limit; chỉ chuyển sau proof thành công.
- [x] Test tắt giữa migration marker/control switch và giữa receipt/offset: replay đúng campaign/sequence, không bỏ work, không double trigger.
- [x] Test flags `--repair-strategy worklist-v1`, `--migrate-to-worklist`; reject cho ERA5/IFS trong đợt đầu, giữ CLI cũ và request gốc.
- [x] Implement migration dưới coordinator lock; không giữ lock xuyên một Airflow task khác. Preparation được checkpoint theo chunk để retry; XCom chỉ chứa refs/checksum/counters, không chứa full inventory/worklist.
- [x] Route qua DAG nguồn có sẵn, không thêm DAG hoặc thay fetch/parser. Chưa ready thì không dispatch fetch; failed preparation retry đúng checkpoint.
- [x] Chạy `.venv/bin/pytest -q tests/unit/test_weather_repair_start_cli.py tests/unit/pipelines/weather_ingest/test_repair_campaign.py tests/contract/infra/test_weather_campaign_tasks.py`.

### Task 6 — Benchmark, rollout và tài liệu

**Files:** cập nhật `README.md`, `docs/runbooks/aoi_coverage_repair.md`, `docs/pipeline_performance_optimization_log.md`; artifact đo trong `dataset/qa/`.

- [ ] Chạy full `.venv/bin/pytest -q`, Ruff các file thay đổi, `git diff --check`. Không sửa unrelated dirty work.
- [ ] Đo riêng preparation, batch precheck, fetch, Raw/meta, parse, proof, receipt và continuation; log window/object count cùng snapshot refs. So cùng phạm vi và trạng thái cache nếu kết luận hệ số tăng tốc.
- [ ] Pilot danh sách nhỏ có missing/complete/unknown và một retry cố ý. Assert result identity/checksum/DQ tương đương cơ chế hiện tại.
- [ ] Đo ít nhất ba batch cùng campaign: discovery một lần trong preparation; continuation không quét inventory toàn nguồn; current proof query chỉ dùng IDs của batch và output refs.
- [ ] Kiểm tra pause/task live trước build/recreate, backup control và plan checksum. Chuyển campaign theo migration đã kiểm thử ở Task 5; không đổi trạng thái DAG nếu chưa được yêu cầu.
- [ ] Ghi runbook lệnh thực tế sau khi CLI tồn tại; nêu preparation lần đầu tốn bao lâu, cách xem pending/blocked và retry. Không ghi lệnh flag mới thành lệnh chạy được trước khi implementation hoàn tất.

## 8. Gate hoàn tất

- [ ] Danh sách thiếu/unknown được lưu đủ, checksum đúng, pin input refs và có checkpoint chuẩn bị.
- [ ] Batch chỉ xử lý mục chưa hoàn tất, không tìm lại toàn lịch sử ở mỗi run.
- [ ] Commit Bronze không tự đồng nghĩa done: cần proof publication/DQ và receipt.
- [ ] Retry/crash trước/sau commit không mất việc hoặc tạo kết quả trùng.
- [ ] Migration giữ nguyên campaign, tập window, plan đã ký và giới hạn của batch cũ.
- [ ] Đối soát cuối bắt được thiếu phát sinh và chỉ completed khi đủ bằng chứng.
- [ ] ERA5/IFS không thay đổi hành vi trong rollout đầu; Standard/NOW có regression riêng.
- [ ] Có số đo preparation và ít nhất ba batch thực tế; chưa có số đo thì chỉ tuyên bố correctness, không hứa ETA.

## 9. Kỳ vọng hiệu năng và giới hạn

Tiết kiệm chủ yếu từ bỏ discovery/lập danh sách thiếu lặp lại, không phải bỏ mọi kiểm tra hay bỏ chi phí Iceberg commit. Audit đầu campaign có thể lâu hơn một batch, nhưng chỉ làm một lần mỗi generation và có checkpoint. Fetch, parser, ghi Meta/Bronze và cache fallback vẫn có thể là bottleneck; phải đo riêng trước khi tối ưu thêm.

Danh sách chỉ phủ window đã có trong inventory gốc, không tự tạo timestamp chưa từng ingest giữa start/end. Backfill thời gian chưa có vẫn là nhiệm vụ ingest bình thường. Những window thay đổi sau snapshot chuẩn bị được xử lý qua proof từng batch và đối soát cuối, không sửa ngầm danh sách đã ký.

## Rulings triển khai

- Runtime giữ một index metadata inventory đã pin trong RAM cho mỗi lượt preparation,
  decode Arrow theo batch và lookup theo window; không lặp quét toàn index cho từng
  chunk. Bộ nhớ index tỷ lệ số object metadata, còn Bronze evidence luôn bounded
  theo chunk. Đây là giới hạn rõ ràng với inventory lớn hơn phạm vi local hiện tại;
  chưa triển khai external index trên đĩa. Không giữ mảng weather values trong index.
- Receipt xác minh completion; offset chỉ tăng sau receipt. Các hint từ audit
  metadata-only phải được resolve lại trong batch trước khi quyết định fetch.
- Mode cursor giữ nguyên mặc định; worklist được bật tường minh để không thay đổi
  campaign đang chạy ngoài ý muốn. ERA5/IFS chưa chuyển trong đợt đầu.

## Kết quả triển khai 16/11/2026

Tasks 1–5 hoàn tất, kiểm thử full 1.051 passed/2 skipped và Ruff qua. Đã có local
SQL/Iceberg ba-batch test cho actual config Standard/NOW và pilot catalog thật
sáu window đầy đủ (27,661 giây, không tải payload/ghi bảng). Image/container đã
cập nhật, campaign hiện tại chỉ có migration_pending tại batch47, chưa đổi mode
và vẫn paused. Task6 còn số đo toàn các phase của batch production worklist;
không tuyên bố đã đo tốc độ campaign mới. Chi tiết tại performance log và runbook.
