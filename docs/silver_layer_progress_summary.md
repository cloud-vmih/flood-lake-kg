# Tổng hợp công việc từ giai đoạn xây dựng tầng Silver

**Cập nhật code:** 15/11/2026. Số liệu các lần nghiệm thu cũ giữ nguyên mốc.

> **Phát hiện sau khi tổng hợp:** audit cùng ngày xác minh national AOI chưa phủ
> local hydro AOI, gây thiếu 16 reach HydroRIVERS, 3 cell GSMaP và 4 cell ERA5.
> Hai basin liên quan vẫn có trong Bronze/Silver basin. Các kết quả smoke lịch sử
> bên dưới giữ nguyên mốc kiểm chứng nhưng không chứng minh coverage hiện tại đủ.
> [Plan repair](superpowers/plans/2026-11-08-aoi-coverage-repair.vi.md) đã triển khai
> code; AOI bundle và HydroRIVERS Raw/Bronze mới đã apply, giữ nguyên 179 basin.
> Weather/Silver đang pilot; chưa chứng nhận đủ coverage toàn lịch sử. Trạng thái
> vận hành tại [runbook](runbooks/aoi_coverage_repair.md).

Tài liệu tổng hợp các phần đã thực hiện khi chuyển sang Bronze → Silver: nền tảng
Spark/Sedona, DQ/quarantine, Basin Topology, Weather Aggregation, sửa lỗi, tối ưu
hiệu năng và kế hoạch còn lại. Bao gồm những điều chỉnh Bronze Weather hỗ trợ
đường đi lên Silver; không liệt kê lại toàn bộ lịch sử crawl/static landing trước đó.

**Cách đọc trạng thái:** “đã triển khai” là có code và kiểm thử được ghi nhận;
“đã chạy dữ liệu thật” chỉ áp dụng phạm vi đã nêu. Hoàn tất implementation không
đồng nghĩa mọi backfill, mọi provider và mọi gate production đều đã nghiệm thu.
Số liệu dưới đây lấy từ các lần kiểm chứng đã ghi nhận, không phải truy vấn mới
toàn bộ catalog MinIO/Polaris ngày 08/11.

## 1. Kết quả tổng thể

| Hạng mục | Đã thực hiện | Trạng thái |
| --- | --- | --- |
| Kiến trúc Bronze → Silver | Chốt Spark/Sedona làm engine transform/publish; Airflow điều phối, Python chuyên dụng qua staging | Đã áp dụng cho Basin và Weather |
| Shared Spark runtime | Submit gateway, session, snapshot pinning, build signature, staging, publisher, DQ và audit | Đã triển khai và tái sử dụng |
| DQ/quarantine | Fatal/reject/warning, quality evidence, object/row rejection và audit/apply Bronze cũ | Đã có framework và tích hợp; nghiệm thu theo từng pipeline |
| Basin Topology | Chuẩn hóa L12, lọc AOI thủy văn Sơn La, dựng graph downstream và ghi hai bảng Silver | Đã chạy qua Spark/Polaris/MinIO; ghi nhận 179 basin |
| Weather Aggregation | Grid–basin weights, normalize, aggregate, DQ, ưu tiên GSMaP, publish theo tháng và recovery | Đã triển khai; người dùng xác nhận xong implementation |
| Bronze Weather hỗ trợ Silver | Batch parse/commit, sửa trạng thái fetch audit, tra lifecycle theo batch và đo timing | Đã sửa, có phép đo trước/sau |
| Static Basin Features | Giữ kernel terrain/hydrology/soil/land-cover/population và plan ETL | Teammate đang làm pipeline; chưa tính là hoàn tất |
| River Network | Revision/snapshot pinning, Spark/Sedona normalize/topology/overlay, DQ/quarantine, runtime/audit và DAG hai task | Đã có code và fixture 15/11; chưa trigger production |
| Events và các domain Exposure | Cập nhật plan/dependency và ownership bảng | Chưa triển khai đầy đủ |

## 2. Kiến trúc và cách tổ chức code đã chốt

```mermaid
flowchart TD
  D["Airflow DAG"] --> R["Domain runtime: plan + pin snapshot"]
  R --> G["spark-submit-gateway"]
  G --> J["Spark application / Sedona"]
  J --> T["Domain transform"]
  T --> Q["Shared DQ + rule domain"]
  Q -->|accepted / warning| P["Iceberg publisher"]
  Q -->|reject| QR["Quarantine"]
  P --> S["Output snapshots"]
  S --> M["Publish manifest"]
  M --> A["Runtime finalize Meta audit"]
```

- DAG chỉ khai báo task, dependency, pool/retry và gọi runtime; không chứa GIS,
  thuật toán thủy văn hoặc SQL transform dài.
- Runtime phía Airflow lập plan, submit/monitor Spark, đọc kết quả và audit.
- Spark job chạy normalize/aggregate/overlay/DQ và commit Iceberg.
- Python/Rasterio/NLP chuyên dụng có thể tạo Parquet staging; không để nhiều
  mapped Python worker cùng ghi bảng Silver.
- Mỗi domain có package riêng trong `src/flashflood_data/pipelines/`; dùng
  `src/flashflood_data/shared/spark/` cho cơ chế kỹ thuật chung.
- XCom giữ ID, snapshot, URI, count/status; không truyền raster hoặc DataFrame.

Các service Spark local đã có trong Compose: `spark-master`, `spark-worker`,
`spark-submit-gateway` và service `spark-submit` chạy job một lần. Spark driver
được tách khỏi Airflow scheduler. Polaris quản lý catalog Iceberg, MinIO giữ file.

**File chính:** [compose.yaml](../compose.yaml),
[Dockerfile Spark](../infra/docker/spark/Dockerfile),
[submit gateway](../spark/jobs/submit_gateway.py),
[kiến trúc Spark](spark_bronze_to_silver_architecture.md).

## 3. Nền tảng Spark dùng chung đã xây

| Thành phần | Vai trò đã có | File trong `src/flashflood_data/shared/spark/` |
| --- | --- | --- |
| Contract Airflow–Spark | DTO request/result, input/output snapshots và staging | `models.py` |
| Spark session | Cấu hình Spark/Sedona, Iceberg REST catalog, MinIO, UTC | `session.py` |
| Submit/entrypoint | Gọi gateway, nạp job domain, monitor và lấy result | `submit.py`, `cli.py` |
| Snapshot/build | Pin input, signature xác định, quyết định build/repair/skip | `snapshots.py` |
| Staging | Artifact theo run/batch, schema/checksum và bằng chứng hoàn tất | `staging.py` |
| DQ adapter | Compile Spark SQL rules, tách accepted/rejected và tạo quarantine | `quality.py` |
| Publisher | Kiểm schema/business key, kiểm thay đổi và ghi append/merge/overwrite có kiểm soát | `publish.py` |
| Manifest | Đọc/ghi result manifest MinIO qua request có chữ ký | `manifest.py` |
| Audit/factory | Ghi run, quality, snapshot ref, lineage và ghép dependency | `audit.py`, `runtime.py` |

Build identity gắn với input snapshots, config/policy/algorithm/contract version.
Cùng build đã đủ evidence thì skip; thiếu output/audit thì repair theo cơ chế
domain. Snapshot pin giúp input mới commit giữa lúc chạy không tự lọt vào build.

Publisher được bổ sung `TimestampMergeScope`: cùng một khoảng UTC nửa mở dùng
cho change detection và MERGE. Chặn source row nằm ngoài scope trước khi ghi;
caller không truyền scope giữ hành vi trước. Weather đang dùng scope theo tháng.

Đọc chi tiết: [Shared Spark README](../src/flashflood_data/shared/spark/README.md).

## 4. DQ framework và quarantine

Đã tách ba vai trò để pipeline dùng chung cơ chế nhưng vẫn có rule nghiệp vụ riêng:

| Vị trí | Vai trò |
| --- | --- |
| `shared/quality/` | Finding, policy, quyết định publish/reject, quarantine identity và audit chung |
| `shared/spark/quality.py` | Thực thi rule trên Spark DataFrame, tránh collect toàn dataset |
| `pipelines/<domain>/quality.py` | Điều kiện cụ thể của basin/weather, unit/range/coverage/topology |

Disposition được áp dụng:

- **Fatal:** block đơn vị publish tương ứng như object/build; không công bố nó
  thành output thành công khi checksum/file/CRS/contract sai nghiêm trọng.
- **Row reject:** row hợp lệ vẫn publish; row lỗi giữ bằng chứng trong
  `quarantine.rejected_rows`.
- **Warning:** vẫn publish theo policy, giữ quality warning/evidence; không tự
  biến thiếu dữ liệu thành giá trị 0.

Đã có `quarantine.rejected_objects`, `quarantine.rejected_rows` và
`meta.quality_results`. Rejection identity không dùng run ID để retry không
nhân evidence cùng input/policy/rule. DQ Silver vẫn kiểm lại dữ liệu sau transform,
vì Bronze hợp lệ không bảo đảm phép join, unit conversion hoặc aggregation luôn đúng.

Đã có DAG manual `bronze_quality_backfill` cho Bronze trước khi bật DQ:

- `mode=audit`: ghi đánh giá/evidence, không rewrite Bronze và không gọi provider.
- `mode=apply`: sửa/reprocess có chọn lọc từ Raw còn trong MinIO.
- Raw mất/hết hạn: ghi `mark_raw_unavailable`, không âm thầm tải lại.

Framework có thể được Gold dùng tiếp, nhưng chưa coi là đã tích hợp vào Gold khi
chưa có Gold domain job. Runbook và code:
[DQ/quarantine](runbooks/data_quality_and_quarantine.md),
[quality migration](../src/flashflood_data/pipelines/quality_migration/README.md).

## 5. Pipeline Basin Topology

**DAG:** `silver_basin_topology` — manual, một active run, task publish dùng
`silver_writer`. Đây là domain Bronze → Silver đầu tiên đã chạy thật.

**Input:** `bronze.basin_polygon_raw` ở một pinned snapshot, gồm HydroBASINS và
BasinATLAS; AOI thủy văn Sơn La L12 đã dựng trước.

**Đã thực hiện:**

1. Chọn revision của hai nguồn trong pinned snapshot và xác định tập basin theo AOI.
2. HydroBASINS làm nguồn chính geometry/topology; BasinATLAS chỉ bổ sung metric allowlist.
3. Parse ID, chuẩn hóa null/sentinel, sửa geometry khi có thể, chuẩn hóa EPSG:4326,
   WKB/bbox và geometry hash.
4. Xây cạnh downstream, phân biệt `internal`, `exits_AOI`, `terminal` và kiểm cycle.
5. Tính thứ tự upstream-first bằng Kahn; đưa rank về Spark qua DataFrame join.
6. Chạy DQ/quarantine, MERGE và ghi Meta/snapshot/lineage.

**Output:** `silver.dim_basin`, `silver.basin_edge`. Kết quả được ghi nhận là
**179 basin** thuộc AOI thủy văn Sơn La; Bronze quốc gia rộng hơn vẫn được giữ.
Không đưa metric length/drop/slope của cạnh basin vào như dữ liệu đã tính khi
chưa có producer đúng grain.

**Tối ưu đã sửa:** bỏ biểu thức `CASE` một nhánh mỗi basin để gán rank; thay bằng
join rank DataFrame. Planner đọc Arrow batch và chỉ giữ identity cần thiết;
không collect toàn geometry Bronze về Airflow.

**Thứ tự đọc code:** `config.py` → `models.py` → `reader.py`/`scope.py` →
`normalize.py` → `topology.py` → `quality.py` → `planner.py` → `spark_job.py` →
`runtime.py` → `airflow.py`.

[Package Basin](../src/flashflood_data/pipelines/silver_basin/README.md) ·
[Config](../config/pipelines/silver/basin_topology.yaml) ·
[DAG](../airflow/dags/silver_basin_topology.py).

## 6. Pipeline Weather Aggregation

**DAG:** `silver_weather_aggregation` — hai task Airflow:
`plan_weather_build_task` và `execute_weather_plan`. Số task ít vì runtime điều
phối nhiều Spark application bên trong; mỗi tháng là một application riêng.

### 6.1. Input/output và các bước ETL

Pin ba input: `bronze.weather_raster_slice`, `silver.source_grid`,
`silver.dim_basin`. Không tạo source grid mới trong bước aggregation.

| Bước | Đã thực hiện | File domain |
| --- | --- | --- |
| Grid–basin weights | Sedona intersect cell/basin trong EPSG:6933, tạo diện tích giao và trọng số | `weights.py` |
| Normalize | Chuẩn hóa variable/unit/window; GSMaP rate → lượng theo window; ERA5 accumulation → lượng theo giờ | `normalize.py` |
| Aggregate | Căn `cell_indices[i]` với `values[i]`, tính trung bình có trọng số trên cell hợp lệ | `aggregate.py` |
| Coverage/DQ | Ghi coverage, không đổi nodata thành 0; ngưỡng hiện tại 0,8 để xuất giá trị | `quality.py`, config |
| Identity | Business key theo source/product/basin/version/window/biến/layer/revision | `revisions.py`, `models.py` |
| Source preference | GSMaP hợp lệ ưu tiên cho mưa; ERA5 là fallback cho đúng window | `preference.py` |
| Publish | MERGE theo tháng, cleanup ERA5 dư, quarantine và manifest | `spark_job.py` |
| Điều phối | Plan/signature, weights khi cần, lần lượt từng tháng, đọc manifest và audit cuối | `pipeline.py`, `runtime.py`, `airflow.py` |

**Output:** `silver.grid_basin_weight`, `silver.basin_weather_value`.
Một dòng weather là một observation theo basin và context biến/window/source,
không gom mọi loại weather vào một row hay một mảng cell ở Silver.

Precipitation/runoff chuẩn là `mm` với `value_kind=interval_sum`; soil moisture
là `m3/m3` với `value_kind=instantaneous`. Cell thiếu làm giảm coverage. Coverage
được chặn về tối đa 1 khi sai số cộng số thực rất nhỏ; mẫu số weighted mean vẫn
dùng tổng weight thực, không dùng giá trị coverage đã clamp.

### 6.2. Policy ưu tiên GSMaP

- Chỉ loại ERA5 precipitation khi có GSMaP hợp lệ cho đúng basin/version,
  window_start/end, biến, layer, unit và value kind.
- GSMaP 0 mm là dữ liệu hợp lệ. Null, âm, NaN/vô cực hoặc coverage dưới ngưỡng
  không được dùng để loại ERA5 fallback.
- NOW và Standard vẫn là hai observation; window NOW lệch 30 phút không bị xóa
  chỉ vì Standard có window khác. Policy hiện tại không gộp NOW/Standard thành một row.
- Runoff, soil moisture và nguồn IFS giữ provenance riêng; không áp policy mưa
  sang tất cả biến.
- Khi GSMaP tới muộn, publish xong mới cleanup các ERA5 precipitation đã có
  nguồn thay thế. Nếu GSMaP cũ đang được tính lại thành invalid/null, dòng cũ đó
  không được tham gia lựa chọn để làm mất fallback.

### 6.3. Chạy theo tháng và hồi phục sau khi dừng

1. Runtime ghi `meta.pipeline_runs=running`, kiểm manifest của weights/tháng.
2. Manifest hợp lệ đúng build → reuse kết quả, không submit lại application đó.
3. Chưa có manifest → Spark xử lý tháng, commit Silver, cleanup và quarantine.
4. Sau khi các bước publish xong mới ghi manifest chứa snapshot và kết quả DQ.
5. Đủ mọi tháng → gom quality/snapshot/lineage vào Meta, rồi chốt run thành công.

Nếu down container, các tháng đã commit vẫn còn. Những kết quả Meta chưa chốt có
thể được đọc lại từ manifest khi retry cùng build. Nếu commit xong nhưng chưa
ghi manifest, tháng đó tính lại và MERGE chống trùng. Nếu run không được tiếp tục,
Meta có thể chưa phản ánh đủ các tháng đã publish.

Chạy cùng snapshot/config đã hoàn tất trả skip. Input/config đổi thì signature
đổi và runtime có thể xét lại mọi tháng; **chưa có dirty-window incremental chi
tiết**. Không coi checksum/hash revision là bộ đếm thời gian để sort mới nhất.

[Package Weather](../src/flashflood_data/pipelines/silver_weather/README.md) ·
[Config](../config/pipelines/silver/weather_aggregation.yaml) ·
[DAG](../airflow/dags/silver_weather_aggregation.py).

## 7. Lỗi Silver Weather đã xử lý và tối ưu

| Vấn đề đã gặp | Nguyên nhân/xử lý đã thực hiện |
| --- | --- |
| Spark không lập được plan MERGE weights | Source anti-join chính target; materialize phần weights cần ghi bằng local checkpoint trước MERGE |
| Application toàn snapshot tạo shuffle lớn, driver nặng | Chia application theo tháng; đọc đúng tháng và một giờ predecessor ERA5 |
| Normalization ERA5 tạo lineage/plan quá lớn | Reliable checkpoint trên thư mục driver/worker cùng mount; tránh mất block của local checkpoint cho dữ liệu lớn |
| Giá trị ERA5 00 UTC đầu tháng null | File hai tháng có checksum/revision khác nhau; cho nối predecessor khác cycle tại biên tháng, trong cùng cycle vẫn yêu cầu revision khớp |
| Assertion unit khi source preference chạy trên lazy aggregation/DQ | Checkpoint accepted rows trước preference; checkpoint selection trước MERGE để cắt plan và target self-reference |
| Khó tìm lỗi gốc Spark | Gateway giữ traceback; log bắt đầu/kết thúc application có tháng, thời gian, reuse và output snapshot |
| Tháng càng về sau càng lâu | Change detection/MERGE chỉ join hash, chưa giới hạn target theo thời gian; thêm scope tháng vào cả hai bước và chặn source ngoài scope |
| Phép đo bị ảnh hưởng bởi memory pressure | Ghi nhận host gần hết 8 GB swap, I/O wait cao; fixture Spark dùng heap 512 MB đã qua, không suy mọi chậm trễ đều do logic ETL |

Reliable checkpoint là dữ liệu trung gian trên đĩa dùng chung để cắt Spark plan;
không phải tất cả checkpoint đều giữ toàn bộ dữ liệu trên RAM. Local checkpoint
weights chỉ dùng cho tập nhỏ. Artifact trung gian khác với Iceberg snapshot hay
publish manifest dùng cho resume.

### Kết quả đã ghi nhận

| Phạm vi/mốc đo | Kết quả |
| --- | --- |
| Basin Topology đã publish | 179 basin L12 Sơn La |
| Weights trong lần smoke/migration Weather | 1.817 dòng grid–basin weight |
| Weather tháng 01–02/2020 sau policy GSMaP | 1.805.759 dòng; 1.618 dòng mưa ERA5 fallback |
| Chuyển policy cho hai tháng trên | Dọn 256.142 dòng ERA5 precipitation dư; đối chiếu snapshot cũ không mất fallback hoặc tạo key trùng |
| Một basin coverage thấp trong lần kiểm tra | Coverage khoảng 0,385, dưới ngưỡng 0,8 nên value null có chủ đích; không tự điền 0 |
| Tháng 10–12/2021 trước bounded MERGE | Khoảng 321–329 giây/application |
| Sáu tháng 01–06/2022 sau bounded MERGE | Khoảng 91–110 giây/application |

Các số dòng hai tháng là kết quả lịch sử, không phải tổng bảng hiện tại sau các
lần backfill tiếp theo. Phép đo tốc độ là các tháng khác nhau trong cùng run local,
không phải benchmark A/B cùng input hay cam kết thời gian trên máy teammate.
Thay policy hoặc DELETE row hiện hành không tự giải phóng các snapshot/file cũ.

Nguồn phép đo và chi tiết kiểm chứng:
[nhật ký tối ưu pipeline](pipeline_performance_optimization_log.md).

## 8. Điều chỉnh Bronze Weather trong giai đoạn này

Đây là phần hỗ trợ nguồn dữ liệu lên Silver, không phải pipeline Silver mới.

- Bronze giữ raster slice với `cell_indices`/`values` cùng grid version; aggregate
  theo basin thực hiện tại Silver.
- ERA5 Bronze giữ accumulation gốc; sửa đổi unit/giờ thuộc normalization Silver,
  không làm mất số liệu provider ở Bronze.
- Gom GSMaP fetch theo ngày/session, Raw/Meta theo batch và Bronze theo batch
  object; không commit Iceberg sau mỗi giờ/cell riêng lẻ.
- Fetch thành công được chốt attempt `succeeded` trước commit audit tập trung,
  tránh mọi batch Raw/Meta phải overwrite lại từ `running` sang `succeeded`.
- Inventory/lifecycle tra theo danh sách asset/object IDs của batch, thay vì
  đọc từng object hoặc đọc toàn bộ rồi lọc Python.
- Bổ sung phase timing để tách thời gian parse pixel khỏi commit/audit/lifecycle.

Các batch trong phép đo GSMaP: Raw/Meta 24 object/task, Bronze 96 object/task.
Raw/Meta giảm trung vị từ 158,4 xuống 17,5 giây/task; Bronze từ 352,5 xuống
126,9 giây/task. Cỡ mẫu và bối cảnh nằm trong nhật ký performance; audit lifecycle
vẫn còn chi phí ghi Iceberg, chưa kết luận mọi nút thắt đã hết.

**Code:** `src/flashflood_data/pipelines/weather_ingest/` và
`src/flashflood_data/storage/iceberg_tables.py`.

## 9. Kiểm thử, vận hành và tài liệu bàn giao

- Có unit test domain, contract schema/DAG, integration test runtime qua boundary
  giả lập, test skip/retry/manifest/audit.
- Có regression Spark/Iceberg thật bằng bảng tạm cho normalization, preference
  GSMaP, fallback, replay, late arrival và MERGE giới hạn tháng.
- Bộ test tập trung dùng để kiểm chứng bản bounded MERGE ngày 07/11 ghi nhận
  **86 passed**, Ruff qua; đây là số đo của nhóm test đó, không phải tổng mọi test
  trong repository và không phải một lần chạy test mới cho tài liệu này.
- Smoke thật Basin/Weather đã được thực hiện trên phạm vi nêu ở trên; không
  đồng nhất test mock với end-to-end trên toàn bộ lakehouse.
- Airflow cài package vào image nên merge code runtime/parse cần rebuild image.
  Spark job đọc `src/` qua mount, application mới nạp source mới; dependency/JAR
  hoặc Dockerfile Spark đổi thì cần build image Spark tương ứng.
- README đã bổ sung setup test, nhóm test Bronze/Silver Weather, lint và lệnh
  Spark smoke. Giữ dữ liệu/manifest khi cập nhật container, không dùng reset volume
  như một bước bắt buộc sau merge.

Tài liệu đã cập nhật: [README](../README.md#phát-triển-và-kiểm-tra),
[schema contract](schema_contract/data.md),
[roadmap](pipeline_architecture_and_roadmap.md),
[TODO ưu tiên](implementation_priority_todo.md),
[phân công hai người](phan_cong_trien_khai_silver_2_nguoi.md),
[mô tả ETL Static Feature](silver_basin_static_features_etl.md).

## 10. Phần đang làm và phần chưa làm

| Domain | Phần còn lại |
| --- | --- |
| Static Basin Features | Teammate hoàn thiện reader/planner/staging/DQ/Spark publisher/DAG từ kernel hiện có; không tính kernel thành một pipeline đã publish |
| River Network | HydroRIVERS → reach, directed river edge, river–basin |
| Flood Events | Hai DAG: mention extraction → event/evidence/basin; cần Bronze evidence trước production |
| Facilities | DAG riêng chuẩn hóa facility và relation basin; không cần chờ River |
| Population | DAG riêng WorldPop → population grid có revision; giữ cell identity và serialize source_grid writer với weather |
| Road Network | DAG riêng node/edge/road–basin, giữ bridge/tunnel/ford/layer; graph quality có gate riêng |
| River Crossings | DAG riêng đọc Road + River hoàn tất, tìm giao cắt có evidence; không suy hazard/passability |

Exposure đã được tách bốn plan, chưa triển khai bốn DAG trong code. Ngoài Static
Feature đang làm, còn **6 nhóm domain / 7 DAG**; tính cả Static là **7 nhóm / 8 DAG**.
Gold, Serving, KG, dashboard, semantic search/Qdrant và document chunk chưa thuộc
phạm vi hoàn tất Silver hiện tại.

Kế hoạch hiện hành: [hoàn thiện Silver](superpowers/plans/2026-11-08-silver-remaining-pipelines.vi.md).
Thứ tự trước mắt: Người 1 làm River Network, Người 2 tiếp tục Static Feature;
Road/Crossings và Flood Events/Facilities/Population theo dependency/phân công mới.

## 11. Đoạn tóm tắt ngắn để báo cáo

Đã xây nền tảng xử lý Bronze → Silver bằng Spark/Sedona kết nối Iceberg, Polaris
và MinIO, tích hợp DQ/quarantine, snapshot pinning và lineage. Đã triển khai
pipeline lưu vực L12 cho AOI thủy văn Sơn La và pipeline tổng hợp thời tiết từ
raster slice lên basin, gồm chuẩn hóa đơn vị/thời gian, trọng số không gian,
coverage và ưu tiên mưa GSMaP. Đã bổ sung xử lý theo tháng, manifest để tiếp tục
sau lỗi, sửa lỗi ERA5 tại biên tháng và tối ưu phạm vi đọc khi MERGE; các tháng
được đo sau sửa giảm từ khoảng 5,4 phút xuống 1,5–1,8 phút. Static Feature đang
được teammate hoàn thiện; các pipeline sông, sự kiện lũ và Exposure đã có kế hoạch
triển khai riêng.
