# Data schema contract — FloodLakeKG Sơn La

Tài liệu này là **data dictionary của schema đích** từ Raw đến Gold, cùng các contract dành cho Serving và Knowledge Graph. Bảng Iceberg vật lý được tạo khi pipeline tương ứng gọi `ensure_table`. [Schema contract tổng quan](../son_la_flood_schema_contract.md) · [Kiểm kê bảng hiện có](../../README.md#4-dữ-liệu-đã-có-trên-lakehouse-local)

Contract đích của Gold Impact, Serving và KG đã chốt theo kế hoạch ngày 07/12/2026. Assessment CURRENT 3 giờ và pipeline kịch bản đường bộ đã có code. Ba bảng Impact, manifest công bố, API theo release và KG Neo4j mô tả phần triển khai tiếp theo. [Kế hoạch chính thức](../superpowers/plans/2026-12-07-gold-kg-impact-evacuation-routing.vi.md)

Các thiết kế tham chiếu nằm trong [schema ngoài phương pháp hiện tại](outside_current_method.md).

Các sơ đồ Mermaid dưới đây biểu diễn quan hệ logic; bảng dữ liệu bên dưới mới là danh sách thuộc tính. `PK`/`FK` là ràng buộc cần pipeline kiểm tra vì Iceberg không tự thực thi khóa ngoại. `!` là không null, `?` là có thể null. Kiểu `timestamp` là UTC; `geometry_wkb` là WKB `binary` kèm `crs`/bbox. `json` nghĩa là chuỗi JSON có schema version cho tới khi có `struct`/`map` vật lý. ID basin luôn là chuỗi `HYBAS_ID` **level 12**; mọi tham chiếu tới basin dùng đủ `(basin_id, basin_version)`. `object_id` là SHA-256 ổn định, còn Iceberg snapshot ID là `long` và phải đi với tên bảng.

Đi nhanh theo tầng: [Raw Tomorrow.io](#0-raw-tomorrow) · [Meta](#1-meta--quản-trị-xuyên-tầng) · [Quarantine](#1a-quarantine--bằng-chứng-dữ-liệu-bị-chặn-hoặc-loại) · [Bronze](#2-bronze--dữ-liệu-đã-parse-theo-nguồn) · [Silver](#3-silver--dữ-liệu-chuẩn-hóa-và-quan-hệ-không-gian) · [Gold/Serving](#4-gold-và-serving--mô-hình-đánh-giá-sản-phẩm) · [KG](#5-knowledge-graph) · [QA](#6-kiểm-tra-contract-trước-khi-tạo-bảng).

### Khóa định danh và chạy lại an toàn

**Surrogate key** là ID đại diện cho một thực thể, còn **idempotency key** là khóa dùng để nhận ra cùng một đầu ra khi job chạy lại. Hai khóa có thể trùng nhau nếu ID được tạo *xác định* từ business key; UUID ngẫu nhiên hoặc ID tăng tự động trên mỗi lần chạy không chống được ghi trùng. `ingest_run_id`/`pipeline_run_id` chỉ định danh lần chạy để audit, không được thêm vào khóa bản ghi nghiệp vụ chỉ để tránh xung đột.

Thiết kế hiện dùng `(basin_id, basin_version)` làm khóa tự nhiên của basin. Có thể thêm `basin_key = SHA-256(basin_id, basin_version)` để FK ngắn hơn, nhưng phải kiểm tra ánh xạ 1–1 với cặp gốc; riêng surrogate key không thay được `event_basin` vì một event có thể thuộc nhiều basin. Việc chống trùng dựa vào **business key/grain đầy đủ + cách ghi**, không dựa vào số cột của FK.

| Tầng/bảng | Khóa nhận diện cùng một kết quả | Quy tắc khi retry hoặc chạy lại |
| --- | --- | --- |
| `meta.source_objects` | `object_id = SHA-256(source_id, source_version, asset_id, selection, checksum, manifest_schema_version)` sau chuẩn hóa JSON | Cùng ID và cùng payload/URI thì tái sử dụng; cùng ID nhưng identity khác thì báo conflict; file đổi checksum là object mới có chủ đích. |
| Bronze parsed | Khóa grain ghi ở tiêu đề từng bảng, ví dụ `(object_id, source_feature_id)` | Chạy lại cùng parser không append thêm hàng. Writer có thể thay nhiều object nhỏ trong một transaction; mỗi object vẫn giữ khóa, quality và lineage riêng. Nếu parser đổi, output của các object được chọn được thay nguyên tử; snapshot Iceberg cũ giữ bản parse trước. |
| Silver versioned | Business key ghép ID nguồn với `basin_version`, `feature_build_version`, `topology_version` hoặc version tương ứng | Cùng key và cùng nội dung thì skip; cùng key nhưng nội dung khác thì fail và điều tra hoặc cấp version mới, không âm thầm append. |
| Gold | `assessment_id` định danh kết quả đánh giá. `release_id` định danh bộ kết quả tác động đã ghim đầu vào. `scenario_id` định danh kịch bản đường bộ. | Cùng facts và policy thì dùng lại ID. Facts có hiệu lực thay đổi có thể tạo assessment revision hoặc release mới. |
| `gold.basin_assessment_summary` | Assessment set × basin/version × policy | View chọn cửa sổ và mức tổng hợp theo policy có version. |
| Knowledge Graph | Node, edge và evidence được truy theo ID trong cùng `graph_version`. | Upsert khi dựng version. Sau khi `READY`, giữ nguyên graph để giải thích và phát lại release cũ. |

Iceberg không thực thi unique constraint cho các khóa logic này. Writer phải kiểm tra trùng trong batch, đọc trạng thái hiện có, ghi nguyên tử theo key/partition, retry khi commit conflict và kiểm tra uniqueness sau ghi. Với hai writer đồng thời cùng một key, thao tác đọc rồi append vẫn có thể tạo trùng. Cần tuần tự hóa theo nguồn/bảng hoặc kiểm soát xung đột và kiểm tra lại sau commit. Hiện `static_source_landing` giới hạn một DAG run tại một thời điểm. Writer ngoài DAG ghi cùng lúc vẫn có thể làm `meta.source_objects` trùng khóa. Các writer cho bảng đích cần thực thi các quy tắc tương ứng khi triển khai.

## 0. Raw Tomorrow.io

Thiết kế pilot lưu một JSON bất biến và manifest trong MinIO Raw cho mỗi
forecast revision tại một điểm. Collector phát receipt Kafka sau khi lưu
payload. Spark Structured Streaming dùng receipt để đọc và xử lý cho Redis.
Airflow dùng cùng Raw object để ghi Bronze và Meta theo batch.
[Plan Tomorrow.io](../FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)

| Nhóm thuộc tính manifest | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id`, `source_version`, `product` | string ! | `tomorrow_io`, phiên bản nguồn đã xác minh và `precipitation_1min`. |
| `asset_id`, `object_id`, `forecast_revision_id`, `location_id` | string ! | Asset logic, ID Raw theo contract dùng chung, revision nội dung và mã điểm. |
| `selection_json` | json ! | Scope, tọa độ EPSG:4326 và lựa chọn sản phẩm dùng khi gọi. |
| `source_uri`, `object_uri`, `manifest_uri`, `sha256`, `size_bytes` | string !, string !, string !, string !, long ! | URI nguồn đã bỏ thông tin xác thực, hai URI MinIO và bằng chứng kiểm tra file. |
| `issued_at`, `retrieved_at`, `window_start`, `window_end` | timestamp ?, timestamp !, timestamp !, timestamp ! | Giờ phát hành nếu có, giờ đầu tiên hệ thống thu nhận revision và khoảng hiệu lực forecast. |
| `manifest_schema_version` | int ! | Phiên bản cấu trúc manifest đọc bởi worker và Airflow. |

Mỗi lần poll lại được audit riêng. Cùng revision giữ Raw object và mốc thu
nhận đầu tiên. Thời hạn giữ Raw theo policy nguồn và bằng chứng archive,
DQ cùng lineage trong `meta.object_lifecycle`.

## 0A. Raw GeoNames Việt Nam

`static_source_landing` đăng ký nguồn `geonames_vnm`. MinIO giữ `VN.zip` nguyên bản và manifest với `asset_id=geonames-vnm-vn-zip-<version>`, `selection={"country":"VN"}`, URL nguồn, checksum SHA-256, kích thước và ngày thu nhận. Tái sử dụng file đã tải nếu định danh và checksum khớp. Khi thu nhận đợt dữ liệu khác, đổi phiên bản cấu hình để lưu bất biến archive mới. Nội dung mới tạo `object_id` mới. Phạm vi Sơn La được áp dụng khi chuẩn hóa Silver để lần mở rộng sau có thể dùng lại archive.

## 1. Meta — quản trị xuyên tầng

```mermaid
flowchart LR
  SR["source_registry"] --> SO["source_objects<br/>ĐÃ CÓ"]
  SR --> IW["ingest_watermarks"]
  IA["ingest_attempts"] --> SO
  DR["dataset_registry"] --> PR["pipeline_runs"]
  PS["parameter_sets"] --> PR
  PR --> TR["table_snapshot_ref"]
  PR --> QR["quality_results"]
  TR --> LE["lineage_edges"]
  SO --> LE
  DR --> QR
  TR --> RR["risk_release_manifest"]
  QR --> RR
```

Meta là **control plane dùng chung** cho raw, Bronze, Silver, Gold và các projection sau đó: danh mục nguồn/bảng, run, chất lượng, snapshot và lineage. Nó không chứa bản sao pixel hay feature nghiệp vụ. `meta.source_objects` chỉ kiểm kê file raw; `meta.ingest_watermarks` giới hạn khoảng planner phải quét cho từng stream động; `meta.table_snapshot_ref` và `meta.lineage_edges` theo dõi các bảng về sau. Airflow logs/metrics, quyền MinIO và quyền catalog được thực thi ở hệ thống tương ứng; các bảng Meta chỉ giữ tham chiếu, trạng thái và bằng chứng cần truy vấn/tái lập.

### `meta.source_registry` — một dòng / `(source_id, source_version)`; đích

**Vai trò:** Danh mục các nguồn và phiên bản được phép ingest, kèm thông tin provider và phạm vi sử dụng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id` | string ! PK | Mã nguồn ổn định từ registry cấu hình. |
| `source_version` | string ! PK | Phiên bản sản phẩm/dataset nguồn. |
| `provider` | string ! | Tổ chức phát hành. |
| `dataset` | string ! | Tên bộ dữ liệu. |
| `license_uri` | string ? | URL hoặc mã điều khoản sử dụng. |
| `coverage_ref` | string ? | Tham chiếu AOI/extent được công bố. |
| `refresh_sla_minutes` | int ? | Chu kỳ mong đợi; null với nguồn không định kỳ. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực của cấu hình nguồn. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực; null nếu hiện hành. |

### `meta.source_objects` — một dòng / `object_id`; **đã có**

**Vai trò:** Sổ kiểm kê file nguồn bất biến đã lưu trong MinIO, nối file với nguồn, checksum và lần ingest.

Các kiểu/null dưới đây đối chiếu trực tiếp với `source_objects_arrow_schema()` trong `src/flashflood_data/storage/iceberg.py`. Bốn thời điểm nhà cung cấp đang là `string` ở schema vật lý hiện tại; parser tầng sau mới chuẩn hóa chúng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK | ID bất biến theo content/selection. |
| `asset_id` | string ! | Asset logic trong catalog. |
| `source_id` | string ! | Nguồn cung cấp. |
| `source_version` | string ! | Phiên bản nguồn. |
| `source_type` | string ! | Loại nguồn. |
| `product` | string ! | Sản phẩm của nguồn. |
| `basin_level` | int ? | Level đã chọn từ đầu; 12 với HydroBASINS/BasinATLAS L12. |
| `object_uri` | string ! | URI payload gốc trong MinIO. |
| `manifest_uri` | string ! | URI manifest của payload. |
| `media_type` | string ! | MIME/định dạng file. |
| `size_bytes` | long ! | Kích thước payload. |
| `checksum_algorithm` | string ! | Thuật toán checksum. |
| `checksum` | string ! | Digest của payload. |
| `source_uri` | string ! | URL hoặc vị trí lấy nguồn ban đầu. |
| `provider_issued_at` | string ? | Mốc phát hành do provider cung cấp, chưa ép kiểu. |
| `model_run_time` | string ? | Chu kỳ mô hình nếu là dữ liệu dự báo. |
| `valid_time` | string ? | Mốc thời gian dữ liệu mô tả. |
| `available_at` | string ? | Mốc dữ liệu có thể được biết từ nguồn. |
| `retrieved_at` | timestamp ! | Thời điểm hệ thống lấy file. |
| `first_seen_at` | timestamp ! | Thời điểm hệ thống lần đầu thấy object. |
| `ingest_run_id` | string ! | Lần ingest đã đăng ký object. |
| `status` | string ! | Trạng thái object; chỉ object đã xác minh mới `available`. |
| `selection_json` | json ! | AOI, level, layer và lựa chọn tải nguồn. |
| `provider_metadata_json` | json ! | Header/ETag/metadata nguồn chưa chuẩn hóa. |

### `meta.derived_objects` — một dòng / `object_id`; schema vật lý đã bổ sung 06/11/2026

Registry riêng cho raster thủy văn dẫn xuất, không dùng `meta.source_objects`.
Các field bắt buộc: `object_id`, `object_uri`, `checksum`, `size_bytes`, `media_type`,
`basin_id`, `basin_version`, `feature_build_version`, `algorithm_version`, `role`,
`input_object_ids_json`, `pipeline_run_id`. Chỉ đăng ký sau khi URI cuối đã tồn tại
và checksum khớp; identity gồm basin/build/role/checksum. Source DEM được truy qua
`input_object_ids_json`. Kernel hydrology hiện thử nghiệm, chưa nghiệm thu production.
Registry cũng chứa derived JSON cache metric với role `cache_<group>`. Cache giữ
producing run/build đầu tiên và được feature lineage tham chiếu khi reuse; không
coi đây là Raw object hay là bằng chứng feature đã qua DQ. DQ chạy lại ở mỗi build.

### `meta.ingest_watermarks` — một dòng / `(source_id, product, stream_id, spatial_scope_id)`; **đã có contract**

**Vai trò:** Giữ cursor operational bền vững cho từng product/stream động. Bảng này giảm khoảng cần lập kế hoạch; inventory `meta.source_objects` vẫn là bằng chứng authoritative rằng Raw object đã commit.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id` | string ! PK/FK | Nguồn sở hữu stream, ví dụ `gsmap`. |
| `product` | string ! PK | Product có vòng đời riêng, ví dụ `gauge_standard_v8`. |
| `stream_id` | string ! PK | Request/cycle family có chung nhịp và cursor. |
| `spatial_scope_id` | string ! PK | Phiên bản AOI subset; mở rộng AOI tạo cursor riêng để không coi vùng mới là đã ingest. |
| `cursor_time` | timestamp ! | Cuối khoảng liên tục đã có Raw hoặc `NO_DATA` hợp lệ. |
| `last_safe_end` | timestamp ! | Mốc provider-safe quan sát ở lần cập nhật gần nhất. |
| `last_run_id` | string ! | Airflow run cập nhật cursor. |
| `status` | string ! | `ready`, `gap` hoặc `failed`. |
| `updated_at` | timestamp ! | Thời điểm ghi cursor UTC. |
| `detail_json` | json ! | Chi tiết gap/NO_DATA có schema version; `{}` khi không có. |

Backfill explicit không cập nhật bảng này. Catch-up chỉ tăng `cursor_time` qua chuỗi cửa sổ liên tục; một object ở 12:00 không che được lỗ hổng 11:00.

### `meta.object_lifecycle` — một dòng / `object_id`; **đã có contract**

**Vai trò:** Theo dõi retention và điều kiện xóa payload Raw động mà không làm mất bằng chứng Bronze.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | Object trong `meta.source_objects`. |
| `retention_class` | string ! | `durable` với GSMaP Standard/ERA5-Land hoặc `transient_7d` với NOW/IFS. |
| `storage_status` | string ! | `available`, `eligible_for_expiry`, `delete_failed` hoặc `expired`. |
| `expires_at` | timestamp ? | Hạn sớm nhất được xem xét xóa; null với object bền vững. |
| `bronze_snapshot_id` | long ? | Snapshot đã materialize object vào Bronze. |
| `quality_status` | string ! | `passed`, `warning`, `failed` hoặc `pending`; chỉ `passed|warning` đủ điều kiện cleanup. |
| `lineage_edge_id` | string ? | Cạnh lineage Raw → Bronze dùng làm bằng chứng. |
| `deleted_at` | timestamp ? | Lúc payload và manifest Raw đã xóa thành công. |
| `last_checked_at` | timestamp ! | Lần cleanup đánh giá object gần nhất. |
| `reason` | string ? | Giải thích giữ lại, đủ điều kiện hoặc lỗi xóa. |

Cleanup NOW/IFS chỉ chuyển sang `expired` sau khi hết 7 ngày, có Bronze snapshot, QA
`passed|warning`, lineage và MinIO xác nhận đã xóa payload lẫn manifest. Object có rejected slice
mang `failed` nên tiếp tục được giữ. GSMaP Standard và ERA5-Land không có
`expires_at`; bảng Bronze và metadata audit không bị xóa bởi policy này.

### `meta.ingest_attempts` — một dòng / `(ingest_run_id, source_id, asset_id, attempt_no)`; đích

**Vai trò:** Nhật ký từng lần thử tải hoặc đăng ký asset, kể cả các lần thất bại để truy lỗi và retry.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `ingest_run_id` | string ! PK | Run ingest. |
| `source_id` | string ! PK | Nguồn đang lấy. |
| `asset_id` | string ! PK | Asset đang lấy. |
| `attempt_no` | int ! PK | Số lần thử trong run. |
| `request_fingerprint` | string ! | Hash request/selection để tái lập. |
| `http_status` | int ? | HTTP status nếu có gọi API. |
| `error_code` | string ? | Mã lỗi retry/validation. |
| `started_at` | timestamp ! | Bắt đầu thử. |
| `ended_at` | timestamp ? | Kết thúc thử. |
| `status` | string ! | `running`, `succeeded`, `failed`, `skipped`. |

### Audit phiên Tomorrow.io — đề xuất

Airflow đồng bộ audit từ SQLite theo batch. `meta.ingest_attempts` tiếp tục
ghi kết quả tải theo khóa ingest hiện có. Hai bảng dưới ghi diễn biến phiên
và chi tiết quota theo request. SQLite giữ trạng thái vận hành và quyết định
quota khi gửi HTTP.

| Bảng và khóa | Thuộc tính | Ý nghĩa |
| --- | --- | --- |
| `meta.monitoring_sessions`, `(session_id, state_revision)` | `session_id` string !, `state_revision` int !, `scope_id` string !, `basin_id` string !, `basin_version` string !, `location_ids` list<string> !, `trigger_kind` string !, `trigger_release_id` string ?, `status` string !, `reason_code` string ?, `started_at` timestamp !, `changed_at` timestamp !, `closed_at` timestamp ? | Một thay đổi trạng thái của phiên thủ công hoặc tự động. Mỗi phiên tự động tham chiếu release đủ điều kiện đã kích hoạt. |
| `meta.api_usage`, `request_id` | `request_id` string !, `budget_day` date !, `source_id` string !, `product` string !, `location_id` string !, `session_ids` list<string> !, `retry_of` string ?, `request_fingerprint` string !, `forecast_revision_id` string ?, `reserved_at` timestamp !, `sent_at` timestamp ?, `finished_at` timestamp ?, `http_status` int ?, `usage_status` string ! | Một lần reserve cho một HTTP request, gồm retry. Một call dùng chung điểm có thể phục vụ nhiều phiên. Fingerprint liên kết với `meta.ingest_attempts`. |

### `meta.pipeline_runs` — một dòng / `pipeline_run_id`; đích

**Vai trò:** Ghi lại một lần chạy ETL hoặc mô hình cùng code, cấu hình, kết quả và trạng thái QA.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `pipeline_run_id` | string ! PK | ID lần xử lý. |
| `orchestrator_run_id` | string ? | Airflow DAG run ID. |
| `job_name` | string ! | Bước parse/harmonize/model. |
| `code_git_sha` | string ? | Commit code tạo output. |
| `image_digest` | string ? | Digest container chạy job. |
| `config_hash` | string ! | Hash cấu hình đầu vào. |
| `parameter_set_id` | string ? FK | Bộ tham số dùng bởi job. |
| `started_at` | timestamp ! | Bắt đầu job. |
| `finished_at` | timestamp ? | Kết thúc job. |
| `published_at` | timestamp ? | Lúc output qua QA và được phép cho tầng sau đọc; null nếu chưa publish. |
| `status` | string ! | Trạng thái run. |
| `retry_count` | int ! | Số lần retry của run. |
| `input_row_count` | long ? | Số bản ghi đầu vào. |
| `output_row_count` | long ? | Số bản ghi đầu ra. |
| `quality_result_json` | json ? | Tóm tắt QA; chi tiết từng rule ở `meta.quality_results`. |
| `metrics_json` | json ? | Số đo có schema version như source lag, processing lag, duration, retry. |
| `error_code` | string ? | Mã lỗi nếu thất bại. |

### `meta.table_snapshot_ref` — một dòng / `(pipeline_run_id, table_name, iceberg_snapshot_id, role)`; đích

**Vai trò:** Liên kết pipeline run với các Iceberg snapshot đã đọc hoặc tạo để tái lập kết quả.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `pipeline_run_id` | string ! PK/FK | Run sử dụng hoặc tạo snapshot. |
| `table_name` | string ! PK | Tên bảng đầy đủ catalog/namespace/table. |
| `iceberg_snapshot_id` | long ! PK | Snapshot của **bảng đó**. |
| `role` | string ! PK | `input` hoặc `output`. |
| `created_at` | timestamp ! | Lúc ghi quan hệ run–snapshot. |
| `quality_status` | string ! | QA của snapshot trong run. |

### `meta.parameter_sets` — một dòng / `parameter_set_id`; đích

**Vai trò:** Quản lý bộ tham số có phiên bản dùng trong các phép tính và đánh giá.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `parameter_set_id` | string ! PK | Bộ tham số bất biến. |
| `parameter_type` | string ! | Loại cấu hình, ví dụ `scs_cn` hoặc `risk_policy`. |
| `method_version` | string ! | Phương pháp/thuật toán hiệu chỉnh. |
| `parameters_json` | json ! | Các tham số khác và schema version. |
| `beta` | double ? | Trường tương thích cho hệ số `Kb = beta × Tc` của bộ tham số diễn toán. |
| `alpha_1h` | double ? | Trường tương thích cho hệ số suy giảm theo giờ của bộ tham số diễn toán. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực nghiệp vụ. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |
| `is_active` | boolean ! | Trạng thái lựa chọn mặc định, không thay version. |

### `meta.dataset_registry` — một dòng / `(dataset_id, contract_version)`; đích

**Vai trò:** Danh mục các dataset/bảng qua mọi tầng, kèm owner, contract, phân loại truy cập và chính sách lưu giữ.

`dataset_id` là tên bảng đầy đủ `catalog.namespace.table` hoặc ID sản phẩm raw được quản trị; khác `source_id`, vốn định danh nhà cung cấp/bộ nguồn. Bảng này **mô tả** policy, không thay cơ chế cấp quyền thật tại MinIO/catalog/query engine.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `dataset_id` | string ! PK | ID dataset/bảng ổn định. |
| `contract_version` | string ! PK | Phiên bản schema và quy tắc dữ liệu. |
| `layer` | string ! | `raw`, `bronze`, `silver`, `gold`, `serving`, `kg`. |
| `description` | string ! | Nội dung, grain và mục đích sử dụng. |
| `owner` | string ! | Nhóm/người chịu trách nhiệm dữ liệu. |
| `source_id` | string ? FK | Nguồn chính nếu là sản phẩm raw/parsed một nguồn. |
| `schema_ref` | string ! | URI/path tới schema contract có version. |
| `data_classification` | string ! | Ví dụ `public`, `internal`, `restricted`. |
| `license_id` | string ? | License nguồn/kế thừa; null nếu chưa xác minh và bị chặn publish công khai. |
| `retention_policy_ref` | string ! | Chính sách giữ/xóa theo loại dataset. |
| `freshness_sla_minutes` | int ? | SLA độ mới; null với static không định kỳ. |
| `quality_policy_id` | string ! | Bộ rule QA áp dụng; rule nằm trong code/config có version. |
| `access_policy_ref` | string ! | ID policy được thực thi ở MinIO/catalog/query engine. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực bản contract. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |

### `meta.quality_results` — một dòng / `(pipeline_run_id, check_phase, dataset_id, rule_id, rule_version, scope_key)`; đích

**Vai trò:** Ghi kết quả từng phép kiểm tra dữ liệu để quyết định publish, cảnh báo hoặc quarantine.

Rule/threshold nằm trong code/config có version; bảng này lưu **kết quả chạy**, không lưu một bản copy rule engine. Check trước commit có thể chưa có snapshot ID; check sau commit phải ghi đủ cặp bảng/snapshot. Failure ở mức hàng ghi `sample_uri`/`scope_key` để điều tra, không nhét toàn bộ hàng lỗi vào JSON.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `pipeline_run_id` | string ! PK/FK | Run được kiểm tra. |
| `check_phase` | string ! PK | `pre_commit`, `post_commit`, `pre_publish`. |
| `dataset_id` | string ! PK | Dataset được kiểm tra. |
| `rule_id` | string ! PK | Rule, ví dụ `basin_unique`, `raster_coverage`. |
| `rule_version` | string ! PK | Phiên bản rule và cách tính ngưỡng. |
| `scope_key` | string ! PK | `all`, partition, object ID hoặc basin ID. |
| `severity` | string ! | `fatal`, `warning`, `info`. |
| `status` | string ! | `passed`, `failed`, `error`, `skipped`. |
| `observed_value_json` | json ? | Giá trị thống kê đo được. |
| `expected_value_json` | json ? | Ngưỡng/giá trị kỳ vọng. |
| `failed_row_count` | long ? | Số hàng vi phạm nếu rule kiểm theo hàng. |
| `sample_uri` | string ? | URI mẫu lỗi hoặc danh sách quarantine. |
| `snapshot_table` | string ? | Bảng Iceberg được kiểm sau commit. |
| `snapshot_id` | long ? | Snapshot của `snapshot_table`; cùng null nếu chưa commit. |
| `checked_at` | timestamp ! | Thời điểm kiểm tra. |

### `meta.lineage_edges` — một dòng / `lineage_edge_id`; đích

**Vai trò:** Nối trực tiếp từng raw object hoặc input snapshot với output snapshot mà một pipeline run tạo ra.

`meta.table_snapshot_ref` chỉ liệt kê snapshot cùng tham gia một run; bảng này giải quyết trường hợp một run có nhiều input **và** nhiều output, tránh suy sai rằng mọi input tạo mọi output. Một input phải có **đúng một** dạng tham chiếu: `input_object_id` hoặc cặp `(input_table, input_snapshot_id)`. Chỉ ghi edge sau khi output snapshot đã commit. Provenance chi tiết theo basin/feature vẫn ở `silver.basin_feature_lineage`; KG dùng `kg.evidence` cho node/edge.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `lineage_edge_id` | string ! PK | Hash ổn định của run, input, output và role. |
| `pipeline_run_id` | string ! FK | Run tạo quan hệ input–output. |
| `input_kind` | string ! | `raw_object` hoặc `iceberg_snapshot`. |
| `input_object_id` | string ? FK | Raw object nếu `input_kind=raw_object`. |
| `input_table` | string ? | Bảng input nếu `input_kind=iceberg_snapshot`. |
| `input_snapshot_id` | long ? | Snapshot của `input_table`. |
| `output_table` | string ! | Bảng Iceberg output. |
| `output_snapshot_id` | long ! | Snapshot của `output_table`. |
| `transform_role` | string ! | Vai trò input, ví dụ `dem`, `soil`, `forcing`, `labels`. |
| `mapping_version` | string ? | Phiên bản parser/transform/mapping. |
| `created_at` | timestamp ! | Lúc edge được đăng ký. |

### `meta.risk_release_manifest` — một dòng / `release_id`; đích

**Vai trò.** Công bố đồng thời assessment, tác động và khả năng tiếp cận cho dashboard, API định tuyến và replay. Writer commit các đầu ra Gold trước, kiểm tra bằng chứng và tham chiếu snapshot, rồi ghi manifest `PUBLISHED` cuối cùng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `release_id`, `fact_digest` | string ! PK, string ! | ID và hash SHA-256 từ facts có hiệu lực, phạm vi, target, phiên bản và policy. Các mốc chọn được cùng tập facts có thể dùng lại release. Giờ chạy scheduler và giờ publish nằm ngoài hash. |
| `simulation_id` | string ? | Bắt buộc với `run_mode=simulation`, null ở các chế độ khác. Thứ tự generation, mã release và quyền đọc tách theo phiên. Các bảng tác động liên kết qua `release_id`. |
| `scope_id`, `run_mode`, `product_view`, `generation` | string !, string !, string !, long ! | Context công bố và số thứ tự tăng trong context. `run_mode` theo assessment. Contract release chính thức dùng `CURRENT` và dành `PROJECTED` cho nhánh dự phóng. |
| `target_times` | list<timestamp> ! | Tập mốc UTC được công bố. Mỗi `target_time` của bảng con phải thuộc tập này. |
| `as_of_time`, `road_status_time`, `published_at`, `freshness_deadline` | timestamp ! | Mốc biết dữ liệu, mốc hiệu lực dùng để chọn báo cáo đường, giờ phát hành và hạn độ mới của release. |
| `assessment_set_ids` | list<string> ! FK | Các tập đánh giá CURRENT 3 giờ đã audit dùng cho Impact, Routing và báo cáo ưu tiên. |
| `assessment_window_refs` | json ? | Danh sách `{target_time, window_hours, assessment_set_id}` với cửa sổ 1, 3 hoặc 6 giờ. Tất cả bộ đọc từ cùng snapshot Gold trong `input_snapshot_refs`. Tham chiếu 3 giờ khớp `assessment_set_ids`. Bản cũ và bản mô phỏng có thể để null. |
| `basin_version`, `graph_version`, `road_version`, `routing_aoi_version` | string ! | Phiên bản basin, KG, mạng đường và AOI định tuyến cần ghim đồng thời. |
| `routing_profile_version`, `access_build_version`, `routing_policy_id` | string ! | Phiên bản hồ sơ chi phí, bộ điểm nối và policy lọc cạnh dùng trong release. |
| `input_snapshot_refs` | json ! | Danh sách `{table_name, iceberg_snapshot_id, role}` cho assessment, mapping, dân số, cơ sở, graph nền, hồ sơ chi phí, điểm nối và evidence đường. |
| `output_snapshot_refs` | json ! | Danh sách `{table_name, iceberg_snapshot_id, row_count}` của ba đầu ra Impact. Số dòng đếm theo `release_id`. |
| `coverage_summary` | json ! | Theo target và profile, giữ số chiều cạnh trong graph, số đã đánh giá, số thiếu coverage, số ngoại lệ đã commit và số đối tượng theo trạng thái. |
| `coverage_ref`, `coverage_sha256` | string ! | URI và checksum của bằng chứng đọc được theo khóa `(target_time, road_edge_id, direction, vehicle_profile_id)`. Chỉ những khóa đã xác minh đầy đủ mới được dùng để suy ra trạng thái nền khi thiếu dòng Impact. |
| `pipeline_run_id`, `status` | string ! FK, string ! | Run lần đầu công bố, tham chiếu `meta.pipeline_runs`. Manifest chỉ nhận trạng thái `PUBLISHED`. |

Metadata của run đang xử lý hoặc thất bại nằm trong `meta.pipeline_runs`. Truy vết DQ và snapshot qua `meta.quality_results`, `meta.table_snapshot_ref` và `meta.lineage_edges`. Serving chọn bản hợp lệ mới nhất trong đúng context theo thời điểm hiệu lực rồi đến generation. Bản bổ sung lịch sử vẫn truy được theo ID. Replay chọn release theo slot và cutoff. Khi bằng chứng đóng hoặc mở đường hết hiệu lực làm đổi tập facts, pipeline đánh giá lại tại mốc phù hợp và công bố release mới nếu kết quả thay đổi.

Cửa sổ phân tích bổ sung chỉ được ghim sau khi đối chiếu nhóm đánh giá trong audit, phạm vi basin và snapshot Gold đã chốt. Bản đồ trả `available_assessment_windows` theo mốc và `assessment_window_status` cho cửa sổ đang xem. Trạng thái `MISSING` vẫn giữ ranh giới và tách khỏi `data_status` của từng lưu vực. Bản đồ mưa ngoài Gold có thể hiển thị giá trị Silver theo snapshot ghi kèm. Release và Replay đã công bố giữ nguyên tham chiếu sau backfill.

Bằng chứng coverage là danh sách khóa đã kiểm đầy đủ trong một artifact bất
biến, có schema version và cùng `road_version` với manifest. Kích thước tập
khóa và số dòng ngoại lệ dùng để đối chiếu DQ. Khi đọc trạng thái một cạnh,
cần kiểm khóa cụ thể trong tập này.

### Quan sát vận hành và quyền truy cập

Airflow giữ task log/retry; `meta.pipeline_runs` giữ trạng thái, row count, thời điểm publish và metrics tổng hợp; `meta.quality_results` giữ kết quả rule. Dashboard/alert đọc các nguồn đó và theo dõi source lag, processing lag, freshness, QA failure, commit error. Log chi tiết và metrics time series không cần nhân bản toàn bộ vào Iceberg.

`meta.dataset_registry` ghi owner, classification, license và `access_policy_ref`, nhưng **MinIO, Polaris/catalog và query/API** mới là nơi thực thi quyền. Ingest, ETL và consumer dùng service account riêng; raw/restricted không tự mở cho API. Audit truy cập lấy từ log của các hệ thống thực thi, không coi một hàng registry là bằng chứng đã chặn truy cập.

## 1A. Quarantine — bằng chứng dữ liệu bị chặn hoặc loại

Quarantine là data plane cho bằng chứng DQ, dùng chung cho Raw, Bronze, Silver và Gold. Finding tổng hợp
vẫn nằm ở `meta.quality_results`; hai bảng dưới đây giữ object hoặc row cụ thể không được publish.
`rejection_id` là SHA-256 của identity logic gồm input, target, policy và rule, không chứa
`pipeline_run_id`, nên retry upsert cùng một rejection thay vì nhân dòng.

### `quarantine.rejected_objects` — một dòng / `rejection_id`; **đã có contract**

**Vai trò:** Ghi object Raw hoặc input snapshot bị fatal DQ và vì vậy không được tạo output ở tầng đích.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `rejection_id` | string ! PK | Hash ổn định của input, target, policy và rule. |
| `pipeline_run_id` | string ! FK | Run gần nhất phát hiện hoặc repair rejection. |
| `layer` | string ! | `raw`, `bronze`, `silver` hoặc `gold`. |
| `target_dataset_id` | string ! | Dataset lẽ ra nhận output. |
| `source_id` | string ? | Nguồn nếu input là Raw object. |
| `object_id` | string ? FK | Raw object bị chặn; loại trừ với cặp input snapshot. |
| `input_table` | string ? | Bảng input nếu block ở grain snapshot/build. |
| `input_snapshot_id` | long ? | Snapshot đi cùng `input_table`. |
| `scope_key` | string ! | Object, build hoặc logical group mà rule kiểm tra. |
| `quality_policy_id` | string ! | Policy name/version/content hash. |
| `rule_id` | string ! | Rule fatal. |
| `rule_version` | string ! | Phiên bản rule. |
| `reason_code` | string ! | Mã lý do dùng cho xử lý/reprocess. |
| `detail_json` | json ! | Observed/expected evidence đã loại credential. |
| `evidence_uri` | string ? | URI tới evidence lớn; không chứa signed credential. |
| `rejected_at` | timestamp ! | Lúc rejection được ghi gần nhất. |

Phải có đúng một input identity: `object_id`, hoặc đủ cặp `(input_table, input_snapshot_id)`.

### `quarantine.rejected_rows` — một dòng / `rejection_id`; **đã có contract**

**Vai trò:** Giữ row bị loại trong khi các row hợp lệ của cùng object/build vẫn được publish.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `rejection_id` | string ! PK | Hash ổn định của input row, target, policy và tập rule. |
| `pipeline_run_id` | string ! FK | Run gần nhất ghi rejection. |
| `layer` | string ! | `bronze`, `silver` hoặc `gold`. |
| `target_dataset_id` | string ! | Bảng nghiệp vụ đã loại row. |
| `object_id` | string ? FK | Raw object sinh row; loại trừ với input snapshot. |
| `input_table` | string ? | Bảng input cho Silver/Gold. |
| `input_snapshot_id` | long ? | Snapshot đi cùng `input_table`. |
| `source_record_key` | string ! | Khóa row ổn định từ nguồn/domain. |
| `quality_policy_id` | string ! | Policy được áp dụng. |
| `rule_ids` | list<string> ! | Các rule làm row bị reject. |
| `reason_codes_json` | json ! | Danh sách reason code chuẩn hóa. |
| `record_json` | json ? | Evidence nhỏ, không chứa binary lớn hoặc secret. |
| `record_uri` | string ? | URI tới Parquet/evidence lớn. |
| `parser_version` | string ? | Parser/transform tạo row. |
| `rejected_at` | timestamp ! | Lúc rejection được ghi gần nhất. |

Phải có ít nhất một trong `record_json` hoặc `record_uri`. Row reject không tồn tại trong bảng
nghiệp vụ; row warning vẫn được publish với `quality_status=warning` và có finding trong Meta.

### Trách nhiệm DQ theo tầng

| Tầng | Fatal block | Row reject | Warning vẫn publish |
| --- | --- | --- | --- |
| Raw/Landing | checksum/size sai, payload hỏng hoặc không đọc được | Không áp dụng vì grain là object | Metadata hỗ trợ thiếu nhưng payload vẫn xác minh được |
| Bronze static | container/CRS không dùng được, parse rỗng | key/geometry/bbox của feature lỗi | geometry repair, bbox clamp, field tùy chọn thiếu |
| Bronze weather | mảng lệch, grid thiếu/thừa cell, unit/window sai | một raster slice vi phạm miền vật lý | clamp trong tolerance, null ratio mềm |
| Bronze Tomorrow.io | Raw checksum sai, JSON hỏng hoặc không xác định được điểm/revision | một interval sai, mưa âm/vô hạn hoặc cùng khóa với giá trị mâu thuẫn | thiếu giờ phát hành, interval chưa có giá trị hoặc chưa xác minh unit. Giữ giá trị gốc và cờ chất lượng |
| Silver | input snapshot/schema/topology/build invariant lỗi | business row có lỗi cô lập được | coverage, freshness hoặc match confidence dưới ngưỡng mềm |
| Gold | input chưa đủ/fresh, source priority hoặc mass balance sai | output record cô lập được | output suy giảm chất lượng nhưng còn dùng được |

Mỗi pipeline phải ghi `quality_policy_id`. Gold phải giữ riêng trạng thái thiếu dữ liệu và
mức ưu tiên. Policy, input snapshot và logical scope tham gia identity
quarantine/checkpoint để retry không tạo bản ghi trùng.

## 2. Bronze — dữ liệu đã parse theo nguồn

```mermaid
flowchart LR
  SO["meta.source_objects<br/>raw file trên MinIO"] --> BP["basin_polygon_raw"]
  SO --> AB["admin_boundary_raw"]
  SO --> RR["river_reach_raw"]
  SO --> OF["osm_feature_raw"]
  SO -.-> GP["geonames_place_raw"]
  SO --> RC["raster_coverage"]
  SO --> HE["historical_event_raw"]
  SO --> WV["weather_raster_slice"]
```

`source_objects` giữ tham chiếu tới **file nguồn bất biến** trong MinIO; `raster_coverage` chỉ mô tả band/tile sau khi đọc header, không chép pixel vào hàng Iceberg. Một object có thể sinh nhiều hàng Bronze. Các trường `ingest_run_id`, `parser_version`, `quality_status` thuộc schema của từng bảng Bronze parsed và được liệt kê trong sơ đồ draw.io.

### `bronze.basin_polygon_raw` — một dòng / `(object_id, source_feature_id)`; đích

**Vai trò:** Lưu từng polygon HydroBASINS/BasinATLAS L12 trong subset Việt Nam + một hop thượng nguồn. Tên và giá trị field được giữ theo nguồn; BasinATLAS chỉ đọc allowlist phục vụ topology, area, terrain QA, hồ/đập, land cover, runoff/discharge QA và exposure để tránh nhân toàn bộ hơn 300 thuộc tính vào Bronze. Provider archive đầy đủ nằm ở local `dataset/`; Raw/MinIO giữ ZIP subset cùng manifest chứa checksum nguồn và AOI.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | File HydroBASINS/BasinATLAS L12 gốc. |
| `source_feature_id` | string ! PK | Feature ID nguyên trạng trong file. |
| `source_id` | string ! | Provider/dataset để giải nghĩa raw fields. |
| `source_fields_json` | json ! | Thuộc tính gốc không đổi tên. Với BasinATLAS: `HYBAS_ID`, `NEXT_DOWN`, `NEXT_SINK`, `MAIN_BAS`, `DIST_SINK`, `DIST_MAIN`, `SUB_AREA`, `UP_AREA`, `PFAF_ID`, `SORT`, `ele_mt_sav`, `ele_mt_smn`, `ele_mt_smx`, `slp_dg_sav`, `sgr_dk_sav`, `lka_pc_sse`, `dor_pc_pva`, `rev_mc_usu`, `for_pc_sse`, `crp_pc_sse`, `glc_pc_s22`, `wet_pc_sg1`, `wet_pc_sg2`, `inu_pc_slt`, `gwt_cm_sav`, `run_mm_syr`, `dis_m3_pyr`, `dis_m3_pmx`, `pop_ct_ssu`, `ppd_pk_sav`. |
| `geometry_wkb` | binary ! | Polygon raw. |
| `crs` | string ! | CRS gốc. |
| `bbox_wgs84` | list<double> ! | `[min_lon,min_lat,max_lon,max_lat]`. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản đọc nguồn. |
| `quality_status` | string ! | Hình học/ID/AOI QA. |

### `bronze.river_reach_raw` — một dòng / `(object_id, source_feature_id)`; đích

**Vai trò:** Lưu từng đoạn sông từ file nguồn trước khi chuẩn hóa mạng sông và hướng dòng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | ZIP subset HydroRIVERS giao AOI Việt Nam thủy văn; geometry của reach được giữ nguyên, không clip theo biên AOI. |
| `source_feature_id` | string ! PK | Reach ID trong file. |
| `source_fields_json` | json ! | Thuộc tính gốc. |
| `geometry_wkb` | binary ! | LineString raw. |
| `crs` | string ! | CRS gốc. |
| `bbox_wgs84` | list<double> ! | Extent chuẩn hóa để lọc không gian. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản parser. |
| `quality_status` | string ! | QA hình học/ID. |

### `bronze.admin_boundary_raw` — một dòng / `(object_id, source_feature_id)`; đích

**Vai trò:** Lưu polygon ranh giới hành chính từ Sơn La 2025 và GADM dưới đúng tên trường gốc, trước bước đối chiếu mã/tên hành chính ở Silver.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | File hành chính đã đăng ký ở `meta.source_objects`. |
| `source_feature_id` | string ! PK | ID feature ổn định trong file nguồn. |
| `source_id` | string ! | `sonla_admin_2025` hoặc `gadm_vnm_4_1`. |
| `source_fields_json` | json ! | Tất cả thuộc tính nguyên gốc, chưa đổi tên hay chuẩn hóa mã. |
| `geometry_wkb` | binary ! | Polygon/MultiPolygon gốc. |
| `crs` | string ! | CRS gốc. |
| `bbox_wgs84` | list<double> ! | Extent `[min_lon,min_lat,max_lon,max_lat]` để lọc không gian. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản parser. |
| `quality_status` | string ! | QA ID, hình học và CRS. |

Chỉ parse file dữ liệu vector chính của hai nguồn; metadata/license sidecar vẫn ở raw/Meta, không tạo feature Bronze. Nếu file không có khóa feature ổn định, parser phải định nghĩa ID theo trường nguồn hoặc thứ tự bản ghi có kiểm chứng và ghi phiên bản quy tắc; không dùng UUID ngẫu nhiên.

### `bronze.osm_feature_raw` — một dòng / `(object_id, osm_type, osm_id)`; đích

**Vai trò:** Lưu node, way và relation OSM cùng tags gốc trước khi dựng road graph hoặc facility.

Parser giữ các nhóm feature theo policy có phiên bản tại
`config/pipelines/static_bronze_osm.yaml`. Các nhóm gồm thủy văn, công trình thủy,
giao thông quan trọng, đường nối địa phương và facility thiết yếu. Đường có thể
thuộc AOI exposure hoặc AOI thủy văn, còn các nhóm khác theo AOI exposure.
Facility gồm y tế, cứu hỏa/công an/cứu hộ, nơi trú ẩn, trường học, trung tâm
cộng đồng, chính quyền, điện, cấp/thoát nước và thông tin liên lạc. File PBF đầy đủ vẫn
được giữ ở Raw; thay đổi policy cần chạy lại object để thay thế lát dữ liệu Bronze tương ứng.

Trước khi tạo parse task, pipeline đối chiếu `object_id`, bảng đích, phiên bản parser/policy,
run đã publish, lineage và sự tồn tại của lát Bronze. Object đủ bằng chứng được skip; thiếu
bất kỳ bằng chứng nào sẽ được xử lý lại. Tham số `force_reprocess=true` dùng khi cần chủ
động thay thế lại dữ liệu của object.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | Snapshot OSM PBF gốc. |
| `osm_type` | string ! PK | `node`, `way` hoặc `relation`. |
| `osm_id` | string ! PK | OSM ID nguyên trạng, dùng string để tránh ép kiểu. |
| `tags_json` | json ! | Toàn bộ tags gốc của feature được chọn, không thêm nhãn dẫn xuất. |
| `geometry_wkb` | binary ? | Geometry tạo từ PBF; null nếu feature không có hình học hợp lệ. |
| `osm_node_refs` | `list<long>` ? | Chuỗi node ID từ PBF theo đúng thứ tự các đỉnh LineString. Để trống cho dòng cũ, feature khác đường và way chưa đối chiếu được chuỗi node với geometry. |
| `crs` | string ? | CRS của geometry đã parse. |
| `bbox_wgs84` | list<double> ? | Extent nếu có geometry. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản parser. |
| `quality_status` | string ! | QA OSM/geometry. |

### `bronze.geonames_place_raw` — `(object_id, geoname_id)`

**Vai trò** là giữ dữ liệu địa danh gốc từ `VN.txt`. `static_source_to_bronze` parse các dòng quốc gia `VN`, nhóm `P` với mã `PPL`, `PPLL`, `PPLA`, `PPLA2`, `PPLA3`, `PPLA4`. Các mã hành chính nguồn được giữ nguyên để đối chiếu. Mã xã sử dụng trong project được xác định ở Silver theo ranh giới đã chọn.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id`, `geoname_id` | string ! PK, string ! PK | ID archive Raw và ID địa danh của GeoNames. |
| `name`, `ascii_name` | string !, string ? | Tên và tên ASCII theo nguồn. |
| `feature_class`, `feature_code`, `country_code` | string !, string !, string ! | Phân loại và quốc gia do GeoNames công bố. |
| `admin1_code`, `admin2_code` | string ?, string ? | Mã hành chính cấp 1 và 2 theo GeoNames. |
| `longitude`, `latitude`, `crs` | double !, double !, string ! | Tọa độ theo EPSG:4326. |
| `bbox_wgs84` | list<double> ! | Extent của điểm, dùng kiểm tra tọa độ theo DQ Bronze. |
| `source_modified_date` | date ? | Ngày chỉnh sửa địa danh nếu nguồn cung cấp. |
| `parser_version`, `ingest_run_id`, `quality_status` | string !, string !, string ! | Phiên bản parse, audit và trạng thái DQ. |

File hỏng hoặc thiếu `VN.txt` chặn cả object. Dòng có ID, tên hoặc tọa độ sai vào quarantine, các dòng hợp lệ tiếp tục ghi theo khóa của bảng. Hai dòng cùng ID có nội dung mâu thuẫn bị loại cùng nhau để kết quả ghi độc lập với thứ tự file.

### `bronze.raster_coverage` — một dòng / `(object_id, band_or_layer)`; đích

**Vai trò:** Lập chỉ mục không gian và metadata của từng band/tile raster để chọn đúng file khi xử lý.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | GeoTIFF/COG/NetCDF hoặc archive raster gốc có member được parser version xác định. |
| `band_or_layer` | string ! PK | Band, subdataset hoặc biến trong file. |
| `property` | string ? | Ví dụ `clay`, `sand`, `elevation`, `population`. |
| `depth_interval` | string ? | Ví dụ `0-5cm`, `5-15cm`, `15-30cm`. |
| `statistic` | string ? | Ví dụ `Q0.05`, `Q0.50`, `Q0.95`, `mean`. |
| `object_uri` | string ! | URI raster trong MinIO; không chứa pixel. |
| `crs` | string ! | CRS raster. |
| `bbox_wgs84` | list<double> ! | Extent tile ở EPSG:4326. |
| `resolution_x` | double ! | Độ phân giải trục X theo đơn vị CRS. |
| `resolution_y` | double ! | Độ phân giải trục Y theo đơn vị CRS. |
| `nodata` | double ? | Mã NoData; null nếu không khai báo. |
| `dtype` | string ! | Kiểu giá trị pixel. |
| `checksum` | string ! | Đối chiếu `meta.source_objects`; không tính checksum mới cho band. |
| `ingest_run_id` | string ! | Run parser header. |
| `parser_version` | string ! | Phiên bản parser header. |
| `quality_status` | string ! | QA CRS, extent, band, nodata. |

HydroSHEDS DIR v1.1 là raster nguồn: `property=flow_direction`, band-1 trỏ tới
`hyd_as_dir_15s.tif` trong Raw ZIP. Checksum/URI giữ identity của toàn ZIP; grid 15s
EPSG:4326, uint8, NoData 255 giữ nguyên. Đây không phải raster flow direction 30 m
được dẫn xuất từ COP DEM.

HYSOGs250m có `property=hydrologic_soil_group`. Band 1 trỏ đến GeoTIFF đã cắt
theo AOI môi trường trong Raw. Raster giữ lưới EPSG:4326, pixel gốc 0,002083333°,
kiểu `uint8`, NoData 255 và các mã HSG gốc.

`flow_direction` và `flow_accumulation` nếu được tạo từ DEM phải có **object riêng và lineage tới DEM đầu vào**; không ép chúng thành một số trên mỗi basin. Nếu việc tạo raster derived thuộc Silver, ghi `processing_version` và output object ở bảng asset lineage tương ứng khi triển khai.

### `bronze.historical_event_raw` — một dòng / `(object_id, source_record_id)`; đích

**Vai trò:** Giữ bản ghi hoặc đoạn văn sự kiện lũ nguyên gốc để truy lại nguồn chứng cứ.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `object_id` | string ! PK/FK | File/tài liệu lịch sử gốc. |
| `source_record_id` | string ! PK | ID dòng/sự kiện trong nguồn. |
| `source_document_id` | string ? | ID tài liệu nếu dòng thuộc một tài liệu. |
| `event_text` | string ? | Văn bản nguyên gốc. |
| `original_fields_json` | json ! | Các cột nguồn chưa harmonize. |
| `source_valid_time` | string ? | Thời gian theo nguyên văn nguồn. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản parser/OCR. |
| `quality_status` | string ! | Mức đọc được/thiếu thông tin. |

### `bronze.weather_raster_slice` — một dòng / một biến × level × window × revision × scope; **đã có contract**

**Vai trò:** Lưu một lát raster động đã cắt theo AOI dưới dạng hai mảng song song, giữ đúng
identity grid mà không tạo một hàng Iceberg cho mỗi pixel.

Các DAG GSMaP NOW, GSMaP Standard, ERA5-Land, IFS, PDIR‑Now và GFS parse scoped Raw sang bảng này. Mỗi phần tử
`cell_indices[i]` trỏ tới `silver.source_grid.cell_index`; `values[i]` là giá trị cùng vị trí.
Hai mảng phải cùng độ dài và index phải thuộc `spatial_scope_id` đã đăng ký. Bronze luôn bền vững;
payload Raw NOW, IFS, PDIR‑Now và GFS có thể hết hạn sau 7 ngày theo `meta.object_lifecycle`.
PDIR‑Now có `source_id=pdir_now`, `source_product=pdir_now_hourly`, `unit=mm` và
`value_kind=interval_sum` trên cửa sổ một giờ tròn UTC.
GFS dùng `source_id=gfs_surface`, `source_product=noaa_gfs_surface_flux` và
`variable=surface_runoff`. `value_kind=forecast_accumulation` với `unit=kg/m2`
giữ nguyên khoảng tích lũy SSRUN. Lead tính bằng `valid_time − model_run_time`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `slice_id` | string ! PK | Hash ổn định của business key đầy đủ của slice. |
| `object_id` | string ! FK | Scoped Raw object sinh ra slice. |
| `source_id` | string ! | Provider grid, đối chiếu `meta.source_objects`. |
| `source_product` | string ! PK | Product như `gauge_now_v8`, `gauge_standard_v8`, ERA5-Land hay IFS. |
| `source_grid_version` | string ! PK/FK | Phiên bản lưới trong `silver.source_grid`. |
| `spatial_scope_id` | string ! PK | Phiên bản AOI subset đã dùng trước Raw. |
| `variable` | string ! PK | Biến khí tượng/thủy văn. |
| `vertical_level` | string ! PK | Level; dùng `surface` nếu không có. |
| `source_cycle_id` | string ! PK | Chu kỳ/reanalysis product. |
| `model_run_time` | timestamp ? | Run model, null với quan trắc/reanalysis. |
| `valid_time` | timestamp ! PK | Thời điểm giá trị có hiệu lực. |
| `window_start` | timestamp ! PK | Đầu khoảng tích lũy, inclusive. |
| `window_end` | timestamp ! PK | Cuối khoảng tích lũy, exclusive. |
| `source_revision` | int ! PK | Revision nhà cung cấp. |
| `cell_indices` | list<long> ! | Chỉ số ô toàn cục, tăng dần, cùng độ dài với `values`. |
| `values` | list<float?> ! | Giá trị theo `cell_indices`; phần tử null biểu diễn missing của provider. |
| `unit` | string ! | Đơn vị gốc đã khai báo. |
| `value_kind` | string ! | Instant, preceding-hour sum, rate hoặc accumulation gốc. |
| `available_at` | timestamp ? | Lúc nguồn công bố/khả dụng nếu provider có. |
| `ingest_run_id` | string ! | Run parser. |
| `parser_version` | string ! | Phiên bản parser. |
| `quality_status` | string ! | QA grid, temporal, unit và missing. |

### `bronze.tomorrow_1min_forecast` — `(location_id, forecast_revision_id, valid_start)`; đề xuất

Lưu dự báo theo khoảng 1 phút theo điểm từ Tomorrow.io. JSON nguồn lưu ở Raw
MinIO, đăng ký qua `meta.source_objects`. Cùng forecast được thu nhận lại giữ
cùng revision, còn mỗi lần poll có bằng chứng riêng. Airflow và Spark
Structured Streaming dùng cùng parser. Airflow sở hữu bảng Bronze và audit
theo batch. [Plan Tomorrow.io](../FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `location_id` | string ! PK | Điểm lấy forecast. |
| `forecast_revision_id` | string ! PK | ID revision từ nguồn hoặc từ payload chuẩn hóa. |
| `valid_start`, `valid_end` | timestamp ! | Khoảng hiệu lực 1 phút, khóa dùng `valid_start`. |
| `rain_raw`, `raw_unit` | double ?, string ! | Giá trị `rainIntensity` và đơn vị nguồn mm/h. |
| `precipitation_probability_pct` | double ? | Xác suất mưa từ `precipitationProbability`. |
| `rain_rate_mm_h`, `rainfall_mm` | double ?, double ? | Cường độ đã chuẩn hóa và lượng mưa ước tính trong interval 1 phút. Ghi null khi thiếu đầu vào hoặc chưa xác minh cách sử dụng cường độ cho khoảng thời gian. |
| `issued_at`, `retrieved_at` | timestamp ?, timestamp ! | Thời điểm nguồn phát hành, nếu có, và thời điểm đầu tiên thu nhận revision. |
| `object_id`, `pipeline_run_id`, `parser_version` | string ! FK, string ! FK, string ! | Bằng chứng Raw, run archive và phiên bản parser. |
| `quality_status` | string ! | Kết quả DQ của khoảng dự báo. |

## 3. Silver — dữ liệu chuẩn hóa và quan hệ không gian

```mermaid
flowchart LR
  B["dim_basin L12"] --> BE["basin_edge"]
  B --> SF["basin_static_feature"] --> FL["basin_feature_lineage"]
  B --> CN["basin_curve_number"]
  RC["raster_coverage: HYSOGs + WorldCover"] --> CN
  G["source_grid"] --> GB["grid_basin_weight"] --> B
  GB --> GV["basin_weather_value"]
  G --> PG["population_grid"]
  PG --> PA["population_by_admin"]
  PG --> PB["population_by_basin"]
  B --> PB
  B -.-> MP["basin_monitoring_point"]
  MP -.-> MF["basin_minutely_forecast"]
  GV -.-> ST["basin_storm_state"] -.-> EI["basin_excess_interval"]
  CN -.-> ST
  R["dim_river_reach"] --> RE["river_reach_edge"]
  R --> RB["river_basin"] --> B
  RN["dim_road_node"] --> RD["dim_road_edge"] --> RDB["road_basin"] --> B
  RD --> X["river_crossing"] --> R
  RD --> RT["road_edge_terrain"] --> RP["road_edge_travel_profile"]
  RTILES["raster_coverage DEM + Mountain Classes"] --> RT
  RD --> RP
  RD --> RA["road_access_point"]
  OSM["osm_feature_raw"] --> RA
  OSM -.-> DS["dim_settlement"]
  GNP["geonames_place_raw"] -.-> DS
  DS -.-> RA
  DS -.-> B
  OSM --> F["dim_facility"]
  F --> FB["facility_basin"] --> B
  F --> RA
  D["source_document versioned"] --> M["flood_event_mention"]
  M --> E["observed_flood_event"] --> EB["event_basin"] --> B
  M --> EE["event_evidence"] --> E
```

Các bảng Silver dưới đây là **đích**. Khóa ghép ghi đầy đủ ở tiêu đề; nếu bảng có cột `source_object_id`/`raw_object_id`, cột đó trỏ về `meta.source_objects.object_id`. Tất cả geometry sau harmonize dùng EPSG:4326 trừ khi `crs` ghi khác. Phiên bản business key không được thay bằng cờ `is_current`.

**Ownership cập nhật 08/11/2026:** Exposure không còn một DAG gom chung. Các bảng
dưới đây là contract đích; bổ sung `population_version`, `ford`, `osm_layer` và
contract mention chưa đồng nghĩa schema vật lý đã được migrate. Pipeline owner
phải đồng bộ schema/registry/test trước publish. [Master plan Silver](../superpowers/plans/2026-11-08-silver-remaining-pipelines.vi.md)
ghi thứ tự bàn giao và trạng thái hiện tại.

| Pipeline / DAG sở hữu | Bảng Silver |
| --- | --- |
| `silver_basin_topology` | `dim_basin`, `basin_edge` |
| `silver_basin_static_features` (đang triển khai) | `basin_static_feature`, `basin_feature_lineage` |
| `silver_basin_curve_number` | `basin_curve_number` |
| `silver_weather_aggregation` | `grid_basin_weight`, `basin_weather_value` |
| Weather ingest + `silver_population` (writer phải serialize) | `source_grid`, mỗi pipeline chỉ quản lý phần grid nguồn của mình và giữ membership cũ |
| `silver_river_network` (đã có code/fixture; chưa publish production) | `dim_river_reach`, `river_reach_edge`, `river_basin` |
| `silver_facilities` | `dim_facility`, `facility_basin` |
| `silver_settlements` | `dim_settlement` |
| `silver_population` (có luồng ghi trong code) | `population_grid`, `population_by_admin`, `population_by_basin` |
| `silver_road_network` | `dim_road_node`, `dim_road_edge`, `road_basin` |
| `silver_river_crossings` | `river_crossing` |
| `silver_road_routing_profile` | `road_edge_terrain`, `road_edge_travel_profile` |
| `silver_road_access_points` | `road_access_point` |
| `flood_event_mentions` | `source_document`, `flood_event_mention` |
| `silver_flood_events` | `observed_flood_event`, `event_evidence`, `event_basin` |
| Tính trạng thái đợt SCS–CN (đề xuất) | `basin_storm_state`, `basin_excess_interval` |
| Tomorrow.io adaptive streaming (đề xuất) | `basin_monitoring_point`, `basin_1min_forecast` |

### `silver.dim_basin` — `(basin_id, basin_version)`

**Vai trò:** Tạo danh mục basin L12 chuẩn, gồm polygon, diện tích và ID topology dùng chung cho các tầng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! PK | `HYBAS_ID` L12 nguyên vẹn. |
| `basin_version` | string ! PK | Phiên bản geometry/boundary. |
| `hydrobasins_level` | int ! = 12 | Level đã chọn tại nguồn. |
| `geometry_wkb` | binary ! | Polygon basin. |
| `bbox_wgs84` | bbox ! | `[min_lon, min_lat, max_lon, max_lat]` tính từ geometry canonical. |
| `crs` | string ! | CRS của polygon; chuẩn EPSG:4326. |
| `geometry_hash` | string ! | Hash hình học sau chuẩn hóa. |
| `next_down_id` | string ? | `NEXT_DOWN` gốc; FK cùng version nếu còn trong AOI, giữ ID ngoài AOI để QA. |
| `main_basin_id` | string ? | `MAIN_BAS` gốc. |
| `pfaf_id` | string ? | `PFAF_ID` dạng chuỗi. |
| `topology_sort_hint` | long ? | `SORT` gốc để QA, không thay topological sort tự tính. |
| `hydro_order` | int ? | `ORDER` gốc của HydroBASINS để đối chiếu cấp mạng thủy văn. |
| `is_coastal` | boolean ? | Cờ `COAST`; null nếu giá trị nguồn không hợp lệ để DQ xử lý. |
| `is_endorheic` | boolean ? | Cờ `ENDO`; nhận diện basin nội lưu. |
| `basin_area_km2` | double ! | `SUB_AREA`, diện tích riêng basin. |
| `upstream_area_km2` | double ! | `UP_AREA`, diện tích góp tại outlet. |
| `distance_to_main_sink_km` | double ? | `DIST_MAIN`. |
| `next_sink_id` | string ? | `NEXT_SINK` phục vụ QA. |
| `distance_to_sink_km` | double ? | `DIST_SINK` phục vụ QA. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực boundary version. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |
| `hydrobasins_object_id` | string ! FK | Object HydroBASINS cung cấp geometry/topology. |
| `basinatlas_object_id` | string ! FK | Object BasinATLAS cung cấp metric area/distance. |
| `quality_status` | string ! | `passed` hoặc `warning` sau DQ; `pending` chỉ tồn tại trong staging. |

### `silver.basin_edge` — `(topology_version, basin_version, upstream_basin_id)`

**Vai trò:** Biểu diễn quan hệ chảy trực tiếp từ basin thượng nguồn sang basin hạ nguồn.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_edge_id` | string ! UK | SHA-256 ổn định từ topology version, basin version và upstream basin ID. |
| `topology_version` | string ! PK | Bản đồ liên kết basin bất biến. |
| `basin_version` | string ! PK/FK | Cùng version cho hai đầu cạnh. |
| `upstream_basin_id` | string ! PK/FK | Basin nguồn cạnh. |
| `downstream_basin_id` | string ? FK | Basin nhận; null khi ra ngoài AOI. |
| `source_downstream_id` | string ? | `NEXT_DOWN` gốc; vẫn giữ khi basin hạ nguồn nằm ngoài AOI. |
| `edge_status` | string ! | `internal`, `exits_AOI`, `terminal`. |
| `topological_rank_upstream_first` | long ! | Thứ tự Kahn từ thượng nguồn xuống hạ nguồn, dùng cho routing. |
| `terminal_type` | string ! | `non_terminal`, `sink`, `coastal`, `endorheic` hoặc `self_reference`. |
| `cycle_check` | string ! | Kết quả kiểm tra chu trình. |
| `outlet_check` | string ! | Kết quả kiểm tra outlet/hạ nguồn. |
| `quality_status` | string ! | `passed` hoặc `warning` sau DQ. |
| `source_object_id` | string ! FK | Object chứa `NEXT_DOWN`. |

### `silver.basin_curve_number` — `(basin_id, basin_version, cn_build_version)`

Lưu ba Curve Number theo nhóm ẩm tiền kỳ cho mỗi basin L12. Pipeline tính diện tích
giao giữa HYSOGs250m, WorldCover và polygon basin trên lưới gốc của từng raster.
Ô WorldCover cắt qua ranh giới hai nhóm đất được chia theo diện tích giao. CN II
được tính trung bình theo diện tích có mapping. Mặt nước thường xuyên
(WorldCover mã `80`) dùng CN 100 kể cả khi thiếu mã đất. Khi độ phủ thấp hơn
ngưỡng cấu hình, bảng giữ diện tích và
thành phần, đặt CN về null và gắn `warning`. [Luồng và cách chạy thử](../superpowers/plans/2026-12-02-scs-cn-moisture-runoff.vi.md#task-2--xây-dựng-silver-curve-number)

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! PK/FK | ID của basin L12. |
| `basin_version` | string ! PK/FK | Phiên bản geometry trong `silver.dim_basin`. |
| `cn_build_version` | string ! PK | Hash cấu hình, mã object nguồn, tập basin và geometry version. |
| `build_scope` | string ! | `study_area` cho toàn phiên bản basin, `pilot` cho 1–3 basin chỉ định. |
| `cn_i`, `cn_ii`, `cn_iii` | double ? | CN cho điều kiện khô, trung bình và ẩm. I và III nội suy từ CN II theo bảng tham chiếu NRCS. |
| `basin_area_km2` | double ! | Diện tích toàn polygon basin trong CRS bảo toàn diện tích. |
| `mapped_area_km2` | double ! | Tổng diện tích các tổ hợp có CN trong bảng tra. |
| `coverage_fraction` | double ! | `mapped_area_km2 / basin_area_km2`. |
| `composition_json` | JSON string ! | Mã WorldCover, mã HSG, diện tích và CN II. Phần mặt nước được tính khi thiếu HSG có `hsg_code: null`. `unpaired_area_km2` vẫn ghi diện tích thiếu cặp raster gốc, gồm cả phần nước này. |
| `lookup_version` | string ! | Phiên bản bảng tra lớp phủ, HSG và ARC. |
| `method_version` | string ! | Phiên bản phương pháp overlay và tính CN. |
| `hsg_object_id` | string ! FK | Object Raw HYSOGs của AOI môi trường. |
| `worldcover_object_ids` | list<string> ! FK | Các tile WorldCover được chọn giao với basin, tham chiếu Meta. |
| `pipeline_run_id` | string ! FK | Run Meta để tra snapshot và lineage. |
| `quality_status` | string ! | `passed` hoặc `warning`. Các dòng vi phạm miền giá trị được ghi vào `quarantine.rejected_rows`. |

### `silver.basin_static_feature` — `(basin_id, basin_version, feature_build_version)`

**Vai trò:** Gom các đặc trưng tĩnh DEM, SoilGrids và Atlas theo một basin để dùng trong mô hình và QA.

Một dòng feature cho một basin và một lần xây dựng. `double ?` cho phép thiếu có kiểm soát; cột bắt buộc về mặt mô hình phải được QA trước khi dùng Gold. `feature_build_version` trỏ tới cấu hình phương pháp, ngưỡng stream, công thức `Tc`, cách tổng hợp độ sâu SoilGrids và thống kê bất định. DEM là terrain chính; Atlas terrain/runoff/discharge chỉ QA/reference.

SoilGrids 0–30 cm cần tổng hợp có trọng số theo bề dày các khoảng 0–5, 5–15, 15–30 cm và áp đúng scale/unit theo metadata từng property. Không diễn giải giá trị raw là phần trăm hay m³/m³ trước bước chuyển đơn vị.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa / nguồn |
| --- | --- | --- |
| `basin_id` | string ! PK/FK | Basin L12. |
| `basin_version` | string ! PK/FK | Geometry version. |
| `feature_build_version` | string ! PK | Phiên bản tính feature. |
| `elevation_mean_m` | double ? | DEM: cao độ trung bình basin. |
| `elevation_min_m` | double ? | DEM: cao độ nhỏ nhất. |
| `elevation_max_m` | double ? | DEM: cao độ lớn nhất. |
| `relief_m` | double ? | `elevation_max_m - elevation_min_m`. |
| `slope_mean_deg` | double ? | DEM: dốc địa hình trung bình, độ. |
| `slope_p90_deg` | double ? | DEM: phân vị 90 của dốc địa hình. |
| `outlet_lon` | double ? | Kinh độ pour point đã snap lên stream. |
| `outlet_lat` | double ? | Vĩ độ pour point đã snap. |
| `outlet_elevation_m` | double ? | DEM tại outlet. |
| `longest_flow_path_m` | double ? | Chiều dài đường dòng chảy dài nhất tới outlet. |
| `source_elevation_m` | double ? | DEM tại đầu longest flow path. |
| `main_channel_slope_m_m` | double ? | `(source_elevation_m - outlet_elevation_m)/longest_flow_path_m`; không lấy mean terrain slope. |
| `stream_length_km` | double ? | Tổng chiều dài stream trong basin. |
| `drainage_density_km_km2` | double ? | `stream_length_km / basin_area_km2`. |
| `hand_mean_m` | double ? | DEM/HAND: trung bình cao hơn dòng thoát gần nhất. |
| `hand_p10_m` | double ? | DEM/HAND: phân vị 10. |
| `twi_mean` | double ? | Topographic Wetness Index trung bình. |
| `twi_p90` | double ? | TWI phân vị 90. |
| `tc_hours` | double ? | Thời gian tập trung theo L và channel slope; method version bắt buộc. |
| `kb_fast_hours` | double ? | `0.5 × tc_hours`. |
| `kb_central_hours` | double ? | `1.0 × tc_hours`. |
| `kb_slow_hours` | double ? | `2.0 × tc_hours`. |
| `soil_clay_pct_0_30` | double ? | SoilGrids `clay`, trung bình theo 0–30 cm. |
| `soil_sand_pct_0_30` | double ? | SoilGrids `sand`, trung bình theo 0–30 cm. |
| `soil_silt_pct_0_30` | double ? | SoilGrids `silt`, trung bình theo 0–30 cm. |
| `bulk_density_kg_dm3_0_30` | double ? | SoilGrids `bdod`, đổi scale về kg/dm³. |
| `coarse_fragments_pct_0_30` | double ? | SoilGrids `cfvo`, phần trăm sỏi/đá. |
| `soil_organic_carbon_gkg_0_30` | double ? | SoilGrids `soc`, g/kg. |
| `field_capacity_m3m3_0_30` | double ? | SoilGrids `wv0033`, m³/m³. |
| `wilting_point_m3m3_0_30` | double ? | SoilGrids `wv1500`, m³/m³. |
| `awc_m3m3_0_30` | double ? | `field_capacity - wilting_point`, không âm sau QA. |
| `soil_uncertainty_ratio` | double ? | `(Q95-Q05)/Q50`; property/statistic sử dụng phải nằm trong build config. |
| `forest_pct` | double ? | BasinATLAS `for_pc_sse`/land-cover được chọn. |
| `cropland_pct` | double ? | BasinATLAS `crp_pc_sse`. |
| `artificial_surface_pct` | double ? | BasinATLAS `glc_pc_s22`. |
| `wetland_pct` | double ? | BasinATLAS `wet_pc_sg1/sg2`; quy tắc kết hợp có version. |
| `lake_area_pct` | double ? | BasinATLAS `lka_pc_sse`. |
| `degree_of_regulation_pct` | double ? | BasinATLAS `dor_pc_pva`. |
| `upstream_reservoir_volume` | double ? | BasinATLAS `rev_mc_usu`; unit gốc lưu trong method config. |
| `longterm_inundation_pct` | double ? | BasinATLAS `inu_pc_slt`. |
| `groundwater_depth_cm` | double ? | BasinATLAS `gwt_cm_sav`. |
| `atlas_elevation_mean_m` | double ? | `ele_mt_sav`, chỉ QA với DEM. |
| `atlas_elevation_min_m` | double ? | `ele_mt_smn`, chỉ QA. |
| `atlas_elevation_max_m` | double ? | `ele_mt_smx`, chỉ QA. |
| `atlas_terrain_slope` | double ? | `slp_dg_sav`, chỉ QA. |
| `atlas_stream_gradient` | double ? | `sgr_dk_sav`, tham khảo/QA; không thay channel slope. |
| `atlas_mean_annual_runoff_mm` | double ? | `run_mm_syr`, reference dài hạn; không thay runoff hourly. |
| `atlas_discharge_mean` | double ? | `dis_m3_pyr`, reference modelled, không phải trạm đo. |
| `atlas_discharge_max` | double ? | `dis_m3_pmx`, reference modelled. |
| `pipeline_run_id` | string ! FK | Run xây dựng feature. |
| `quality_status` | string ! | QA độ phủ, unit, null và quan hệ vật lý. |

`flow_direction` và `flow_accumulation` là raster asset trong object storage.
`tc_hours` và các cột `kb_*_hours` là đặc trưng Silver phục vụ phân tích
thủy văn. Phương pháp Gold SCS–CN đa cửa sổ dùng CN, độ ẩm đầu đợt, mưa và
runoff khí tượng. Nếu mở rộng SoilGrids xuống 30–200 cm, thêm field theo độ
sâu hoặc bảng feature theo `(basin_id, basin_version, depth_interval, build_version)`.

### `silver.basin_feature_lineage` — `(basin_id, basin_version, feature_build_version, object_id, role)`

**Vai trò:** Chỉ ra từng raw object đã đóng góp vào bộ đặc trưng tĩnh của một basin.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! PK/FK | Basin đã tính. |
| `basin_version` | string ! PK/FK | Geometry version. |
| `feature_build_version` | string ! PK/FK | Feature row được giải thích. |
| `object_id` | string ! PK/FK | Raw/derived object đóng góp. |
| `role` | string ! PK | Ví dụ `dem`, `soil`, `atlas`, `landcover`. |
| `contribution` | string ? | Phạm vi tile/layer/biến đóng góp. |
| `qa_status` | string ! | Kiểm tra lineage/coverage. |

### `silver.source_grid` — `(source_id, source_grid_version, source_grid_id)`; **đã có contract vật lý**

**Vai trò:** Định nghĩa identity, hình học và membership AOI cho các lưới nguồn dùng chung,
bao gồm weather và WorldPop. Mỗi product có `source_id` và `source_grid_version` riêng;
cell ID/index giữ theo alignment toàn cục, còn `scope_ids` chỉ thêm membership AOI.
Với lưới Gaussian của GFS, biên vĩ độ ô lấy theo trung điểm hai hàng kề nhau,
nên `resolution_y` thay đổi theo hàng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id` | string ! PK | Provider/product grid. |
| `source_grid_version` | string ! PK | Phiên bản định nghĩa grid. |
| `source_grid_id` | string ! PK | ID ô trong grid đó. |
| `cell_index` | long ! unique | Chỉ số toàn cục dùng trong `weather_raster_slice.cell_indices`. |
| `row_index` | int ! | Hàng trong lưới provider. |
| `column_index` | int ! | Cột trong lưới provider. |
| `geometry_wkb` | binary ! | Polygon ô lưới. |
| `bbox_wgs84` | list<double> ! | Extent. |
| `centroid_lon` | double ! | Kinh độ tâm ô. |
| `centroid_lat` | double ! | Vĩ độ tâm ô. |
| `resolution_x` | double ! | Kích thước ô trục X. |
| `resolution_y` | double ! | Kích thước ô trục Y. |
| `crs` | string ! | CRS geometry. |
| `scope_ids` | list<string> ! | Các scope AOI hiện chứa ô này; append membership, không đổi cell identity. |

### `silver.grid_basin_weight` — `(source_id, source_grid_version, source_grid_id, basin_id, basin_version, geometry_processing_version)`; đã có pipeline và dữ liệu smoke

**Vai trò:** Lưu trọng số giao nhau giữa ô lưới và basin để aggregate dữ liệu động theo lưu vực.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id` | string ! PK/FK | Nguồn grid. |
| `source_grid_version` | string ! PK/FK | Grid version. |
| `source_grid_id` | string ! PK/FK | Ô lưới. |
| `basin_id` | string ! PK/FK | Basin nhận trọng số. |
| `basin_version` | string ! PK/FK | Geometry basin. |
| `geometry_processing_version` | string ! PK | Cách overlay/reprojection. |
| `intersection_area_m2` | double ! | Diện tích giao nhau. |
| `weight_by_basin` | double ! | `intersection_area / basin_area`. |
| `weight_by_grid` | double ! | `intersection_area / grid_cell_area`. |
| `quality_status` | string ! | QA tổng trọng số, clipping, sliver. |

### `silver.basin_weather_value` — một dòng / `business_key_hash`; đã có pipeline và dữ liệu smoke

**Vai trò:** Chuẩn hóa và aggregate một raster slice thành giá trị theo basin L12 bằng
`grid_basin_weight`, kèm coverage để không nhầm dữ liệu thiếu với giá trị 0.

Policy Silver v3 ưu tiên GSMaP hợp lệ cho mưa: ERA5 precipitation chỉ giữ làm
fallback khi không có GSMaP đạt coverage và kiểm tra giá trị cho cùng basin/version,
window, layer, unit và value kind. Mưa 0 mm là hợp lệ; các window NOW lệch nhau vẫn
giữ riêng. Khi GSMaP đến muộn, pipeline publish trước rồi dọn ERA5 dư trong batch tháng.
Độ ẩm đất, runoff và dữ liệu Raw/Bronze không bị loại bởi policy này.
PDIR‑Now được giữ như một nguồn mưa riêng, dùng lưới 0,04° và trọng số giao basin
riêng. Gold chọn PDIR‑Now theo đúng cặp biên cửa sổ khi GSMaP NOW ở chế độ
operational hoặc GSMaP Standard ở chế độ hồi cứu thiếu giờ mưa đủ điều kiện.
GFS SSRUN thành `surface_runoff` với đơn vị `mm` và `value_kind=interval_sum`
cho từng giờ. Silver phân biệt các cycle bằng `model_run_time` và
`source_cycle_id`. Hiệu hai giá trị chỉ dùng khi cùng cycle, revision và gốc tích lũy.

Hash khóa business phải bao gồm basin/version, nguồn/product/grid version, biến/level/cycle,
valid time/window và revision; pipeline kiểm tra uniqueness của business key trước publish.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `business_key_hash` | string ! PK | Hash khóa business chuẩn hóa. |
| `basin_id` | string ! FK | Basin L12 nhận giá trị aggregate. |
| `basin_version` | string ! FK | Phiên bản polygon basin. |
| `source_id` | string ! FK | Nguồn grid. |
| `source_product` | string ! | Product cụ thể của nguồn. |
| `source_grid_version` | string ! FK | Phiên bản grid. |
| `source_slice_id` | string ! FK | Slice Bronze dùng làm đầu vào. |
| `source_cycle_id` | string ! | Chu kỳ nguồn. |
| `model_run_time` | timestamp ? | Chu kỳ model; null với reanalysis. |
| `valid_time` | timestamp ! | Thời điểm có hiệu lực. |
| `window_start` | timestamp ! | Đầu khoảng tích lũy. |
| `window_end` | timestamp ! | Cuối khoảng tích lũy. |
| `variable` | string ! | Biến đã chuẩn hóa. |
| `vertical_level` | string ! | Level hoặc `surface`. |
| `value` | double ? | Giá trị sau chuẩn hóa. |
| `unit` | string ! | Đơn vị chuẩn. |
| `value_kind` | string ! | Instant/accumulated/mean/rate. |
| `source_revision` | int ! | Revision nguồn. |
| `available_at` | timestamp ! | Dùng chống future leakage. |
| `valid_coverage_fraction` | double ! | Phần diện tích/trọng số basin có giá trị hợp lệ. |
| `quality_flags_json` | json ! | Cờ missing/range/temporal QA. |

### Trạng thái đợt và mưa dư SCS–CN (đề xuất)

| Bảng | Khóa logic | Thuộc tính chính |
| --- | --- | --- |
| `silver.basin_storm_state` | `(basin_id, basin_version, rain_event_id, state_time, configuration_id, state_revision)` | Mốc bắt đầu đợt, CN gốc/chọn, ARC, độ ẩm trước đợt, CN fallback, P và E lũy kế từ đầu đợt, coverage và revision đầu vào. Dùng làm checkpoint khi tính lại hoặc phân nhánh dự phóng. |
| `silver.basin_excess_interval` | `(basin_id, basin_version, rain_event_id, interval_start, interval_end, configuration_id, state_revision)` | Lượng mưa, phần mưa dư ΔE của interval, tham chiếu trạng thái, coverage và lineage. Dùng lại chuỗi ΔE để tính nhiều cửa sổ. |

Hai bảng lưu trạng thái để phục hồi, tính lại theo revision và dùng chung
chuỗi ΔE cho nhiều cửa sổ đánh giá.

### `silver.basin_monitoring_point` — `(basin_id, basin_version, location_id, sampling_version)`; sau pilot

Danh mục điểm lấy mẫu và trọng số để đưa forecast từ điểm về basin. Dùng chung
`location_id` giữa các basin nếu chúng cùng lấy forecast tại một điểm.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id`, `basin_version` | string ! PK/FK | Basin và phiên bản polygon. |
| `location_id`, `sampling_version` | string ! PK | ID điểm và phiên bản chọn điểm, trọng số. |
| `latitude`, `longitude` | double ! | Tọa độ EPSG:4326 dùng gọi API. |
| `weight` | double ! | Trọng số kế hoạch theo sampling version, tổng bằng 1 trong bộ điểm của basin. |
| `sampling_coverage_fraction` | double ! | Độ phủ của cấu hình lấy mẫu. Tách riêng khỏi tổng trọng số. |
| `pipeline_run_id`, `quality_status` | string ! FK, string ! | Run, lineage và QA của mapping. |

### `silver.basin_1min_forecast` — `(basin_id, basin_version, forecast_set_id, valid_start, sampling_version)`; sau pilot

Chuỗi mưa dự báo theo khoảng 1 phút theo basin từ các điểm Tomorrow.io đã qua DQ.
`forecast_set_id` định danh tổ hợp revision tại các điểm được chọn. Cùng khoảng
hiệu lực có thể có nhiều bộ forecast, phục vụ so sánh và chọn theo as-of.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id`, `basin_version` | string ! PK/FK | Basin được tổng hợp. |
| `forecast_set_id`, `sampling_version` | string ! PK | Tập revision thành phần và phiên bản lấy mẫu. |
| `valid_start`, `valid_end` | timestamp ! | Khoảng dự báo 1 phút. Khóa dùng `valid_start`. |
| `forecast_revision_refs` | json ! | Điểm và revision Bronze được dùng tại interval. |
| `rain_rate_mm_h`, `rainfall_mm` | double ? | Cường độ tổng hợp và lượng mưa ước tính cho khoảng 1 phút. Null khi không đủ coverage hoặc chưa xác minh đơn vị. |
| `point_coverage_fraction` | double ! | Phần trọng số kế hoạch có giá trị hợp lệ. |
| `retrieved_at`, `published_at`, `expires_at` | timestamp ! | Mốc thu nhận muộn nhất của đầu vào, mốc công bố và hạn dùng. |
| `quality_status`, `pipeline_run_id` | string !, string ! FK | DQ và run công bố. |

Pilot phục vụ forecast tại điểm từ Redis. Hai bảng Tomorrow.io trong schema
`silver` được tạo sau khi kiểm chứng sampling và độ phủ. Mapping và chuỗi
forecast giữ phiên bản riêng để tái lập kết quả đúng revision.
[Plan Tomorrow.io](../FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)

### `silver.dim_river_reach` — `(river_reach_id, river_version)`

**Vai trò:** Tạo danh mục các đoạn sông chuẩn có phần chiều dài nằm trong các basin của phạm vi
đã chọn. River Silver hiện dùng AOI thủy văn Sơn La. Geometry và chiều dài ở đây thuộc cả reach,
còn chiều dài bên trong từng basin nằm ở `silver.river_basin`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `river_reach_id` | string ! PK | ID reach chuẩn hóa. |
| `river_version` | string ! PK | Phiên bản theo nguồn HydroRIVERS, cách chuẩn hóa và basin version chọn phạm vi. |
| `geometry_wkb` | binary ! | LineString reach. |
| `crs` | string ! | CRS geometry. |
| `hydrorivers_id` | string ? | ID HydroRIVERS gốc. |
| `osm_way_id` | string ? | OSM way nếu có đối chiếu. |
| `river_name` | string ? | Tên sông/suối. |
| `stream_order` | int ? | Bậc mạng sông. |
| `length_km` | double ! | Chiều dài reach. |
| `upstream_node_id` | string ? | Nút đầu reach. |
| `downstream_node_id` | string ? | Nút cuối reach. |
| `source_object_id` | string ! FK | Raw network object. |

### `silver.river_reach_edge` — `(river_version, upstream_reach_id, topology_version)`

**Vai trò:** Nối các đoạn sông theo hướng thượng lưu–hạ lưu để kiểm tra và khai thác river network.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `river_version` | string ! PK/FK | Version chung hai reach. |
| `upstream_reach_id` | string ! PK/FK | Reach thượng nguồn. |
| `downstream_reach_id` | string ? FK | Reach hạ nguồn; null ở sink. |
| `topology_version` | string ! PK | Phiên bản nối mạng. |
| `length_km` | double ? | Chiều dài liên kết. |
| `elevation_drop_m` | double ? | Cao độ endpoint thượng lưu trừ endpoint hạ lưu của reach thượng nguồn, lấy từ DEM đã pin; null nếu thiếu mẫu/QA không đạt. |
| `channel_slope_m_m` | double ? | `endpoint_pixel`: chia cho `length_km * 1000`; `dem_d8_topology_snap_v1`: chia cho `dem_path_length_m`. Không phải mean terrain slope. Cao độ vật lý lấy từ DEM gốc, không dùng epsilon routing để tạo slope. |
| `quality_status` | string ! | QA hướng/cycle/dangling. |
| `dem_path_length_m` | double ? | Chiều dài path D8 đã kiểm connectivity; nullable cho legacy/không trace được. |
| `hydraulic_method` | string ? | Method lấy mẫu endpoint hoặc hydrologic matching có version. |
| `hydraulic_quality_status` | string ? | passed/warning/unavailable của đo đạc DEM; tách khỏi QA topology. |
| `hydraulic_reason_code` | string ? | Lý do null/warning: boundary/nodata/ambiguous/budget/negative/profile/flat... |
| `hydrology_artifact_id` | string ? | Signature routing artifact chứa grid/DEM/config/checksum; URI và matching diagnostics nằm trong manifest build. |

### `silver.river_basin` — `(river_reach_id, river_version, basin_id, basin_version, geometry_processing_version)`

**Vai trò:** Cho biết mỗi đoạn sông cắt những basin nào và chiều dài nằm trong từng basin.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `river_reach_id` | string ! PK/FK | Reach cắt basin. |
| `river_version` | string ! PK/FK | Version reach. |
| `basin_id` | string ! PK/FK | Basin L12. |
| `basin_version` | string ! PK/FK | Version basin. |
| `geometry_processing_version` | string ! PK | Thuật toán cắt. |
| `length_inside_km` | double ! | Chiều dài reach nằm trong basin. |
| `intersection_ratio` | double ! | Tỷ lệ chiều dài trong basin. |
| `spatial_relation` | string ! | `intersects`, `within`, `touches` theo quy tắc. |
| `quality_status` | string ! | QA topology và ratio. |

### `silver.dim_settlement` — `(settlement_id, settlement_version)`; đã có code

**Vai trò** là danh mục điểm dân cư chuẩn hóa cho dashboard, định tuyến và KG. `silver_settlements` hợp nhất OSM `place` và GeoNames, giữ cả những nơi chưa ghép được đường. Phạm vi đầu tiên là ranh giới tỉnh Sơn La. Gán hành chính và basin L12 theo hình học điểm trên các snapshot đã ghim.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `settlement_id` | string ! PK | ID xác định từ định danh nguồn ở lần nhận diện đầu tiên. Bản sau tra khóa và bí danh nguồn để giữ ID. |
| `settlement_version` | string ! PK | Phiên bản của danh mục theo tập snapshot nguồn, phạm vi và cấu hình đã audit. |
| `name`, `settlement_type` | string ?, string ! | Tên hiển thị, loại `hamlet`, `village`, `town`, `city` hoặc `populated_place` khi nguồn chỉ biết là điểm dân cư. Giữ null cho điểm OSM chưa có tên. |
| `geometry_wkb`, `crs` | binary !, string ! | Điểm nguồn hoặc điểm đại diện, EPSG:4326. |
| `commune_code`, `boundary_version` | string ?, string ! | Mã xã/phường và phiên bản địa giới Sơn La. Mã xã có thể null khi nằm ở ranh chưa phân xử được. |
| `basin_id`, `basin_version` | string ? FK, string ? FK | Cặp khóa basin L12 khi điểm nằm trong một basin duy nhất. Cả hai null nếu ngoài phạm vi hoặc gán mơ hồ. |
| `source_id`, `source_feature_id`, `source_object_id` | string !, string !, string ! FK | Nguồn, ID feature và Raw object cung cấp vị trí đại diện. Với OSM, ID feature gồm loại đối tượng và OSM ID. |
| `source_refs` | json ! | Danh sách bằng chứng gồm `source_id`, `source_feature_id`, `source_object_id` cho từng bản ghi hợp nhất, sắp theo khóa nguồn. |
| `quality_status`, `pipeline_run_id` | string !, string ! FK | DQ và lần công bố. Lý do gán mơ hồ ghi vào Meta cùng số lượng theo phạm vi. |

Ghép lại theo định danh từng nguồn trước khi xét trùng khác nguồn. Khi chưa có ánh xạ, chỉ hợp nhất tự động nếu tên chuẩn hóa trùng, cùng xã, cự ly không quá 100 m trong EPSG:32648 và chỉ có một ứng viên tương thích ở mỗi phía. Nếu nhiều ứng viên, giữ các điểm và ghi cảnh báo để rà soát. Khóa nguồn hoặc bí danh chỉ được thuộc một địa danh trong cùng build. Lưu bằng chứng đối chiếu và dùng lại ID đã công bố khi bổ sung nguồn cho một địa danh. Dân số vẫn được lấy từ các bảng WorldPop.

Planner tra build đã công bố theo snapshot nguồn, phiên bản ranh, phạm vi và cấu hình trước khi tìm bản danh mục tiền nhiệm. Với build mới, ghim snapshot tiền nhiệm vào manifest để dùng lại ánh xạ ID khi retry. Writer merge theo khóa ghép của bảng và chỉ audit khi kiểm tra đầu ra thành công. Consumer đọc đúng `settlement_version` từ build đã audit, kể cả khi snapshot chứa các version khác.

### `silver.dim_facility` — `(facility_id, facility_version)`

**Vai trò:** Chuẩn hóa vị trí và thuộc tính các cơ sở có thể dùng trong phân tích tác động hoặc sơ tán.

Theo kiến trúc đích, `silver_facilities` sở hữu danh mục công trình cho cả KG và định tuyến. Mở rộng quy tắc chọn cơ sở có bằng chứng từ tag OSM ở Bronze và Silver. Duy trì `facility_id` theo định danh OSM hiện hành. Tên hoặc polygon tòa nhà đơn lẻ chưa đủ căn cứ để phân loại công trình. Điểm ghép đường, khu trú ẩn theo OSM và điểm sơ tán đã xác minh có các tiêu chí riêng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `facility_id` | string ! PK | ID công trình/cơ sở. |
| `facility_version` | string ! PK | Phiên bản nguồn/harmonize. |
| `facility_type` | string ! | Loại cơ sở: y tế, trú ẩn, v.v. |
| `name` | string ? | Tên cơ sở. |
| `geometry_wkb` | binary ! | Vị trí/hình học. |
| `crs` | string ! | CRS geometry. |
| `capacity` | int ? | Sức chứa; chỉ khi nguồn cung cấp. |
| `criticality_level` | int ? | Mức thiết yếu, có method version. |
| `source_object_id` | string ! FK | Object gốc. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |
| `is_current` | boolean ! | Chỉ dẫn serving; không thay version. |

### `silver.facility_basin` — `(facility_id, facility_version, basin_id, basin_version, geometry_processing_version)`

**Vai trò:** Gán cơ sở vào basin và tính quan hệ không gian với stream hoặc outlet.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `facility_id` | string ! PK/FK | Cơ sở. |
| `facility_version` | string ! PK/FK | Version cơ sở. |
| `basin_id` | string ! PK/FK | Basin liên quan. |
| `basin_version` | string ! PK/FK | Version basin. |
| `geometry_processing_version` | string ! PK | Cách gán không gian. |
| `spatial_relation` | string ! | Trong/cắt/gần basin. |
| `distance_to_stream_m` | double ? | Khoảng cách tới stream. |
| `distance_to_outlet_m` | double ? | Khoảng cách tới outlet. |
| `quality_status` | string ! | QA gán basin. |

### `silver.population_grid` — `(source_id, source_grid_version, source_grid_id, population_version)`

**Vai trò:** Lưu ước tính dân số theo ô lưới và năm tham chiếu để tính exposure.

Pipeline `silver_population` sở hữu bảng này. `source_grid_version` chỉ mô tả
alignment/hình học; `population_version` nhận diện revision giá trị cùng năm.
Count thuộc toàn ô gốc và giữ dạng số thực. Hai bảng tổng hợp Silver dùng tỷ lệ diện tích ô giao vùng trong AOI. Nodata được giữ null.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `source_id` | string ! PK/FK | Sản phẩm dân số, ví dụ WorldPop. |
| `source_grid_version` | string ! PK/FK | Grid của sản phẩm. |
| `source_grid_id` | string ! PK/FK | Ô dân số. |
| `population_version` | string ! PK | Revision payload và policy dân số; tách biệt với version hình học của grid. |
| `reference_year` | int ! | Năm tham chiếu lấy từ product WorldPop đã cấu hình. |
| `population_count` | double ? | Tổng người ước tính. |
| `population_density` | double ? | Mật độ theo unit sản phẩm. |
| `children_population` | double ? | Chỉ từ nguồn tuổi riêng, không suy từ tổng. |
| `elderly_population` | double ? | Chỉ từ nguồn tuổi riêng. |
| `population_unit` | string ! | Đơn vị chuẩn hóa; count dùng `persons`. |
| `available_at` | timestamp ! | Mốc công bố/ingest có thẩm quyền lấy từ Meta. |
| `source_object_id` | string ! FK | Raster/object nguồn. |
| `source_checksum` | string ! | Checksum payload raster dùng cho revision dân số. |
| `quality_status` | string ! | Trạng thái DQ; nodata được giữ null. |

### `silver.population_by_admin` — `(boundary_set, boundary_version, admin_level, admin_id, build_signature)`

**Vai trò:** Lưu tổng dân số WorldPop và độ phủ theo đơn vị hành chính trong exposure AOI. Đầu vào gồm pixel WorldPop đã qua kiểm tra chất lượng và bộ ranh giới hành chính dùng cho build. `sonla_2025` có cấp xã và tỉnh. `gadm_4_1` có cấp xã, huyện và tỉnh theo ranh giới lịch sử.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `boundary_set` | string ! LK | Tên bộ ranh giới hành chính. |
| `boundary_version` | string ! LK | Phiên bản bộ ranh giới. |
| `admin_level` | string ! LK | Cấp hành chính trong bộ ranh giới. |
| `admin_id` | string ! LK | ID đơn vị hành chính. |
| `admin_name` | string ! | Tên đơn vị hành chính. |
| `parent_admin_id` | string ? | ID đơn vị hành chính cha nếu có. |
| `build_signature` | string ! LK | Chữ ký lần tổng hợp, phân biệt các build của cùng vùng. |
| `source_id` | string ! | ID nguồn dân số WorldPop. |
| `source_grid_version` | string ! | Phiên bản định nghĩa lưới nguồn. |
| `population_version` | string ! | Phiên bản dữ liệu dân số. |
| `reference_year` | int ! | Năm tham chiếu của dữ liệu dân số. |
| `population_count` | bigint ? | Tổng số người ước tính theo diện tích pixel giao vùng trong AOI, làm tròn sau khi cộng. Null khi không có giá trị dân số hợp lệ. |
| `region_area_m2` | double ! | Diện tích toàn vùng trước khi cắt theo AOI, tính bằng m². |
| `grid_covered_area_m2` | double ! | Diện tích trong AOI được các ô lưới đã qua DQ phủ, tính bằng m². |
| `valid_population_area_m2` | double ! | Phần diện tích phủ có giá trị dân số hợp lệ, tính bằng m². |
| `coverage_fraction` | double ! | Tỷ lệ diện tích có giá trị hợp lệ trên diện tích toàn vùng, chặn trên ở 1. |

### `silver.population_by_basin` — `(basin_id, basin_version, build_signature)`

**Vai trò:** Lưu tổng dân số WorldPop và độ phủ theo lưu vực trong exposure AOI. Đầu vào gồm pixel WorldPop đã qua kiểm tra chất lượng và phiên bản lưu vực HydroBASINS L12 còn hiệu lực từ `silver.dim_basin`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! LK | ID lưu vực L12 lấy từ `silver.dim_basin`. |
| `basin_version` | string ! LK | Phiên bản hình học của lưu vực dùng khi tổng hợp. |
| `build_signature` | string ! LK | Chữ ký lần tổng hợp, phân biệt các build của cùng vùng. |
| `source_id` | string ! | ID nguồn dân số WorldPop. |
| `source_grid_version` | string ! | Phiên bản định nghĩa lưới nguồn. |
| `population_version` | string ! | Phiên bản dữ liệu dân số. |
| `reference_year` | int ! | Năm tham chiếu của dữ liệu dân số. |
| `population_count` | bigint ? | Tổng số người ước tính theo diện tích pixel giao vùng trong AOI, làm tròn sau khi cộng. Null khi không có giá trị dân số hợp lệ. |
| `region_area_m2` | double ! | Diện tích toàn vùng trước khi cắt theo AOI, tính bằng m². |
| `grid_covered_area_m2` | double ! | Diện tích trong AOI được các ô lưới đã qua DQ phủ, tính bằng m². |
| `valid_population_area_m2` | double ! | Phần diện tích phủ có giá trị dân số hợp lệ, tính bằng m². |
| `coverage_fraction` | double ! | Tỷ lệ diện tích có giá trị hợp lệ trên diện tích toàn vùng, chặn trên ở 1. |

Trong hai bảng, `LK` đánh dấu thành phần của khóa logic dùng khi ghi Iceberg. Code không khai báo PK/FK vật lý cho các bảng này. Cả hai dùng tổng có trọng số theo tỷ lệ diện tích pixel giao vùng. Bảng ghi kết quả tổng hợp dưới dạng `BIGINT`.

Nguồn: [schema Iceberg](../../src/flashflood_data/storage/iceberg_schemas.py#L622), [tổng hợp theo vùng và khóa ghi](../../src/flashflood_data/pipelines/silver_population/rollup.py#L32).

### `silver.dim_road_node` — `(road_node_id, road_version)`

**Vai trò:** Định nghĩa các nút của mạng đường theo phiên bản road graph.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `road_node_id` | string ! PK | ID nút road graph. |
| `road_version` | string ! PK | Version road graph. |
| `osm_node_id` | long ? | OSM node ID gốc đã xác minh cho graph theo node ID. Các bản graph v1 dựng từ geometry có thể để trống. |
| `geometry_wkb` | binary ! | Điểm nút. |
| `crs` | string ! | CRS geometry. |
| `elevation_m` | double ? | Cao độ tại nút nếu có dữ liệu. Graph dựng từ OSM để trống trường này. Cao độ dọc cạnh do `road_edge_terrain` lưu. |
| `node_type` | string ! | Junction, endpoint, access point. |
| `source_object_id` | string ! FK | Snapshot OSM gốc. |

### `silver.dim_road_edge` — `(road_edge_id, road_version)`

**Vai trò:** Định nghĩa các cạnh đường và thuộc tính tĩnh phục vụ tìm đường.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `road_edge_id` | string ! PK | ID cạnh đường. |
| `road_version` | string ! PK | Version graph. |
| `from_node_id` | string ! FK | Nút đầu cùng `road_version`. |
| `to_node_id` | string ! FK | Nút cuối cùng `road_version`. |
| `osm_way_id` | long ? | Way ID gốc. |
| `geometry_wkb` | binary ! | LineString cạnh. |
| `crs` | string ! | CRS geometry. |
| `length_m` | double ! | Chiều dài cạnh. |
| `base_travel_time_s` | double ? | Thời gian cơ sở theo cấu hình của graph. Định tuyến theo chiều và phương tiện dùng `road_edge_travel_profile`. |
| `oneway` | boolean ! | Hướng đi cho phép. |
| `highway_class` | string ? | Phân loại OSM. |
| `surface` | string ? | Loại mặt đường. |
| `bridge` | boolean ? | Có cầu. |
| `tunnel` | boolean ? | Có hầm. |
| `ford` | boolean ? | Tag xác nhận đường qua ngầm/lòng suối; null nếu thiếu hoặc chưa phân giải. |
| `osm_layer` | string ? | Giá trị layer OSM được chuẩn hóa có kiểm chứng; phục vụ QA tách mức giao thông. |
| `source_object_id` | string ! FK | Snapshot OSM gốc. |

### `silver.road_edge_terrain` — `(road_edge_id, road_version, terrain_version)`

**Vai trò:** Lưu mặt cắt cao độ, độ dốc dọc cạnh và phần chiều dài được phân loại
vùng núi từ Copernicus DEM và UNEP-WCMC. Khi nguồn raster hoặc phương pháp thay
đổi, pipeline có thể công bố `terrain_version` mới cho cùng `road_version`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `road_edge_id` | string ! PK/FK | Cạnh trong `silver.dim_road_edge`. |
| `road_version` | string ! PK/FK | Phiên bản mạng đường của cạnh. |
| `terrain_version` | string ! PK | Phiên bản kết quả địa hình theo mạng đường, đầu vào raster và phương pháp lấy mẫu. |
| `road_length_m` | double ! | Chiều dài cạnh dùng để tính tỷ lệ phủ, đơn vị mét. |
| `start_elevation_m` | double ? | Cao độ tại đầu hình học cạnh. |
| `end_elevation_m` | double ? | Cao độ tại cuối hình học cạnh. |
| `ascent_m` | double ? | Tổng độ cao tăng khi đi theo chiều hình học trên các khoảng DEM đủ điều kiện tính dốc. |
| `descent_m` | double ? | Tổng độ cao giảm khi đi theo chiều hình học trên các khoảng DEM đủ điều kiện tính dốc. |
| `forward_uphill_grade_p95_pct` | double ? | Phân vị 95 của độ dốc lên theo chiều hình học, có trọng số chiều dài, đơn vị phần trăm. |
| `reverse_uphill_grade_p95_pct` | double ? | Phân vị 95 của độ dốc lên khi đi ngược chiều hình học, có trọng số chiều dài, đơn vị phần trăm. |
| `dem_sample_count` | int ! | Số vị trí lấy mẫu dọc đường. Cạnh cầu hoặc hầm hiện có giá trị 0. |
| `dem_valid_sample_count` | int ! | Số vị trí lấy được cao độ hợp lệ. |
| `dem_supported_length_m` | double ! | Tổng chiều dài các khoảng đủ điều kiện tính độ dốc. |
| `dem_coverage_fraction` | double ! | Chiều dài đủ điều kiện tính dốc chia cho chiều dài cạnh, từ 0 đến 1. |
| `mountain_fraction` | double ? | Chiều dài qua lớp núi chia cho chiều dài có phân loại hợp lệ. Để trống khi toàn bộ cạnh thiếu phân loại. |
| `mountain_coverage_fraction` | double ! | Chiều dài có phân loại núi hoặc ngoài núi hợp lệ chia cho toàn bộ chiều dài cạnh. |
| `road_snapshot_id` | long ! | Snapshot Iceberg của `silver.dim_road_edge` dùng lúc tính. |
| `dem_coverage_snapshot_id` | long ! | Snapshot `bronze.raster_coverage` dùng để chọn tile DEM. |
| `mountain_coverage_snapshot_id` | long ! | Snapshot `bronze.raster_coverage` dùng để chọn raster phân loại núi. |
| `profile_samples_json` | json ? | Danh sách cặp `[fraction, elevation_m]` theo chiều hình học. `fraction` từ 0 đến 1. Cao độ null biểu diễn khoảng trống. |
| `quality_flags` | list_string ! | Cờ về điều kiện tính dốc, độ phủ và nguồn raster. Ví dụ `short_dem_support`, `bridge_grade_unknown`, `mountain_nodata`. |

Đoạn ngắn hơn khoảng lấy mẫu tối thiểu có thể có cao độ mà thiếu độ dốc. Với
cầu và hầm, pipeline để trống cao độ mặt đường và độ dốc khi chỉ có DEM bề
mặt. Các ô NoData của lớp núi chỉ làm giảm `mountain_coverage_fraction`.

### `silver.road_edge_travel_profile` — `(road_edge_id, road_version, direction, vehicle_profile_id, routing_profile_version)`

**Vai trò:** Lưu quyền đi và chi phí thời gian theo từng cạnh, chiều đi và
profile phương tiện. Một cạnh có thể có hai dòng `forward` và `reverse` cho ô
tô, kể cả khi một chiều bị cấm. Ghép với bảng địa hình bằng
`(road_edge_id, road_version, terrain_version)`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `road_edge_id` | string ! PK/FK | Cạnh trong mạng đường. |
| `road_version` | string ! PK/FK | Phiên bản mạng đường. |
| `direction` | string ! PK | `forward` đi từ nút đầu đến nút cuối của cạnh, `reverse` đi chiều ngược lại. |
| `vehicle_profile_id` | string ! PK | Profile phương tiện. Cấu hình hiện tại có `car`. |
| `routing_profile_version` | string ! PK | Phiên bản chi phí di chuyển theo graph, địa hình, cấu hình tốc độ và thuật toán. |
| `terrain_version` | string ! FK | Phiên bản địa hình dùng cùng cạnh và phiên bản mạng đường. |
| `access_status` | string ! | `allowed`, `prohibited` hoặc `unknown`, dựa trên quy tắc phương tiện và tag OSM. |
| `base_speed_kmh` | double ? | Tốc độ cơ sở theo loại đường, sau áp dụng giới hạn `maxspeed` nếu đủ điều kiện. |
| `base_travel_time_s` | double ? | Thời gian cơ sở theo chiều dài cạnh và tốc độ, tính bằng giây. Tính khi chiều được phép đi và có tốc độ. |
| `adjusted_travel_time_s` | double ? | Thời gian sau hiệu chỉnh theo dốc lên, mặt đường hoặc độ êm nếu có quy tắc đã cấu hình. Dùng thời gian cơ sở khi không áp dụng hiệu chỉnh. |
| `speed_source` | string ? | Nguồn và loại ước lượng tốc độ, ví dụ `assumed` hoặc `observed`. Có thể kèm dấu hiệu đã áp dụng giới hạn OSM. |
| `adjustment_sources` | list_string ! | Nguồn của các hệ số hiệu chỉnh đã áp dụng. Danh sách rỗng khi dùng thời gian cơ sở. |
| `quality_flags` | list_string ! | Cờ địa hình, quyền đi và tốc độ. Ví dụ `access_unmapped`, `missing_base_speed`, `assumed_base_speed`. |

Định tuyến theo thời gian bỏ qua chiều có thời gian đi null. Trạng thái đóng,
mở hoặc hạn chế theo từng thời điểm do `road_status_evidence` và kịch bản Gold
xử lý.

### `silver.road_access_point` — `(access_point_id, road_version, access_build_version)`

**Vai trò:** Nối điểm dân cư OSM, cơ sở Silver và điểm ra biên AOI vào mạng
đường để chọn điểm đi, điểm đến và đánh giá khả năng tiếp cận. Bảng giữ cả
những điểm chưa nối được để theo dõi độ phủ.

Khi đã công bố danh mục dân cư tương thích với basin version của mạng đường, nguồn cho `settlement` là `dim_settlement` và nguồn cho `facility` là `dim_facility`, theo snapshot đã audit. Cạnh đường và tag gắn với bản Road vẫn được đọc để xét quyền đi và vị trí ghép. Điểm biên do Road Access Points sinh. Điểm sơ tán được xác minh qua danh mục rà soát riêng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `access_point_id` | string ! PK | ID xác định của điểm tiếp cận theo loại và định danh nguồn. |
| `road_version` | string ! PK/FK | Phiên bản mạng đường dùng để ghép điểm. |
| `access_build_version` | string ! PK | Phiên bản kết quả ghép từ đầu vào đã ghim và cấu hình ghép. |
| `point_type` | string ! | `settlement`, `facility` hoặc `external_gateway`. |
| `name` | string ? | Tên điểm từ nguồn nếu có. |
| `destination_group` | string ? | Nhóm đích dùng khi tính khả năng tiếp cận, ví dụ `healthcare` hoặc `shelter`. Có thể để trống cho khu dân cư. |
| `facility_type` | string ? | Loại cơ sở nếu điểm thuộc nhóm cơ sở. |
| `source_feature_id` | string ! | Định danh đối tượng nguồn, ví dụ ID điểm OSM, `facility_id` hoặc ID nút biên. |
| `source_object_id` | string ? FK | Object Raw nếu xác định được. Có thể để trống với điểm khảo sát từ cấu hình. |
| `source_version` | string ! | Phiên bản parser OSM, phiên bản cơ sở, AOI routing hoặc bộ điểm khảo sát tùy nguồn. |
| `settlement_id`, `settlement_version` | string ? FK, string ? FK | Cặp khóa danh mục dân cư cho build mới. Dòng đời cũ và loại điểm khác để null. |
| `facility_id`, `facility_version` | string ? FK, string ? FK | Cặp khóa danh mục cơ sở cho điểm có đối tượng nguồn đã chuẩn hóa. Điểm biên và điểm khảo sát độc lập để null. |
| `position_method` | string ! | Cách xác định vị trí, như `source_point`, `representative_point`, `reviewed_point` hoặc `scope_boundary_node`. |
| `geometry_wkb` | binary ! | Vị trí điểm nguồn hoặc điểm đại diện, trước khi chiếu vào cạnh. |
| `crs` | string ! | Hệ tọa độ của điểm lưu, hiện là EPSG:4326. |
| `road_edge_id` | string ? FK | Cạnh được chọn, tham chiếu cùng `road_version`. Có thể để trống nếu chưa xác định được cạnh. |
| `edge_fraction` | double ? | Vị trí nối theo tỷ lệ chiều dài cạnh. `0` là nút đầu và `1` là nút cuối. |
| `snap_distance_m` | double ? | Khoảng cách theo mét từ điểm hoặc lối vào được khai báo đến cạnh gần nhất đủ điều kiện. Có thể lưu khoảng cách ứng viên gần nhất khi ghép mơ hồ. |
| `snap_status` | string ! | `snapped`, `too_far`, `ambiguous`, `insufficient_access_evidence` hoặc `unverified_gateway`. |
| `quality_status` | string ! | `passed` khi đã nối được và `warning` cho các trạng thái còn lại. |
| `entry_reference` | string ? | Tham chiếu bằng chứng khảo sát lối vào hoặc kết nối tại biên AOI. |
| `is_verified_evacuation_site` | boolean ! | Cờ điểm sơ tán đã được xác minh từ danh mục rà soát. |
| `pipeline_run_id` | string ! FK | Lần chạy công bố bản ghi, tham chiếu `meta.pipeline_runs`. |

Điểm `unverified_gateway` có thể được gắn chính xác vào đầu cạnh ở biên AOI.
Gold dùng điểm này để nhận biết tuyến còn có thể ra khỏi phạm vi đang xét.
Điểm dân cư hoặc cơ sở chưa nối được vẫn cần đối chiếu trước khi kết luận về
khả năng tiếp cận. [Runbook định tuyến](../runbooks/road_routing_accessibility.md)

Trạng thái đường theo thời gian có các bảng riêng.

| Bảng | Grain | Nội dung |
| --- | --- | --- |
| `bronze.road_status_raw` | `object_id × source_row_number` | Bản ghi nguồn, checksum/URI và mốc hệ thống nhận. |
| `silver.road_status_evidence` | `evidence_id × match_version` | Bằng chứng mở, hạn chế, đóng, giờ khả dụng, thời hiệu và kết quả ghép vào graph. |

### `silver.road_basin` — `(road_edge_id, road_version, basin_id, basin_version, geometry_processing_version)`

**Vai trò:** Cho biết đoạn đường đi qua basin nào và phần chiều dài nằm trong basin đó.

Phiên bản hiện tại dùng basin thủy văn Sơn La đã publish. Mỗi cạnh được giữ nguyên
hình học giữa hai nút, kể cả phần ngoài AOI. Quan hệ `road_basin` chỉ ghi giao
tuyến có chiều dài dương đo ở EPSG:32648. Một bản Road được công bố khi Meta
ghi đủ snapshot của node, edge và quan hệ basin trong cùng run.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `road_edge_id` | string ! PK/FK | Cạnh đường. |
| `road_version` | string ! PK/FK | Version road graph. |
| `basin_id` | string ! PK/FK | Basin giao với cạnh. |
| `basin_version` | string ! PK/FK | Basin version. |
| `geometry_processing_version` | string ! PK | Cách overlay. |
| `length_inside_m` | double ! | Chiều dài cạnh nằm trong basin. |
| `intersection_ratio` | double ! | Tỷ lệ cạnh trong basin. |
| `quality_status` | string ! | QA gán basin. |

### `silver.river_crossing` — một dòng / `crossing_id`

**Vai trò:** Xác định vị trí đường cắt sông, phục vụ kiểm tra cầu/điểm vượt và rủi ro gián đoạn.

Pipeline `silver_river_crossings` tìm điểm giao của cạnh đường với HydroRIVERS
hoặc OSM waterway. Giao điểm chỉ có hình học nhận `unknown`. Nhánh OSM chỉ bổ
sung giao điểm có tag `bridge` hoặc `ford` từ cạnh đường. Một cạnh có thể giao
nhiều điểm. ID dùng khóa nguồn, phiên bản xử lý và vị trí đã chuẩn hóa. Khả năng
đi qua và gián đoạn theo scenario thuộc Gold.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `crossing_id` | string ! PK | ID ổn định của giao cắt. |
| `road_edge_id` | string ! FK | Cạnh đường. |
| `road_version` | string ! FK | Version cạnh đường. |
| `river_reach_id` | string ? FK | Reach HydroRIVERS khi có. Dòng chỉ có geometry OSM waterway để trống. |
| `river_version` | string ! | Phiên bản HydroRIVERS pin cho cả lần chạy. Kết hợp với `river_reach_id` để join khi có reach. |
| `crossing_type` | string ! | Cầu, ford, điểm giao chưa rõ. |
| `geometry_wkb` | binary ! | Điểm giao. |
| `crs` | string ! | CRS geometry. |
| `deck_height_m` | double ? | Cao độ mặt cầu, chỉ khi có nguồn. |
| `geometry_processing_version` | string ! | Cách phát hiện giao cắt. |
| `quality_status` | string ! | Kết quả QA của giao điểm và bằng chứng. |
| `waterway_osm_id` | string ? FK | ID way `waterway=river\|stream` của giao điểm chỉ có trong OSM. |
| `waterway_object_id` | string ? FK | Object Geofabrik chứa way. Join với `bronze.osm_feature_raw` qua `(object_id, osm_type='way', osm_id)`. |

### `silver.source_document` — `(document_id, document_version)`

Tài liệu chuẩn hóa cho phép trích lại bằng chứng mà vẫn xác định được bản nguồn.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `document_id`, `document_version` | string ! PK | Mã tài liệu và phiên bản theo nội dung cùng phiên bản nguồn. |
| `document_type`, `source_id` | string ! | Loại tài liệu và mã nguồn. |
| `source_record_id`, `article_key` | string ? | Mã dòng lịch sử hoặc mã bài báo. |
| `object_id`, `source_revision` | string ! | Đối tượng Raw và phiên bản đầu vào. |
| `title`, `source_url` | string ? | Tiêu đề và liên kết gốc. |
| `content_text`, `content_text_checksum` | string ! | Văn bản chuẩn hóa dùng xác định vị trí đoạn trích và checksum. |
| `source_fields_json` | json ? | Các trường gốc của tài liệu. |
| `published_at` | timestamp ? | Thời gian xuất bản nếu biết. |
| `retrieved_at` | timestamp ! | Thời gian lấy tài liệu. |
| `is_current` | boolean ! | Phiên bản được chọn cho lần xử lý hiện tại. |
| `normalization_version`, `quality_status` | string ! | Phiên bản chuẩn hóa và kết quả kiểm tra. |

### `silver.flood_event_mention` — một dòng / `mention_id`

Các quy tắc trích từng đoạn bằng chứng trong đúng phiên bản tài liệu.
Tin báo vào hàng đợi `needs_review`. Chỉ các đoạn `accepted` được đưa vào bước hợp nhất sự kiện.
[Quy trình duyệt](../runbooks/flood_news_review.vi.md) giữ nguyên mã đoạn trích và nội dung gốc khi sửa thông tin diễn giải.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `mention_id` | string ! PK | Hash document/version, span và extractor/version/candidate xác định. |
| `document_id` | string ! FK | Tài liệu nguồn. |
| `document_version` | string ! FK | Version full text dùng để trích. |
| `source_record_id` | string ? | Record lịch sử có cấu trúc nếu nguồn là bảng sự kiện. |
| `evidence_start`, `evidence_end` | int ! | Khoảng ký tự nửa mở trong full text. |
| `evidence_text` | string ! | Văn bản chứng cứ, phải khớp span. |
| `evidence_text_hash` | string ! | SHA-256 của evidence text theo quy ước encoding. |
| `start_time`, `end_time` | timestamp ? | Thời gian được trích, chưa tự suy nếu thiếu. |
| `time_precision` | string ! | Sau khi duyệt, `day` bao trọn một ngày lịch UTC+7, `range` là khoảng có hai mốc, `exact` có thể chỉ có giờ bắt đầu. Đoạn chưa xác minh có thể là `unknown` hoặc `month`. |
| `place_text` | string ? | Địa danh nguồn mô tả. |
| `admin_id` | string ? | Địa danh hành chính đã resolve nếu đủ evidence. |
| `geometry_wkb`, `crs` | binary ?, string ? | Vị trí/hình học nếu resolve được, có CRS. |
| `raw_facts_json` | json ! | Chi tiết gốc và quyết định tại `review` nếu đã duyệt, gồm người duyệt, thời gian, lý do, mã sự kiện được chọn và dữ liệu hiệu chỉnh. |
| `event_type` | string ! | Loại sự kiện. |
| `observed` | boolean ! | Đoạn trích mô tả hiện tượng đã xảy ra theo bộ quy tắc. |
| `time_text`, `geometry_kind` | string ? | Cụm thời gian nguyên văn và loại hình học. |
| `admin_snapshot_id` | long ? | Snapshot địa giới dùng đối chiếu. |
| `footprint_verified` | boolean ! | Có bằng chứng xác minh phạm vi hay chưa. |
| `severity`, `damage_unit` | string ? | Mức độ được mô tả và đơn vị thiệt hại. |
| `casualties`, `affected_population` | long ? | Số người tử vong và số người chịu ảnh hưởng nếu biết. |
| `damage_value` | double ? | Giá trị thiệt hại. |
| `extractor_name`, `extractor_version`, `gazetteer_version` | string ! | Bộ trích xuất và phiên bản danh mục địa danh. |
| `confidence` | double ! | Điểm của bộ trích xuất. |
| `review_status`, `quality_status` | string ! | Trạng thái duyệt và kết quả kiểm tra. |
| `quality_rule_ids` | list(string) ! | Mã quy tắc được ghi nhận. |

### `silver.observed_flood_event` — `(flood_event_id, event_revision)`

**Vai trò:** Chuẩn hóa sự kiện lũ được báo cáo từ tài liệu, có revision và độ tin cậy.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `flood_event_id` | string ! PK | ID sự kiện ổn định qua revision. |
| `event_revision` | int ! PK | Phiên bản diễn giải từ evidence. |
| `canonical_payload_hash` | string ! | Hash dùng phát hiện thay đổi nội dung đã hợp nhất. |
| `event_type`, `time_precision` | string ! | Loại lũ và độ chính xác thời gian. |
| `start_time`, `end_time` | timestamp ? | Khoảng sự kiện không bao gồm mốc cuối. Nếu chỉ biết giờ bắt đầu, giữ `end_time = null`. Khi ghép chỉ so sánh mốc đã biết. Replay tự động cần cả hai mốc. |
| `admin_id`, `geometry_kind`, `crs` | string ? | Mã địa giới, loại hình học và hệ tọa độ. |
| `geometry_wkb` | binary ? | Hình học được chọn khi hợp nhất. |
| `footprint_verified` | boolean ! | Trạng thái xác minh phạm vi thực tế. |
| `severity`, `damage_unit` | string ? | Mức độ được báo cáo và đơn vị thiệt hại. |
| `casualties`, `affected_population` | long ? | Số người tử vong và số người chịu ảnh hưởng. |
| `damage_value` | double ? | Giá trị thiệt hại. |
| `fact_resolution_json` | json ! | Các giá trị thống nhất, còn thiếu hoặc xung đột theo trường. |
| `is_current` | boolean ! | Phiên bản hiện hành. |
| `match_policy_version`, `merge_policy_version` | string ! | Phiên bản quy tắc ghép và hợp nhất. |
| `review_status`, `quality_status` | string ! | Trạng thái duyệt và kết quả kiểm tra. |

### `silver.event_basin` — `(flood_event_id, event_revision, basin_id, basin_version, relation_type)`

**Vai trò:** Liên kết một sự kiện lũ với một hoặc nhiều basin, kèm diện tích ảnh hưởng theo từng basin khi có footprint đáng tin cậy.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `flood_event_id` | string ! PK/FK | Sự kiện. |
| `event_revision` | int ! PK/FK | Revision sự kiện. |
| `basin_id` | string ! PK/FK | Basin được gán. |
| `basin_version` | string ! PK/FK | Geometry version. |
| `relation_type` | string ! PK | `footprint_intersection`, `point_location` hoặc `admin_reference`. |
| `method`, `method_version` | string ! | Cách liên kết và phiên bản áp dụng. |
| `confidence` | double ! | Độ tin cậy của quan hệ. |
| `affected_area_km2` | double ? | Diện tích giao khi đã xác minh vùng ngập. Để null với xã hoặc điểm tham chiếu. |
| `footprint_verified` | boolean ! | Phạm vi đã được xác minh hay chưa. |
| `quality_status` | string ! | Kết quả kiểm tra. |

### `silver.event_evidence` — `(flood_event_id, event_revision, mention_id, evidence_role)`

Bảng này cho phép truy từ một phiên bản sự kiện về nhiều đoạn trích và bài báo.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `flood_event_id` | string ! PK/FK | Mã sự kiện. |
| `event_revision` | int ! PK/FK | Phiên bản diễn giải. |
| `mention_id` | string ! PK/FK | Mã đoạn trích trong tài liệu. |
| `evidence_role` | string ! PK | Pipeline hiện ghi `supports` cho đoạn trích được hợp nhất. |
| `match_confidence` | double ! | Điểm ghép bằng chứng với sự kiện. |
| `match_policy_version` | string ! | Phiên bản quy tắc ghép. |
| `quality_status` | string ! | Kết quả kiểm tra. |

## 4. Gold và Serving — mô hình, đánh giá, sản phẩm

Gold lưu đánh giá SCS–CN và kết quả tác động theo phiên bản. Sau khi assessment
được audit, DAG đích `gold_impact_and_publish` truy vấn KG cho toàn phạm vi,
tính tác động và khả năng tiếp cận rồi công bố qua `meta.risk_release_manifest`.
Bằng chứng đường cập nhật hoặc phiên bản KG tương thích mới sẵn sàng có thể
kích hoạt tính lại. Live và Historical Replay dùng chung contract. Các trường
khí tượng và lớp nền tiếp tục đọc từ Silver theo phiên bản tương ứng.
[Phương pháp đánh giá đa cửa sổ](../FloodLakeKG_Multi_Window_Flood_Assessment_Plan%20%281%29.md) · [Kế hoạch Gold Impact](../superpowers/plans/2026-12-07-gold-kg-impact-evacuation-routing.vi.md)

### `gold.forecast_rainfall_outlook`

Lưu sàng lọc mưa thử nghiệm theo cửa sổ, lượt dữ liệu và phiên bản ngưỡng.
IFS có một tín hiệu cho mỗi lưu vực và cửa sổ. Tomorrow.io có một tín hiệu
cho từng điểm theo dõi, lưu mã lưu vực dùng để tra tham chiếu. Bảng hỗ trợ
đối chiếu theo thời điểm dự báo đã có, độc lập với release `PROJECTED`.

| Thuộc tính | Ý nghĩa |
|---|---|
| `outlook_id` | Khóa xác định từ nội dung đầu vào, cấu hình và kết quả. |
| `scope_id`, `source_id`, `basin_id`, `basin_version` | Phạm vi, nguồn và lưu vực tham chiếu. |
| `location_id`, `sampling_version` | Điểm Tomorrow.io và phiên bản ánh xạ. Rỗng với IFS. |
| `model_run_time`, `available_at` | Cycle của mô hình (nếu có) và giờ đã nhận đủ dữ liệu dùng trong kết quả. |
| `window_start`, `window_end`, `window_hours` | Khoảng hiệu lực dự báo. |
| `source_revisions` | Revision đầu vào theo nguồn, kèm tham chiếu snapshot trong Meta. |
| `rainfall_mm`, `coverage_fraction` | Mưa tích lũy dự báo và độ phủ diện tích hoặc tỷ lệ phút hợp lệ. |
| `threshold_mm`, `exceeds`, `status` | Ngưỡng tham chiếu, cờ chạm hoặc vượt và trạng thái so sánh. Cờ rỗng khi không so được. |
| `reference_version`, `policy_version` | Phiên bản bộ tham chiếu và phép sàng lọc thử nghiệm. |

```mermaid
flowchart LR
  W["Silver basin_weather_value"] --> ST["Silver storm state và excess interval"]
  CN["Silver basin_curve_number"] --> ST
  ST --> A["Gold basin_flood_assessment"]
  W --> A
  REF["Gold basin_scs_cn_reference"] --> A
  A --> EV["Gold model_evaluation"]
  A --> I["Gold impact và kiểm tra tiếp cận"]
  GEO["Silver geometry, topology và mapping"] --> KG["Neo4j theo graph_version"]
  KG --> I
  ROAD["Silver road graph, travel profile, access point"] --> I
  STATUS["Silver road_status_evidence"] --> I
  I --> BI["Gold basin_impact"]
  I --> RI["Gold road_segment_impact"]
  I --> AC["Gold release_settlement_accessibility"]
  BI --> RP["Meta risk_release_manifest"]
  RI --> RP
  AC --> RP
  RP --> UI["Trino / FastAPI / Dashboard"]
  RP --> ROUTE["Routing API"]
  ROAD --> ROUTE
  KG -. "giải thích theo release" .-> UI
  ROUTE --> UI
  RE["Gold flood_replay_run"] --> RS["Gold flood_replay_slot"]
  RP --> RS
  RS --> UI
  GEO --> UI
  A -. "base assessment" .-> P["Gold basin_streaming_assessment"]
  M["Silver basin_minutely_forecast"] -.-> P
  P -. "đánh giá thử nghiệm sau hiệu chỉnh" .-> UI
  OW["Redis · OpenWeather forecast tại điểm"] -. "overlay Live và TTL" .-> UI
```

### `gold.basin_scs_cn_reference` — một dòng / `reference_id`

Lưu thống kê được fit trên kỳ tham chiếu trước đánh giá. `reference_set_id`
ghim kỳ, policy nguồn, snapshot thời tiết, phiên bản basin và ngưỡng QA.

| `reference_kind` | Cửa sổ và mùa | Giá trị tham chiếu |
| --- | --- | --- |
| `rain_p99` | 1, 3 và 6 giờ. `ALL` cho fit truyền thống hoặc `06-09` cho bộ đã chọn theo mùa. | `p99_mm` |
| `soil_moisture_q33_q67` | Độ ẩm 0–7 cm, mẫu giờ, theo `DJF`, `MAM`, `JJA`, `SON` tại Việt Nam. | `q33_m3m3`, `q67_m3m3` |
| `excess_p95` | `CURRENT` 3 giờ, `06-09`. Hồ sơ ERA5-Land dùng cho thử nghiệm hồi cứu. Hồ sơ PDIR‑Now dùng cho thử nghiệm Live với CN II đúng phiên bản và khoảng khô 5 giờ. | `p95_mm` của mưa dư SCS–CN |
| `surface_runoff_p95` | `CURRENT` 3 giờ, `06-09`, hồ sơ nguồn ERA5-Land. | `p95_mm` của runoff bề mặt |

Bảng giữ `sample_count`, `expected_count`, `coverage_fraction` và
`quality_status` để kiểm tra độ phủ. Bộ mùa có thêm `reference_set_kind`,
`source_profile_json`, `artifact_sha256`, `cn_build_version`, các số đợt mưa
và mẫu ở phần đuôi (`independent_storm_count`, `tail_sample_count`,
`tail_storm_count`), cờ `stable_within_factor_two` và `quality_flags_json`.
`reference_end` là điểm cuối kỳ fit. `selection_end` lưu điểm cuối kỳ dùng
để chọn cách chia mùa. Với bộ mùa, Assessment đối chiếu nguồn và giờ địa
phương rồi kiểm tra cả mốc lựa chọn trước khi dùng ngưỡng trong hồi cứu.
Bộ `live_pdir_experimental_v1` ghi P99 mưa và P95 mưa dư theo lưới
PDIR‑Now đã hiệu chỉnh. Các chỉ tiêu chưa đạt có trạng thái `warning`
và giá trị ngưỡng `NULL`. Audit giữ checksum hồ sơ, CN, mùa fit và
mùa giữ riêng. Snapshot thời tiết là snapshot nền của chiến dịch fit
từ archive PDIR.
[Hướng dẫn công bố bộ reference](../../src/flashflood_data/pipelines/gold_scs_cn_reference/README.md)

### `gold.basin_flood_assessment` — một dòng / `assessment_id`

[Mô phỏng Live](../runbooks/live_simulation.vi.md) chỉ lưu mốc được chọn. Mỗi mốc
ghi CURRENT 3h cho cả 179 lưu vực, với `calibration_status=experimental`.
Mưa 1/3/6h, mưa dư, phiên bản ngưỡng giả định, giờ và căn cứ nằm trong
`source_refs.classification`. Các khóa ngưỡng hiệu chỉnh để null. Nhánh
này không phát sự kiện vận hành. Khi đọc dữ liệu thật cần lọc đúng `run_mode`
và ghim các bảng tác động theo release đã công bố của cùng chế độ.

Lưu kết quả SCS–CN theo basin, thời điểm, cửa sổ và revision. Dùng cùng
`assessment_set_id` cho bản đồ, KPI và thứ hạng để giữ đồng nhất scope,
mốc đánh giá và cấu hình. ID xác định từ basin/version, scope, chế độ, loại
đánh giá, as-of, target, cửa sổ, cấu hình và revision đầu vào.

CURRENT công bố 1, 3 và 6 giờ cùng `target_time`. Assessment chọn CN theo
độ ẩm trước đợt nếu đã có bộ tham chiếu đủ điều kiện. Chế độ hồi cứu ưu tiên
mưa GSMaP Standard, rồi PDIR-Now và ERA5-Land. Chế độ operational ưu tiên
GSMaP NOW, rồi PDIR-Now. Operational chọn `surface_runoff` từ cycle GFS
mới nhất đủ các giờ của cửa sổ và khả dụng tại `as_of_time`. Khi thiếu cycle
đủ điều kiện, Operational dùng runoff ERA5-Land cho cửa sổ. Hồi cứu dùng
runoff ERA5-Land. Sau audit,
DAG phát `flood_assessment_published` kèm refs của từng assessment set và cờ
`is_full_scope`. Khi đã cấu hình bộ ngưỡng phù hợp, Publisher áp dụng Policy A
cho CURRENT 3 giờ và ghi căn cứ vào `source_refs.classification`. Impact
chỉ dùng ngưỡng đã kiểm chứng và kết quả đầy đủ cho quyết định loại cạnh theo
mô hình. V1 dùng 3 giờ cho dashboard
mặc định và policy định tuyến. Đổi cửa sổ hiển thị chỉ đổi chi tiết assessment,
policy vẫn theo release. PROJECTED từ IFS và OpenWeather tạm thời có context riêng.
[Cách chạy DAG](../../src/flashflood_data/pipelines/gold_basin_flood_assessment/README.md)

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `assessment_id`, `assessment_set_id` | string ! | Khóa dòng và ID tập kết quả công bố. |
| `basin_id`, `basin_version`, `spatial_scope_id` | string ! | Basin, phiên bản geometry và phạm vi xếp hạng. |
| `assessment_type`, `run_mode` | string ! | CURRENT/PROJECTED và chế độ retrospective, operational, operational replay hoặc simulation. |
| `simulation_id` | string ? | Mã phiên do máy chủ cấp, bắt buộc ở chế độ simulation và null ở chế độ khác. Phiên và revision cùng tham gia định danh tập đánh giá. |
| `as_of_time`, `target_time`, `window_start`, `window_end` | timestamp ! | Mốc giới hạn thông tin và cửa sổ `[start,end)`. Target là cuối cửa sổ. |
| `window_hours`, `forecast_lead_minutes` | int !, int ? | Độ dài cửa sổ và khoảng dự phóng từ as-of. |
| `observation_cutoff` | timestamp ? | Cuối chuỗi mưa vệ tinh liên tục được chọn. |
| `configuration_id`, `threshold_version`, `revision_id`, `supersedes_id` | string !, string ?, string !, string ? | Phiên bản cấu hình, phiên bản bộ ngưỡng Policy A, revision và assessment được thay thế. |
| `rain_event_id`, `storm_state_ref`, `arc_class` | string ? | Phiên bản đợt mưa, trạng thái và nhóm ẩm. |
| `cn_base`, `cn_selected`, `soil_moisture_at_event_start` | double ? | CN II, CN áp dụng và độ ẩm trước đợt. |
| `cn_fallback` | boolean ! | Đã dùng CN II do thiếu hoặc quá hạn dữ liệu ẩm. |
| `rainfall_mm`, `excess_rainfall_mm`, `runoff_mm` | double ? | Ba đại lượng theo cửa sổ. Mưa dư và runoff là hai tín hiệu riêng. |
| `rain_reference_mm`, `rain_ratio` | double ? | P99 của basin và cửa sổ, và tỷ lệ mưa/P99 khi mưa đủ slot và P99 dương. |
| `rain_reference_id`, `moisture_reference_id` | string ? | Các dòng tham chiếu thực dùng. Với cửa sổ chứa nhiều đợt, đối chiếu CN và tham chiếu từng đợt qua `source_refs`. |
| `excess_threshold_ref_id`, `runoff_threshold_ref_id` | string ? | ID của từng ngưỡng đã áp dụng, xác định từ phiên bản bộ và khóa ngưỡng theo basin, biến, nguồn và cấu hình. Xem giá trị mm trong `source_refs.classification.signals`. |
| `excess_ratio`, `runoff_ratio`, `ranking_ratio` | double ? | Tỷ lệ tín hiệu trên ngưỡng đã áp dụng và tỷ lệ lớn nhất dùng để xếp hạng. |
| `priority_level`, `priority_rank`, `reason_codes` | string ?, int ?, list<string> ! | Nhóm ưu tiên, rank trong cùng set và lý do. Ngưỡng chưa có thì chưa xếp hạng. |
| `source_refs`, `coverage_by_signal` | json ! | Product, cycle, revision, mốc khả dụng/thu nhận và coverage theo tín hiệu. |
| `data_status`, `quality_status`, `calibration_status` | string ! | Độ đầy đủ, DQ và trạng thái hiệu chỉnh. Khi áp dụng Policy A, `data_status` phản ánh cặp tín hiệu có thể so với ngưỡng. Độ đầy đủ tín hiệu gốc nằm trong `source_refs.classification.input_data_status`. |
| `pipeline_run_id`, `published_at` | string ! FK, timestamp ! | Run truy snapshot/lineage trong Meta và thời điểm công bố. |

Cấu hình hỗ trợ các cửa sổ 1, 3 và 6 giờ, mặc định 3 giờ. CN được giữ cố định
trong đợt. Cộng ΔE và runoff trên cùng cửa sổ hợp lệ. Chỉ dùng input đã khả dụng,
được thu nhận và công bố tại as-of khi chạy operational replay. Phân biệt
`PRIORITY_REVIEW`, `MONITOR`, `NOT_FLAGGED`, `NO_DATA` với độ đầy đủ
(`PARTIAL`) và độ mới (`STALE`). [Quy tắc đánh giá đa cửa sổ](../FloodLakeKG_Multi_Window_Flood_Assessment_Plan%20%281%29.md)

`forecast_lead_minutes` chỉ có ý nghĩa với dự báo. `observation_cutoff`
trống khi chuỗi đánh giá chỉ dùng mưa tái phân tích. Giá trị P99 và tỷ lệ
mưa điền khi đã ghim bộ tham chiếu hợp lệ. Độ ẩm và ID tham chiếu ẩm cần
mẫu ẩm và bằng chứng phù hợp trước lúc bắt đầu đợt. Nếu trạng thái SCS–CN
chưa khởi tạo hoặc thiếu giờ đầu vào, mưa dư có thể trống dù mưa và runoff
đủ. Policy A hiện chỉ gán cờ cho CURRENT 3 giờ có ngưỡng phù hợp.

### Reference, summary và đánh giá streaming (đề xuất)

| Bảng hoặc view | Khóa logic | Thuộc tính chính |
| --- | --- | --- |
| `gold.basin_scs_cn_reference` | Reference set × nhóm basin/mùa × nguồn/biến × cửa sổ × thống kê | P99 mưa, Q33/Q67 độ ẩm, ngưỡng E/R nếu hiệu chỉnh từ dữ liệu. Lưu kỳ tham chiếu, cỡ mẫu, unit, phương pháp và snapshot. |
| `gold.basin_assessment_summary` | Assessment set × basin/version × policy | View mặc định chọn assessment 3 giờ. Policy đa cửa sổ trả mức tổng hợp, window kích hoạt, rank và ID các assessment thành phần. |
| `gold.basin_streaming_assessment` | Basin/version × as-of × target × window × cấu hình × revision | Đề xuất sau hiệu chỉnh. Lưu tín hiệu thử nghiệm, `base_assessment_id`, `monitoring_session_id`, `forecast_set_id`, `forecast_revision_ids`, DQ và `expires_at`. Kết quả dùng để kiểm chứng hoặc hiển thị riêng. |
| `gold.model_evaluation` | Evaluation run × tập mẫu × cấu hình × metric và chiều phân nhóm | Kết quả đối chứng như top-k recall, rank, workload, coverage và lead time khi mốc sự kiện đủ chính xác. Giữ mẫu số, kỳ kiểm tra và phiên bản gán nhãn. |

#### `gold.basin_streaming_assessment` — thiết kế sau hiệu chỉnh

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `streaming_assessment_id` | string ! PK | ID xác định từ basin/version, as-of, target, window, cấu hình, base assessment và tập forecast. |
| `basin_id`, `basin_version`, `configuration_id` | string ! FK, string ! FK, string ! | Basin, phiên bản geometry và bộ cấu hình đánh giá. |
| `as_of_time`, `target_time`, `window_hours` | timestamp !, timestamp !, int ! | Cutoff của đầu vào, cuối cửa sổ dự phóng và độ dài cửa sổ. |
| `base_assessment_id`, `forecast_set_id`, `forecast_revision_ids`, `monitoring_session_id` | string ! FK, string ! FK, list<string> !, string ? FK | Nhánh tính từ assessment chính và dấu vết forecast. Phiên có thể rỗng khi kiểm thử offline trên archive. |
| `rainfall_mm`, `excess_rainfall_mm`, `runoff_mm` | double ?, double ?, double ? | Ba tín hiệu theo cửa sổ. Giữ null nếu thiếu đầu vào hợp lệ. Runoff lấy từ nguồn khí tượng phù hợp. |
| `quality_status`, `reason_codes`, `expires_at`, `pipeline_run_id` | string !, list<string> !, timestamp !, string ! FK | Chất lượng, nguyên nhân thiếu, hạn sử dụng và trace của run. |

### `gold.basin_impact` — `(release_id, target_time, basin_id, basin_version)`; đích

**Vai trò.** Giữ một dòng cho mỗi basin trong phạm vi ở mỗi target. Trạng thái `UNKNOWN` vẫn có dòng và lý do. Phơi nhiễm tiềm năng mô tả phần giao với basin hoặc footprint, còn liên hệ hạ lưu dùng để rà soát.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `release_id`, `target_time`, `basin_id`, `basin_version` | string ! PK/FK, timestamp ! PK, string ! PK/FK, string ! PK/FK | Release đã chọn, target và phiên bản basin. |
| `assessment_id` | string ? FK | Assessment trực tiếp theo policy. Null khi basin thiếu assessment phù hợp. |
| `impact_status` | string ! | `POTENTIAL_EXPOSURE`, `VERIFIED_FOOTPRINT_EXPOSURE`, `REVIEW_DOWNSTREAM`, `NOT_FLAGGED` hoặc `UNKNOWN`. Giữ các căn cứ đồng thời trong `evidence_refs`. |
| `population_estimate`, `population_coverage_ratio` | double ?, double ? | Số người ước tính trong miền tính và độ phủ nguồn dân số trong `[0,1]`. Null khi thiếu căn cứ. |
| `facility_count`, `crossing_count`, `road_length_m` | long ?, long ?, double ? | Đếm ID duy nhất và đo phần chiều dài giao theo phương pháp. `0` đòi hỏi đã kiểm tra đủ nguồn. |
| `facility_ids` | list<string> ? | Danh sách ID cơ sở đã dedup khi công bố chi tiết. API ghép phiên bản theo release. |
| `coverage_summary`, `method_version` | json !, string ! | Phạm vi tính cho từng chỉ số, tình trạng thiếu lớp nguồn và phiên bản quy tắc giao/cộng. |
| `reason_codes`, `evidence_refs` | list<string> !, json ! | Lý do và tham chiếu có kiểu tới assessment, footprint, basin nguồn, quan hệ KG hoặc snapshot tương ứng. |

Ước tính theo toàn basin dùng `silver.population_by_basin`. Khi có footprint
đã xác minh, tính phần giao với footprint và ghi rõ phạm vi trong `coverage_summary`.
Tổng hợp nhiều basin cần dedup đối tượng giao nhiều vùng theo ID. `REVIEW_DOWNSTREAM`
trỏ chuỗi topology và assessment nguồn, mức nguy cơ của basin đích đọc từ assessment
của chính basin đó.

### `gold.road_segment_impact` — `(release_id, target_time, road_edge_id, road_version, direction, vehicle_profile_id)`; đích

**Vai trò.** Lưu thưa theo cạnh, chiều và profile. Ghi dòng có tác động,
báo cáo hiện trường còn hiệu lực hoặc khoảng trống coverage cần báo rõ.
Geometry đọc từ Silver.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `release_id`, `target_time`, `road_edge_id`, `road_version` | string ! PK/FK, timestamp ! PK, string ! PK/FK, string ! PK/FK | Bộ kết quả, mốc hazard và cạnh đúng phiên bản graph. |
| `direction`, `vehicle_profile_id` | string ! PK, string ! PK | `forward`/`reverse` theo hướng geometry gốc, profile xe tương ứng. |
| `field_status` | string ? | Trạng thái từ bằng chứng đã ghép `OPEN`, `RESTRICTED` hoặc `CONFIRMED_CLOSED`. Null khi chưa có báo cáo đủ điều kiện. |
| `hazard_flags` | list<string> ! | Các căn cứ độc lập `AVOID_BY_POLICY`, `POTENTIAL_EXPOSURE`, `UNKNOWN`. Cùng cạnh có thể có nhiều căn cứ. |
| `contributing_basin_ids`, `closure_evidence_ids` | list<string> !, list<string> ! | ID basin theo `basin_version` đã ghim và ID evidence đóng theo snapshot Silver. |
| `coverage_ratio`, `reason_codes`, `evidence_refs` | double ?, list<string> !, json ! | Tỷ lệ chiều dài được đánh giá trong `[0,1]`, lý do và refs tới quan hệ KG, footprint, assessment và cả báo cáo mở/hạn chế nếu có. |
| `valid_from`, `valid_to` | timestamp ?, timestamp ? | Thời hiệu `[valid_from, valid_to)` của trạng thái hiện trường đã chọn. Thời hiệu chi tiết mỗi báo cáo tra từ evidence. |
| `routing_policy_id` | string ! | Policy áp dụng khớp manifest. |

So trạng thái hiện trường với `road_status_time`. Chỉ dùng evidence khả dụng
tại `as_of_time` khi tái hiện vận hành. Báo cáo `OPEN` có thể thay thế lần
đóng trước đó đúng chiều và phiên bản, còn `AVOID_BY_POLICY` vẫn do assessment
và policy quyết định. `HYPOTHETICAL_CLOSED` là dữ liệu giả định của request/kịch
bản. Khi thiếu dòng, chỉ dùng trạng thái nền cho khóa có bằng chứng coverage đầy
đủ trong manifest. Thiếu mapping của bất kỳ đoạn dài dương, hoặc thiếu bằng chứng
xác minh coverage, trả `UNKNOWN` cho chiều tương ứng.

Serving kiểm SHA-256 của coverage và ghim snapshot theo `release_id`. API
phục dựng các trạng thái `EXCLUDED_CONFIRMED_CLOSURE`, `EXCLUDED_RISK`,
`EXCLUDED_UNKNOWN`, `ELIGIBLE` theo thứ tự đó. Cờ `is_stale` thể hiện thời
hạn vận hành của cả release. Trạng thái từng chiều trong release lịch sử
được giữ nguyên.

### `gold.release_settlement_accessibility` — `(release_id, target_time, access_point_id, destination_group, vehicle_profile_id)`; đích

**Vai trò.** Lưu khả năng tiếp cận theo nhóm đích, ví dụ `healthcare` hoặc
`shelter`, so với mạng cơ sở của cùng phiên bản. Tính trên toàn AOI routing
bằng cách tìm đường ngược từ nhiều đích cho mỗi nhóm/profile. Tuyến cụ thể
được tạo khi API nhận yêu cầu.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `release_id`, `target_time` | string ! PK/FK, timestamp ! PK | Release và mốc hazard. |
| `access_point_id`, `destination_group`, `vehicle_profile_id` | string ! PK/FK, string ! PK, string ! PK | Điểm dân cư theo `road_version`, `access_build_version` ghim trong manifest, nhóm đích và profile. |
| `access_status` | string ! | `REACHABLE`, `DETOUR`, `POTENTIAL_LOSS_OF_ACCESS`, `BASELINE_DISCONNECTED` hoặc `UNKNOWN_SCOPE`. |
| `comparison_metric` | string ! | `distance_m` hoặc `travel_time_s` theo policy trong release. |
| `baseline_destination_id`, `candidate_destination_id` | string ? FK, string ? FK | ID điểm nối của đích cơ sở và đích được chọn sau khi xét tác động. |
| `baseline_distance_m`, `candidate_distance_m` | double ?, double ? | Khoảng cách trước/sau. Null khi chưa xác định được tuyến. |
| `baseline_travel_time_s`, `candidate_travel_time_s`, `delta_travel_time_s` | double ?, double ?, double ? | ETA trước/sau và mức thay đổi khi cả hai ETA đủ dữ liệu tốc độ. |
| `coverage_summary`, `reason_codes`, `evidence_refs` | json !, list<string> !, json ! | Phạm vi kiểm chứng, lý do và refs tới đoạn/chiều cùng điểm đi, điểm đến liên quan. |

`POTENTIAL_LOSS_OF_ACCESS` yêu cầu baseline có kết nối và graph đủ coverage
để kết luận kết nối bị gián đoạn trong phạm vi. Dùng `UNKNOWN_SCOPE` nếu điểm
chưa ghép chắc chắn, còn hành lang chưa xác minh hoặc kết nối có thể đi ra ngoài AOI.

`evidence_refs` của ba bảng là danh sách refs có schema version. Mỗi ref có
`kind`, `entity_id`, `role` và version phù hợp. Ref KG ghép ID cạnh hoặc
evidence với `graph_version`. Ref Iceberg ghép ID bản ghi với tên bảng và
snapshot ID. Chuỗi liên hệ hạ lưu giữ basin nguồn và các cạnh theo thứ tự.

### Dữ liệu phục vụ dashboard

FastAPI/Trino đọc manifest trước rồi ghim `release_id`, snapshot và `target_time`
cho bản đồ, chi tiết tác động và định tuyến. API trả cùng `scope_id`, `run_mode`,
`product_view`, `graph_version`, `road_version`, `routing_policy_id` và các mốc
`as_of_time`, `road_status_time`, `published_at`, `freshness_deadline` trong ngữ
cảnh kết quả. Silver cung cấp trực tiếp lớp geometry, topology, thời tiết,
dân số, cơ sở và hồ sơ lũ. Gold cung cấp kết quả đánh giá và tác động đã tính.
Cache ở Serving có thể dựng lại từ release và các phiên bản đã ghim.
[Plan dashboard v2](../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2%20%281%29.md)

Forecast Tomorrow.io tại điểm có đường đọc Live riêng. Spark Structured
Streaming ghi bản `PROVISIONAL` vào Redis có TTL. Bản lưu theo
`provisional_id`, con trỏ mới nhất theo `(scope_id, product, location_id)`.
Payload có `source_id`, `forecast_revision_id`, `object_id`, khoảng hiệu lực,
chuỗi khoảng 1 phút đã qua DQ, `issued_at` nếu có, `retrieved_at`, `generated_at` và
`expires_at`. Airflow audit vào Iceberg theo batch. Release Gold tiếp tục cấp
ngữ cảnh cho nguy cơ, tác động, KG và định tuyến.
[Plan Tomorrow.io](../FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)

| Giao diện đích | Đầu vào và đầu ra |
| --- | --- |
| `GET /api/v1/live/provisional`, `GET /api/v1/live/events` | Đọc forecast Tomorrow.io còn hạn theo scope, product và điểm. SSE `provisional.updated` gửi ID và context sau khi Redis ghi xong. Web dùng chúng để tải lớp forecast hiện hành. |
| `GET /api/v1/impact/releases/latest` | Nhận `scope_id`, `run_mode` và `product_view`. Trả manifest `PUBLISHED` mới nhất đủ điều kiện. Trả `NO_DATA` khi thiếu release, gắn cờ `STALE` khi đã qua hạn độ mới. |
| `GET /api/v1/impact/basins/{basin_id}?release_id=...` | Trả kết quả đánh giá, tác động và tiếp cận liên quan đến basin. Nếu release có nhiều target, client chỉ rõ `target_time`. |
| `GET /api/v1/impact/explain?release_id=...&entity_id=...` | Trả các bước quan hệ KG đã ghim, basin nguồn và căn cứ đường. Với suy giảm tiếp cận, đối chiếu đích trước/sau. Khi thiếu graph version, trả refs đã lưu cùng trạng thái thiếu chi tiết. |
| `POST /api/v1/routes` | Nhận `release_id`, target, điểm đi, điểm đến hoặc nhóm đích, profile, kiểu sơ tán/tham khảo và metric. Trả cạnh/chiều theo thứ tự, khoảng cách, ETA nếu đủ dữ liệu, chi phí có trọng số nếu áp dụng và căn cứ tránh. |

Định tuyến dùng graph có hướng trên **toàn AOI routing**. Basin đang mở chỉ lọc
hiển thị. Luồng sơ tán loại chiều đóng, hạn chế không phù hợp với profile,
vùng cần né và đoạn chưa xác minh. Luồng tham khảo có thể phạt phơi nhiễm
theo policy. Trạng thái `UNVERIFIED_CORRIDOR` báo đường khả dĩ thiếu xác minh,
`UNKNOWN_SCOPE` báo kết nối có thể vượt phạm vi và `NO_ROUTE_IN_SCOPE` báo đã
kiểm đủ phạm vi mà không tìm được tuyến. Release quá hạn có cờ độ mới và
tuyến qua phần dữ liệu hết hiệu lực không được báo đã xác minh.

### Historical Replay — run và slot

Thêm hai bảng Gold để ghim cấu hình và tra kết quả theo timeline. Hồ sơ lũ
lấy từ `silver.observed_flood_event`, `event_basin` và evidence hiện có.
`flood_event_id` định danh sự kiện được báo cáo. `rain_event_id` trong
assessment định danh đợt mưa mà mô hình tách được. Một sự kiện báo cáo có
thể liên quan nhiều đợt mưa hoặc nhiều basin.

DAG hiện công bố `retrospective` với bước 60 phút, dùng tối đa 72 giờ và
nhận release Gold theo từng giờ. Khi bật `fill_missing`, DAG tìm release
tương thích hoặc tính bù bằng Assessment và Impact. Run công bố có trạng
thái `READY`. Giờ chưa có release nhận `NO_DATA`. Nếu đã thử tính mà toàn bộ
basin thiếu ít nhất một tín hiệu CURRENT 3 giờ, lý do là
`INSUFFICIENT_ASSESSMENT_INPUT` và run ghi snapshot Weather dùng để kiểm.
Mưa hồi cứu ưu tiên GSMaP Standard, dùng ERA5-Land cho khoảng thiếu và áp
dụng cùng quy tắc cho dữ liệu khởi tạo đợt. Danh sách Serving yêu cầu
`exposure_context.rainfall_source_policy = gsmap-standard-era5-land-v1`.
Các trạng thái chuẩn bị và chế độ
`operational_as_of` bên dưới thuộc thiết kế mở rộng.
[Runbook Historical Replay](../runbooks/historical-replay.md)

#### `gold.flood_replay_run` — một dòng / `replay_run_id`

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `replay_run_id` | string ! PK | Hash xác định từ event revision, scope, kiểu replay, khoảng thời gian, nhịp slot, config/versions và dấu vết snapshot ghim. |
| `flood_event_id`, `event_revision` | string ! FK, int ! FK | Sự kiện và phiên bản evidence từ Silver. |
| `replay_kind` | string ! | `retrospective` hoặc `operational_as_of`. Assessment tương ứng dùng `run_mode` retrospective hoặc operational replay. |
| `spatial_scope_id`, `configuration_id` | string ! | Phạm vi basin và bộ cấu hình SCS–CN, DQ, ngưỡng/nguồn để tính đánh giá. |
| `timeline_start`, `timeline_end`, `warmup_start` | timestamp ! | Timeline `[start,end)` và mốc đọc dữ liệu chuẩn bị trước khi hiển thị. |
| `slot_step_minutes` | int ! | Nhịp đồng hồ mô phỏng theo cấu hình run và độ phân giải đầu vào. Giá trị này độc lập với `window_hours` và tốc độ Play. |
| `slot_snapshot_id` | long ! | Snapshot Iceberg chứa các slot đã kiểm. API đọc chính snapshot này khi mở lại replay. |
| `input_snapshot_refs`, `exposure_context` | json ! | Table và snapshot refs, version geometry/graph/mapping, kỳ/năm dân số, công trình và nguồn hạ tầng. Ghi rõ lịch sử, dùng dữ liệu hiện có để minh họa, hoặc thiếu. |
| `impact_policy_id`, `routing_policy_id` | string ! | Quy tắc ghép phơi nhiễm và tham số mặc định cho định tuyến đường bộ. |
| `pipeline_run_id`, `status`, `published_at` | string ! FK, string !, timestamp ? | Run Meta, trạng thái `QUEUED`/`RUNNING`/`READY`/`FAILED` và thời điểm publish. |

Retry cùng input tái sử dụng ID, config hoặc snapshot thay đổi tạo run mới.
Publish `READY` sau khi slot, dữ liệu được tham chiếu và bằng chứng Meta đã
được kiểm tra. Run đã publish giữ cấu hình và ánh xạ slot bất biến. Ghim
snapshot theo chính sách retention hoặc giữ artifact tương đương để run
mở lại vẫn truy cập được dữ liệu đúng phiên bản.

#### `gold.flood_replay_slot` — `(replay_run_id, slot_index)`

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `replay_run_id`, `slot_index` | string ! PK/FK, int ! PK | Run và vị trí slot, bắt đầu từ 0. |
| `slot_time` | timestamp ! | Giờ mô phỏng UTC. Bằng `timeline_start + slot_index × slot_step_minutes`. |
| `assessment_set_refs` | json ! | Set Gold đã công bố theo loại đánh giá, target và window. Rỗng khi không có set đủ điều kiện. |
| `release_refs` | json ! | Tham chiếu `release_id`, `product_view` và `target_time` đã chọn cho slot. Danh sách rỗng nếu chưa có release Impact tương ứng. |
| `data_status`, `coverage_summary`, `reason_codes` | string !, json !, list<string> ! | `OK`/`PARTIAL`/`NO_DATA` và tóm tắt lý do thiếu dữ liệu trong slot. |

Mỗi slot trỏ tới `gold.basin_flood_assessment` qua `assessment_set_id`.
Các run có thể dùng lại cùng set phù hợp. Đọc weather từ snapshot Silver
đã ghim và áp cutoff theo chế độ. Trong retrospective, interval mưa và
runoff kết thúc không muộn hơn slot. Operational as-of kiểm tra thêm mốc
khả dụng, thu nhận và công bố của đầu vào. Khi xem forecast, target có thể
sau slot nếu run forecast đã đủ điều kiện tại slot đó.

Replay đọc Impact đã công bố theo `release_refs` và tính tuyến cụ thể từ
cùng release. Operational replay chọn evidence đã có tại cutoff của slot.
Khi slot chưa có release Impact, có thể xem assessment đã ghim và báo tác
động/định tuyến chưa có dữ liệu. Snapshot và graph version của release cần
được giữ theo thời hạn phát lại. [Luồng Replay trên dashboard](../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md#46-historical-replay--chế-độ-phát-lại-trận-lũ)

### Phơi nhiễm và định tuyến đường bộ

Các bảng dưới đây mô tả luồng kịch bản hiện có và các đầu ra tùy chọn.
Luồng Live và Replay theo release dùng ba bảng Impact ở trên. Giữ luồng
kịch bản để đối chiếu, phục vụ các kết quả đã lưu và hỗ trợ giai đoạn chuyển đổi.

Pipeline `gold_road_accessibility` đọc mạng đường, `road_basin`, hồ sơ di
chuyển và các điểm nối đã công bố ở Silver. DAG tạo `road_scenario` và ghi
`road_disruption_scenario`, `settlement_accessibility` khi có các dòng tương
ứng. Mỗi kịch bản ghim phiên bản và snapshot đầu vào để API đọc lại cùng dữ
liệu. Trạng thái đường đến từ bằng chứng Silver hoặc giả lập đóng cạnh/cầu.
Tích hợp tín hiệu lũ qua `road_basin` cần `gold.basin_flood_assessment` đã
công bố và có assessment khung 3 giờ tại thời điểm được chọn.

API của luồng kịch bản so sánh tuyến ngắn nhất và nhanh nhất với baseline,
dùng cùng điểm đi, điểm đến và graph. Tuyến kịch bản loại các
chiều bị đóng và dùng chi phí theo trạng thái đường, tín hiệu nguy cơ nếu
có. Nếu thiếu thời gian để tìm tuyến trong kịch bản, API thử tìm theo
khoảng cách. `NO_ROUTE` nghĩa là có đường baseline nhưng không tìm được
tuyến trong kịch bản. `NO_BASELINE_ROUTE` nghĩa là chưa tìm được đường
baseline. API trả `UNKNOWN_SCOPE` khi không tìm được tuyến nhưng điểm xuất
phát còn nối được tới điểm biên AOI.

#### `gold.basin_exposure_snapshot` — `(basin_id, basin_version, exposure_reference_date, exposure_build_version)`

**Vai trò.** Ảnh chụp phơi nhiễm theo ngày tham chiếu nếu cần phân tích chuyên đề. Luồng Impact dùng Silver và lưu kết quả đã xét hazard trong `gold.basin_impact`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! PK/FK | Basin L12. |
| `basin_version` | string ! PK/FK | Boundary version. |
| `exposure_reference_date` | date ! PK | Ngày tham chiếu exposure. |
| `exposure_build_version` | string ! PK | Phương pháp tính exposure. |
| `available_at` | timestamp ! | Mốc muộn nhất mà toàn bộ nguồn exposure đã khả dụng. |
| `population_total` | double ? | Tổng dân số từ grid được chọn. |
| `population_density` | double ? | Mật độ dân số. |
| `vulnerable_population` | double ? | Chỉ khi có dữ liệu tuổi/yếu thế riêng. |
| `facility_count` | long ? | Số cơ sở trong basin. |
| `road_length_km` | double ? | Tổng đường trong basin. |
| `exposure_score` | double ? | Điểm phơi nhiễm theo method version. |
| `source_snapshot_refs_json` | json ! | Danh sách `(table, snapshot_id)` của input. |
| `pipeline_run_id` | string ! FK | Run tính exposure. |
| `quality_status` | string ! | QA năm/coverage/nguồn dân số. |

#### `gold.road_scenario` — `(scenario_id)`

**Vai trò:** Lưu một kịch bản đã công bố và toàn bộ tham số cần để đọc lại
đúng phiên bản dữ liệu. Hai bảng Gold kết quả và Routing API cùng dùng
`scenario_id`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `scenario_id` | string ! PK | ID xác định từ yêu cầu, các phiên bản được chọn, snapshot và phiên bản thuật toán. |
| `road_version` | string ! | Phiên bản graph Road Silver. |
| `routing_profile_version` | string ! | Phiên bản chi phí di chuyển theo cạnh và chiều. |
| `access_build_version` | string ! | Phiên bản kết quả nối điểm đi và điểm đến vào graph. |
| `vehicle_profile_id` | string ! | Profile phương tiện, hiện mặc định `car`. |
| `assessment_set_id` | string ? FK | Tập đánh giá lũ đã ghim nếu kịch bản dùng tín hiệu nguy cơ. |
| `scenario_mode` | string ! | `scenario`, `live`, `operational_replay` hoặc `retrospective`. |
| `as_of_time` | timestamp ! | Mốc xác định bằng chứng có thể được sử dụng theo chế độ chạy. |
| `valid_time` | timestamp ! | Thời điểm áp dụng kịch bản. Mặc định dùng `as_of_time` nếu không truyền thời điểm đích. |
| `unknown_risk_weight` | double ! | Mức phạt thay thế cho cạnh thiếu thông tin nguy cơ, từ 0 đến 1. |
| `risk_factor` | double ! | Hệ số điều chỉnh mức ảnh hưởng của nguy cơ lên chi phí định tuyến. |
| `input_document_json` | json ! | Yêu cầu chuẩn hóa, bảng và snapshot ID của các đầu vào, phiên bản graph, profile, access, kết quả ghép báo cáo đường và thuật toán khi áp dụng. |

`operational_replay` chỉ dùng các bản graph, profile, access và bằng chứng
đủ điều kiện tại as-of. `retrospective` có thể dùng mạng đường được công bố
sau đó và báo cáo đến muộn có hiệu lực tại thời điểm phân tích.

#### `gold.road_disruption_scenario` — `(scenario_id, road_edge_id, direction)`

**Vai trò:** Lưu trạng thái và chi phí theo chiều cho các cạnh có bằng chứng,
có giả lập hoặc có tín hiệu đánh giá lũ trong kịch bản.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `scenario_id` | string ! PK/FK | Kịch bản trong `gold.road_scenario`. |
| `road_edge_id` | string ! PK/FK | Cạnh được đánh giá, tham chiếu cùng `road_version`. |
| `road_version` | string ! FK | Phiên bản graph của cạnh. |
| `routing_profile_version` | string ! | Phiên bản hồ sơ di chuyển được dùng. |
| `valid_time` | timestamp ! | Thời điểm trạng thái cạnh được áp dụng. |
| `direction` | string ! PK | `forward` hoặc `reverse` theo chiều hình học của cạnh. |
| `assessment_set_id` | string ? FK | Tập đánh giá lũ dùng trong kịch bản, nếu có. |
| `risk_penalty` | double ? | Mức phạt từ tín hiệu đánh giá lũ, từ 0 đến 1. Null biểu thị chưa xác định được mức phạt. |
| `passable` | boolean ? | `false` khi đóng, `true` khi mở đã xác nhận. Để trống khi hạn chế hoặc chưa xác nhận. |
| `passability_state` | string ! | `closed_confirmed`, `closed_hypothetical`, `restricted_confirmed`, `open_confirmed` hoặc `unknown`. |
| `evidence_id` | string ? FK | ID báo cáo Silver đã chọn. Phiên bản ghép và snapshot của báo cáo lấy từ kịch bản. |
| `travel_time_multiplier` | double ! | Hệ số thời gian do trạng thái đường, mặc định 1. |
| `risk_cost_multiplier` | double ! | Hệ số chi phí kết hợp ảnh hưởng trạng thái đường và nguy cơ. |
| `quality_status` | string ! | `warning` khi trạng thái chưa xác nhận hoặc giả lập đóng, `passed` cho các dòng còn lại. |

Cạnh không có dòng riêng được API xử lý như chưa có xác nhận về khả năng đi
qua. Điều kiện cấm đường trong kịch bản còn được kết hợp với quyền đi theo
chiều và phương tiện từ Silver.

#### `gold.settlement_accessibility` — `(scenario_id, access_point_id, destination_group)`

**Vai trò:** So sánh khả năng đi từ một khu dân cư đến từng nhóm đích trước
và trong kịch bản. Hiện Gold theo dõi nhóm `healthcare`, `shelter` và
`evacuation_verified`. Cơ sở trú ẩn chỉ có tag nguồn được đưa vào khi bật
`allow_tagged_shelters`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `scenario_id` | string ! PK/FK | Kịch bản được đánh giá. |
| `access_point_id` | string ! PK/FK | Điểm xuất phát thuộc nhóm khu dân cư trong `silver.road_access_point`. |
| `destination_group` | string ! PK | Nhóm đích cần đánh giá khả năng tiếp cận. |
| `road_version` | string ! FK | Phiên bản graph dùng cho cả hai phép tính. |
| `access_build_version` | string ! FK | Phiên bản ghép điểm để tra điểm đi và các điểm đích. |
| `valid_time` | timestamp ! | Thời điểm so sánh theo kịch bản. |
| `access_status` | string ! | `reachable`, `detour`, `baseline_disconnected`, `isolated_in_scenario` hoặc `unknown`. |
| `baseline_destination_id` | string ? FK | Điểm đích có khoảng cách đường đi ngắn nhất trong baseline. |
| `scenario_destination_id` | string ? FK | Điểm đích có khoảng cách đường đi ngắn nhất trong kịch bản. |
| `baseline_distance_m` | double ? | Khoảng cách ngắn nhất đến nhóm đích theo baseline, đơn vị mét. |
| `scenario_distance_m` | double ? | Khoảng cách ngắn nhất đến nhóm đích khi áp dụng đóng đường, đơn vị mét. |
| `baseline_travel_time_s` | double ? | Thời gian ước tính ngắn nhất đến nhóm đích theo baseline, đơn vị giây. |
| `scenario_travel_time_s` | double ? | Thời gian ước tính ngắn nhất khi xét đóng đường và hệ số thời gian, đơn vị giây. |
| `quality_status` | string ! | `warning` khi khả năng tiếp cận chưa xác định, `passed` cho các kết quả còn lại. |

Điểm đích tối ưu theo thời gian có thể khác điểm đích gần nhất theo khoảng
cách. Gold ghi `isolated_in_scenario` khi có kết nối baseline đã xác định
và kịch bản làm mất đường tới nhóm đích. Điểm chưa nối, nhóm đích còn điểm
chưa phân giải hoặc khả năng đi tiếp ra ngoài AOI có thể khiến kết quả là
`unknown`.

#### `gold.evacuation_route` — `(route_id)`

**Vai trò:** Schema Iceberg dành cho trường hợp cần lưu một tuyến cụ thể để
đối chiếu hoặc sử dụng lại. Hiện Routing API tính tuyến theo yêu cầu từ kịch
bản đã công bố và trả kết quả trực tiếp. DAG Gold hiện công bố ba bảng phía
trên.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `route_id` | string ! PK | ID của tuyến được lưu. |
| `scenario_id` | string ! FK | Kịch bản chứa phiên bản dữ liệu và chi phí đường. |
| `road_version` | string ! | Phiên bản graph dùng để dựng tuyến. |
| `routing_profile_version` | string ! | Phiên bản hồ sơ di chuyển dùng để tính chi phí. |
| `origin_point_id` | string ! FK | Điểm đi trong phiên bản `road_access_point` của kịch bản. |
| `destination_point_id` | string ! FK | Điểm đến trong cùng phiên bản điểm nối. |
| `route_mode` | string ! | Chế độ tính tuyến, như `shortest`, `fastest` hoặc `risk_aware` theo các lựa chọn API hiện hành. |
| `valid_time` | timestamp ! | Thời điểm tuyến áp dụng. |
| `length_m` | double ! | Tổng chiều dài tuyến, đơn vị mét. |
| `travel_time_s` | double ? | Thời gian di chuyển ước tính, đơn vị giây. |
| `cost_value` | double ! | Chi phí tối ưu của tuyến, có thể gồm hệ số phạt nguy cơ. |
| `cost_unit` | string ! | Đơn vị của chi phí, `m` hoặc `s`. |
| `ordered_edge_refs_json` | json ! | Danh sách cạnh có thứ tự, kèm chiều đi và vị trí bắt đầu, kết thúc trên cạnh. |
| `safety_status` | string ! | Trạng thái đánh giá theo kịch bản tại lúc lưu. |

## 5. Knowledge Graph

```mermaid
flowchart LR
  SB["Silver basin, river, road, facility, settlement, event"] --> VER["Neo4j graph_version"]
  VER --> KN["KG_NODE<br/>typed labels"]
  KN --> KE["KG_EDGE<br/>predicate + validity"]
  EV["KG_EVIDENCE<br/>object / event evidence / snapshot"] --> KE
  GA["Assessment Gold và evidence đường Silver"] --> Q["Truy vấn nhiều bước theo version"]
  KE --> Q
  Q --> IMP["Gold impact và khả năng tiếp cận"]
  IMP --> API["Serving đọc cùng release"]
  Q -. "chuỗi bằng chứng" .-> API
```

Neo4j giữ các quan hệ có version giữa basin, sông, cầu/ngầm, đường, bản,
điểm nối, công trình và hồ sơ lũ. Pipeline Impact gọi KG theo lô basin để
tìm đối tượng liên quan và đường dẫn bằng chứng. Gold lưu các chỉ số theo
release. API dùng cùng `graph_version` để giải thích kết quả theo yêu cầu.
Thuật toán định tuyến vẫn đọc mạng có hướng từ Silver và ghép các trạng
thái theo release để xác nhận còn tuyến, phải đi vòng hay mất kết nối.
[Runbook KG Graph Sync](../runbooks/kg_graph_sync.md)

`KG_NODE`, `KG_EDGE` và `KG_EVIDENCE` là contract logic của Neo4j. Các
`*Node` là label có thuộc tính riêng. Mỗi edge có predicate thuộc allowlist
với cặp loại node hợp lệ. Khi nguồn đổi, dựng graph version mới. Graph
`READY` đã dùng cho release được giữ theo chính sách Replay.

### `kg.graph_version` — một manifest của projection / `graph_version`; đích

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `graph_version` | string ! PK | ID xác định từ input snapshot, scope và phiên bản mapping/schema. |
| `scope_id`, `basin_version`, `topology_version`, `river_version` | string ! | Phạm vi và các version thủy văn đã kiểm tra. |
| `road_version`, `routing_aoi_version`, `routing_profile_version`, `access_build_version` | string ! | Phiên bản đường, AOI, profile và điểm nối tương thích với release. |
| `input_snapshot_refs`, `mapping_version` | json !, string ! | Nguồn Silver đã ghim, gồm giao cắt, cơ sở, hồ sơ lũ và ánh xạ không gian. |
| `coverage_summary` | json ! | Số node/cạnh theo loại, mapping thiếu và ràng buộc đã kiểm. |
| `status`, `pipeline_run_id`, `published_at` | string !, string ! FK, timestamp ? | `BUILDING`, `READY` hoặc `FAILED`, run và mốc sẵn sàng khi `READY`. Release chỉ tham chiếu graph `READY`. |

### `kg.node` / `KG_NODE` — `(graph_version, node_id)`

**Vai trò.** Định danh thực thể theo khóa nghiệp vụ và phiên bản nguồn. Business key là `(graph_version, node_type, business_key, business_version)`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `graph_version`, `node_id` | string ! PK/FK, string ! PK | Graph chứa node và ID ổn định từ loại thực thể, business key và version. |
| `node_type` | string ! | Label được kiểm soát. |
| `business_key` | string ! | ID nghiệp vụ nguồn. |
| `business_version` | string ! | Version nguồn/scenario/revision. |
| `display_name` | string ? | Nhãn hiển thị. |
| `properties_json` | json ! | Thuộc tính typed theo label/schema version. |
| `geometry_ref` | string ? | Tham chiếu geometry ở Silver/Gold; không sao chép WKB lớn. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực node. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |
| `source_table` | string ! | Bảng nguồn đầy đủ. |
| `source_snapshot_id` | long ! | Snapshot thuộc `source_table`. |

### `kg.edge` / `KG_EDGE` — `(graph_version, edge_id)`

**Vai trò:** Lưu quan hệ có hướng giữa các thực thể, kèm thời gian hiệu lực và chứng cứ.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `graph_version`, `edge_id` | string ! PK/FK, string ! PK | Graph chứa edge và ID từ hai node, predicate, version, context và thời hiệu. |
| `from_node_id` | string ! FK | Node nguồn trong cùng graph version. |
| `predicate` | string ! | Quan hệ thuộc allowlist, ví dụ `FLOWS_TO`, `INTERSECTS`, `AFFECTS`, `MENTIONS`. |
| `to_node_id` | string ! FK | Node đích trong cùng graph version. |
| `valid_from` | timestamp ! | Bắt đầu hiệu lực quan hệ. |
| `valid_to` | timestamp ? | Kết thúc hiệu lực. |
| `scenario_id` | string ? | Dùng khi import kết quả kịch bản lưu từ luồng cũ. |
| `properties_json` | json ! | Thuộc tính cạnh có schema version. |
| `confidence_score` | double ? | Độ tin cậy, 0–1 khi có mô hình. |
| `evidence_id` | string ! FK | Chứng cứ chính của edge trong cùng graph version. |
| `rule_or_extraction_version` | string ! | Rule/map/extraction version. |
| `edge_status` | string ! | `active` hoặc `retracted`. |

### `kg.evidence` / `KG_EVIDENCE` — `(graph_version, evidence_id)`

**Vai trò:** Gắn quan hệ KG với raw object, bằng chứng sự kiện hoặc Iceberg snapshot
đã dùng. Khi cần trỏ tới đoạn văn bản cụ thể, quan hệ có thể lưu `mention_id`
trong `properties_json` và tra span trong `silver.flood_event_mention`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `graph_version`, `evidence_id` | string ! PK/FK, string ! PK | Graph chứa chứng cứ và ID nguồn gốc ổn định. |
| `evidence_type` | string ! | `raw`, `derived`, `text`. |
| `raw_object_id` | string ? FK | Raw object liên quan. |
| `source_table` | string ? | Bảng Iceberg nguồn. |
| `iceberg_snapshot_id` | long ? | Snapshot của `source_table`; cả hai cùng có hoặc cùng null. |
| `rule_or_extraction_version` | string ! | Rule ánh xạ/trích xuất. |
| `confidence_score` | double ? | Confidence của evidence. |
| `created_at` | timestamp ! | Lúc evidence được ghi. |

### Typed node labels — thuộc tính riêng và cột chung kế thừa

Mỗi label kế thừa `node_id` và các cột chung của `kg.node`. Bảng dưới liệt kê **từng thuộc tính** và bảng nguồn chuẩn; `geometry_ref` là cột chung kế thừa, các field khác là typed properties trong `properties_json`. Dấu `?` ở kiểu cho phép thiếu dữ liệu thật. `business_version` phải ghép đủ mọi version/revision trong nguồn được nêu.

| Label | Thuộc tính | Kiểu | Nguồn / ý nghĩa |
| --- | --- | --- | --- |
| `BasinNode` | `basin_id` | string ! | `silver.dim_basin.basin_id`. |
| `BasinNode` | `basin_version` | string ! | Geometry version. |
| `BasinNode` | `topology_version` | string ! | Version cạnh `silver.basin_edge`. |
| `BasinNode` | `upstream_area_km2` | double ! | Diện tích upstream. |
| `BasinNode` | `geometry_ref` | string ! | Tham chiếu `silver.dim_basin` geometry. |
| `RiverReachNode` | `river_reach_id` | string ! | `silver.dim_river_reach`. |
| `RiverReachNode` | `river_version` | string ! | River network version. |
| `RiverReachNode` | `river_name` | string ? | Tên reach. |
| `RiverReachNode` | `stream_order` | int ? | Bậc mạng sông. |
| `RiverReachNode` | `length_km` | double ! | Chiều dài reach. |
| `RoadEdgeNode` | `road_edge_id` | string ! | `silver.dim_road_edge`. |
| `RoadEdgeNode` | `road_version` | string ! | Road graph version. |
| `RoadEdgeNode` | `osm_way_id` | long ? | Way nguồn. |
| `RoadEdgeNode` | `street_name` | string ? | Tên đường từ OSM. |
| `RoadEdgeNode` | `highway_class` | string ? | Loại đường tĩnh. |
| `CrossingNode` | `crossing_id` | string ! | ID trong `silver.river_crossing` cùng snapshot và phiên bản liên quan. |
| `CrossingNode` | `crossing_type` | string ! | Phân loại cầu/ngầm hoặc chưa xác định. |
| `SettlementNode` | `settlement_id`, `settlement_version` | string !, string ! | Với graph mới, định danh từ `silver.dim_settlement`, kể cả nơi chưa ghép đường. Version KG cũ tiếp tục dùng định danh nguồn đã công bố. |
| `AccessPointNode` | `access_point_id`, `road_version`, `access_build_version` | string !, string !, string ! | Khóa điểm nối đã ghim từ `silver.road_access_point`. |
| `AccessPointNode` | `snap_status`, `edge_fraction` | string !, double ? | Độ tin cậy ghép và vị trí trên cạnh. |
| `FacilityNode` | `facility_id` | string ! | `silver.dim_facility`. |
| `FacilityNode` | `facility_version` | string ! | Version facility. |
| `FacilityNode` | `facility_type` | string ! | Loại cơ sở. |
| `FacilityNode` | `facility_name` | string ? | Tên cơ sở. |
| `FacilityNode` | `capacity` | int ? | Sức chứa theo nguồn. |
| `FacilityNode` | `criticality_level` | int ? | Mức thiết yếu. |
| `PopulationZoneNode` | `zone_id` | string ! | ID vùng exposure; mapping phải được định nghĩa từ grid/basin trước khi tạo node. |
| `PopulationZoneNode` | `zone_version` | string ! | Phiên bản vùng. |
| `PopulationZoneNode` | `reference_year` | int ! | Năm dân số. |
| `PopulationZoneNode` | `population_total` | double ? | Tổng dân số. |
| `PopulationZoneNode` | `vulnerable_population` | double ? | Chỉ từ nguồn nhân khẩu riêng. |
| `PopulationZoneNode` | `geometry_ref` | string ! | Tham chiếu vùng nguồn. |
| `FloodEventNode` | `flood_event_id` | string ! | `silver.observed_flood_event`. |
| `FloodEventNode` | `event_revision` | int ! | Revision nhãn sự kiện. |
| `FloodEventNode` | `event_start` | timestamp ? | Bắt đầu sự kiện. |
| `FloodEventNode` | `event_end` | timestamp ? | Kết thúc sự kiện. |
| `FloodEventNode` | `reported_place` | string ? | Địa danh nguồn. |
| `FloodEventNode` | `confidence_level` | string ! | Độ tin cậy extraction. |
| `AssessmentNode` | `assessment_id` | string ! | `gold.basin_flood_assessment`. |
| `AssessmentNode` | `basin_id` | string ! | Basin được đánh giá. |
| `AssessmentNode` | `basin_version` | string ! | Boundary version. |
| `AssessmentNode` | `assessment_set_id` | string ! | Tập kết quả được công bố cùng cấu hình. |
| `AssessmentNode` | `assessment_type` | string ! | CURRENT hoặc PROJECTED. |
| `AssessmentNode` | `run_mode` | string ! | Chế độ retrospective, operational hoặc operational replay. |
| `AssessmentNode` | `target_time` | timestamp ! | Cuối cửa sổ đánh giá. |
| `AssessmentNode` | `as_of_time` | timestamp ! | Mốc giới hạn thông tin được phép sử dụng. |
| `AssessmentNode` | `window_hours` | int ! | Độ dài cửa sổ. |
| `AssessmentNode` | `priority_level` | string ? | Mức ưu tiên rà soát. |
| `AssessmentNode` | `data_status` | string ! | Trạng thái dữ liệu của assessment. |
| `RoadDisruptionStateNode` | `road_edge_id` | string ! | Cạnh đường gốc. |
| `RoadDisruptionStateNode` | `road_version` | string ! | Road graph version. |
| `RoadDisruptionStateNode` | `scenario_id` | string ! | Kịch bản trạng thái. |
| `RoadDisruptionStateNode` | `valid_time` | timestamp ! | Thời điểm hiệu lực. |
| `RoadDisruptionStateNode` | `passability_status` | string ! | `passable`, `blocked`, `unknown`. |
| `RoadDisruptionStateNode` | `assessment_set_id` | string ! | Tập assessment cung cấp tín hiệu cho kịch bản. |
| `RoadDisruptionStateNode` | `quality_status` | string ! | QA evidence. |

`AssessmentNode` và `RoadDisruptionStateNode` mô tả projection tùy chọn để
tra cứu Gold hoặc kịch bản cũ. Với phát hành theo release, kết quả động và
trạng thái đi đường đọc từ Gold theo `release_id`, `target_time` và chiều cạnh.

### Quan hệ và truy vấn của KG

| Đường dẫn | Dữ liệu và ngữ nghĩa |
| --- | --- |
| `BasinNode —FLOWS_TO→ BasinNode` | `silver.basin_edge` cùng topology version. Duyệt hạ lưu có giới hạn số bước theo policy, giữ basin nguồn và đường dẫn. Kết quả là đối tượng cần rà soát do liên hệ hạ lưu. |
| `RiverReachNode —RIVER_FLOWS_TO→ RiverReachNode` | `silver.river_reach_edge` cùng river version. Lưu hướng nối reach theo topology. |
| `RoadEdgeNode —INTERSECTS→ BasinNode` và `RiverReachNode —INTERSECTS→ BasinNode` | `silver.road_basin` và `silver.river_basin`. Giữ phần giao và evidence theo mapping version. Trả các basin đóng góp khi cạnh giao nhiều basin. |
| `CrossingNode —ON_ROAD→ RoadEdgeNode` và `CrossingNode —CROSSES→ RiverReachNode` | `silver.river_crossing` dùng cạnh và reach đã ghép. Cặp chưa ghép được hiện thành khoảng trống coverage. |
| `FacilityNode —LOCATED_IN→ BasinNode` | `silver.facility_basin`. Phạm vi phơi nhiễm cơ sở được ghép theo basin hoặc footprint trong Gold. |
| `SettlementNode —LOCATED_IN→ BasinNode` | Cặp khóa basin trong `silver.dim_settlement` ở graph mới. Bằng chứng mô tả vị trí điểm đại diện. |
| `SettlementNode hoặc FacilityNode —HAS_ACCESS_POINT→ AccessPointNode —SNAPPED_TO→ RoadEdgeNode` | `silver.road_access_point` cung cấp vị trí nối theo `edge_fraction`. Chỉ dùng quan hệ `SNAPPED_TO` có đủ căn cứ để xác minh tiếp cận. |
| `FloodEventNode —AFFECTS→ BasinNode` hoặc `—EVENT_LOCATION_REF→ BasinNode` | `silver.event_basin`. `AFFECTS` yêu cầu footprint đã xác minh. Điểm ghi nhận và địa danh hành chính dùng `EVENT_LOCATION_REF`. |
| `SourceDocumentNode —MENTIONS→ FloodEventNode` | `silver.event_evidence` và `flood_event_mention` nối tài liệu đúng revision với sự kiện. Evidence giữ ID mention và span để mở lại đoạn nguồn. |

Ví dụ, cầu X ở basin B bị loại theo bằng chứng. KG truy từ assessment của B
sang cầu và đoạn đường qua sông, rồi nối các điểm tiếp cận của bản A với các
trạm y tế liên quan. Kết quả tính đường trên toàn mạng cho biết bản A có thể
chuyển từ trạm Y sang trạm Z hay bị suy giảm tiếp cận vì nhiều cạnh gián đoạn
đồng thời. Giải thích giữ đường dẫn, căn cứ và phiên bản dùng để kết luận.

## 6. Kiểm tra contract trước khi tạo bảng

| Phạm vi | Bất biến cần kiểm tra |
| --- | --- |
| Meta/Raw | `object_id` unique, URI/checksum/size khớp object; retry cùng object không tăng số hàng; run có input/output snapshot refs đúng; fatal QA chặn `published_at`; policy được thực thi ngoài bảng registry. |
| Quarantine | `rejection_id` ổn định qua retry; object rejection có đúng một input identity; row rejection có evidence; không chứa credential hoặc signed URL. |
| Bronze | Khóa grain unique kể cả sau retry/reparse; raw fields/geometry và parser version giữ nguyên provenance; raster bbox/CRS/band khớp header; `window_start < window_end`. |
| Silver | Basin đúng L12, composite FK cùng version, cùng business key không có hai payload khác nhau; graph không cycle ngoài sink hợp lệ, tổng grid weight/coverage trong ngưỡng, unit/scale SoilGrids được chuẩn hóa. |
| Gold | Kiểm mốc khả dụng, thu nhận, công bố theo as-of. Tín hiệu E/R dùng đúng cửa sổ, nguồn và đơn vị. Mọi dòng Impact dùng khóa đúng grain, target thuộc manifest và input cùng version. Một writer chỉ publish sau khi ba snapshot đầu ra đã commit, row count và coverage khớp. |
| Replay | Run `READY` tham chiếu đủ slot và đúng event revision. Các slot thiếu vẫn có trạng thái. Tua lại giữ nguyên assessment set, release và graph đã ghim. |
| Định tuyến đường bộ | Kiểm đường một chiều và quyền đi theo profile trên toàn AOI routing. Cạnh vắng trong bảng lưu thưa phải có bằng chứng coverage theo khóa để dùng trạng thái nền. Bằng chứng đóng đường cần đúng chiều, phiên bản và thời hiệu. |
| Serving | Bản đồ, giải thích và route dùng cùng release. Consumer bỏ qua kết quả chưa có manifest `PUBLISHED`; dữ liệu hết hạn hiển thị trạng thái riêng. Hai tuyến so sánh dùng cùng mạng nền và metric. |
| Knowledge Graph | Node và evidence của edge thuộc cùng `graph_version`, predicate đúng domain/range. Release chỉ ghim graph `READY`. Graph đã publish vẫn truy được cho replay theo retention. |

Các bảng đích là hợp đồng logic trước khi viết DDL. Thuộc tính nguồn chưa
cung cấp giữ null cùng lý do DQ tương ứng.
