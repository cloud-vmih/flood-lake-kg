# Kế hoạch triển khai Silver River Crossings

> **Dành cho người triển khai.** Dùng `executing-plans` hoặc `subagent-driven-development` để làm từng công việc. Checkbox dùng để theo dõi triển khai và nghiệm thu.

**Mục tiêu** — tạo điểm giao đường–sông trong phạm vi thủy văn Sơn La, kèm loại giao cắt và khóa phiên bản để truy lại bằng chứng.

**Kiến trúc** — DAG manual `silver_river_crossings` có bốn task. Airflow chọn và pin đầu vào. Ba Spark application lần lượt tìm giao điểm, chạy DQ và ghi Iceberg. Hai bước tính trung gian lưu Parquet có receipt để retry riêng.

**Công nghệ** — Spark/Sedona, Iceberg/Polaris, Airflow, staging dùng chung và Meta audit.

**Thiết kế và contract** — [Exposure tách domain](../specs/2026-11-08-silver-exposure-split-design.vi.md), [schema River Crossing](../../schema_contract/data.md#silverriver_crossing--một-dòng--crossing_id).

## 1. Điều kiện đầu vào

| Dữ liệu | Cách chọn | Cách dùng |
| --- | --- | --- |
| `silver.dim_road_edge` | Lấy snapshot từ run `silver_road_network` có đủ ba output refs và trạng thái thành công. Lấy `road_version`, `basin_version` trong `metrics_json.build_metadata`. | Geometry đường và bằng chứng `bridge`, `tunnel`, `ford`, `osm_layer`, `osm_way_id`, `source_object_id`. |
| `silver.dim_river_reach` | Chọn snapshot của run River core đã audit đủ output. Nếu audit cũ thiếu `river_version` thì dùng cặp `pipeline_run_id` và `river_version` đã đối chiếu trước trong config. Verify version vẫn hiện hành, có dòng trong snapshot đã pin và thuộc output của run đã chọn. | Geometry reach và khóa `river_reach_id` + `river_version`. |
| `silver.dim_basin` | Đọc input snapshot đã được audit ở run Road, chọn đúng `basin_version` và các basin còn hiệu lực trong snapshot đó. | Giữ điểm giao nằm trong hoặc trên biên AOI. Edge Road giữ nguyên hình học giữa hai nút nên có thể kéo dài ra ngoài AOI. |
| `meta.pipeline_runs`, `meta.table_snapshot_ref` | Đọc ở task plan, lưu bằng chứng vào manifest. | Xác minh trạng thái publish, snapshot và lineage. |

**Trạng thái ngày 27/11/2026.** Trino xác nhận Road v2 đã publish đủ ba bảng với trạng thái `succeeded_with_warning`. River hiện giữ `river-908118d2908038a2` với 43.512 reach. Crossing đã triển khai và chạy preview chỉ đọc bằng các pin dưới đây. Bảng vật lý được tạo khi chạy publish. Môi trường khác resolve lại từ Meta.

| Input | Run hoặc version | Snapshot |
| --- | --- | ---: |
| Road edge | `road-a7fd3ccb85988955ca5f5613`, version `road-c7072645b85978ef72e1`, 130.996 cạnh WGS84 | `4765008147341797099` |
| River reach | `river-39db9e82aab20a1851730a79`, version `river-908118d2908038a2` | `6393888733261792517` |
| Basin | Input của Road, version `basin-0a49319fd6108824` | `3119814785659706056` |

Snapshot từ River core mới hơn còn chứa `river-c9ee204af7df33e8`. Version đó đã bị bỏ khỏi bảng hiện hành. Preview dùng bundle River core đã đối chiếu ở trên và lọc điểm giao cuối cùng theo AOI của Road. Bản Road v2 làm cạnh tăng từ 3.485 lên 130.996, nên lọc reach theo AOI và dùng spatial join ngay trước khi tính giao điểm. Thay `road_version` tạo build signature mới. `osm_node_id` thuộc topology và không phải đầu vào của spatial join này.

Hydraulics, tên sông OSM, DEM, Weather, Static Feature và Flood Events không phải dependency của Crossing bản đầu. Việc cập nhật tên sông hoặc slope của River không tự đổi hình học Crossing. Một River version đã bỏ khỏi bảng hiện hành không đủ điều kiện chọn dù snapshot cũ vẫn còn. Gate preflight báo lỗi cụ thể nếu thiếu snapshot, schema, version hoặc AOI tương thích.

## 2. Quy tắc tạo giao cắt

1. Spark lọc đúng version ở từng snapshot. Lọc theo envelope AOI trước, rồi dùng Sedona spatial join `ST_Intersects` để thu hẹp cặp đường–sông trước khi chạy `ST_Intersection`.
2. Giữ các thành phần điểm từ Point, MultiPoint hoặc GeometryCollection. Giao tuyến chồng dài trong AOI đi DQ/quarantine theo cặp. Với GeometryCollection, các điểm hợp lệ vẫn được xét riêng.
3. Chỉ giữ điểm giao được `ST_Covers` bởi AOI của version Road đã chọn. AOI đang dùng cho preview Road có 179 basin. Giữ WKB điểm ở EPSG:4326, dùng EPSG:32648 khi cần kiểm khoảng cách điểm tới đường và sông. Dùng precision canonical cho ID. Hai điểm dồn vào cùng precision và cách nhau quá tolerance tạo xung đột khóa, chặn publish và lưu bằng chứng DQ.
4. Giữ một dòng cho mỗi cặp edge–reach và vị trí. Hai điểm trên cùng cặp giữ hai dòng. Hai cạnh chung endpoint có thể có hai dòng với hai FK khác nhau. Đếm theo `crossing_id` là đếm quan hệ, nên nhiều dòng có thể cùng mô tả một vị trí cầu trên bản đồ.
5. Tạo `crossing_id` từ road ID + version, river ID + version, `geometry_processing_version` và tọa độ canonical. Đổi phiên bản xử lý khi thay quy tắc vị trí hoặc phân loại. Repartition và đảo thứ tự input phải cho cùng ID.

| Điều kiện trên road edge | `crossing_type` |
| --- | --- |
| `bridge=true`, không có tag dương mâu thuẫn | `bridge` |
| `ford=true`, không có tag dương mâu thuẫn | `ford` |
| Chỉ có giao hình học, có `tunnel=true` hoặc tag mâu thuẫn | `unknown`, kèm warning phù hợp |

`osm_layer` là bằng chứng bổ trợ khi review, không quyết định loại giao cắt. Giữ `deck_height_m = null` cho bản đầu. Loại giao cắt phản ánh tag của đoạn đường nguồn, còn assessment ngập và khả năng đi qua thuộc Gold. Coverage phụ thuộc Road Bronze/Silver hiện có. Basin thiếu road input sẽ thiếu cả Crossing.

## 3. Bốn task Airflow

| Task | Input → Output | Khi retry |
| --- | --- | --- |
| `plan_river_crossings` | Hai bundle đã audit + AOI + config → build signature, version và snapshot pins | Trả `skip` nếu cùng build đã hoàn tất và bằng chứng còn hợp lệ. |
| `detect_crossing_candidates` | Snapshot pins → giao điểm trong AOI và bằng chứng overlap, lưu Parquet | Dùng lại receipt hợp lệ của cùng build. |
| `validate_crossings` | Receipt detect → dòng hợp lệ, dòng quarantine và finding DQ | Chạy lại DQ từ staging đã ghi. Fatal chặn bước ghi bảng nghiệp vụ và vẫn chuyển finding vào bước audit. |
| `publish_crossings` | Receipt DQ → đăng ký schema, commit và Meta | Ghi một batch theo `crossing_id`. Dùng lại receipt publish nếu commit xong và audit còn ngắt. |

DAG để manual, pause khi tạo, `max_active_runs=1`. Ba task submit Spark dùng pool `silver_writer`. XCom chỉ mang identity, URI receipt và counters. Staging checksum và schema phải khớp build trước khi task sau đọc.

Task cần run ID để ghi audit lấy trực tiếp từ `get_current_context()["run_id"]` của Airflow. Truyền giá trị vào runtime dưới tên `orchestrator_run_id`. Giữ `run_id` ngoài chữ ký của callable TaskFlow và chỉ truyền dữ liệu nghiệp vụ giữa các task để tránh xung đột khi Airflow bind context.

## 4. Thứ tự viết file

Các file Python của domain đặt trong `src/flashflood_data/pipelines/silver_crossings/`.

| Bước | File | Trách nhiệm và file gọi |
| --- | --- | --- |
| 1 | `config.py`, `models.py`, `__init__.py` | Định nghĩa config, input bundle và cột đầu ra. `pipeline.py`, `reader.py` và `spark_job.py` import. |
| 2 | `discovery.py`, `pipeline.py`, `staging.py` | Lần lượt chọn bundle từ Meta, tạo build signature, tạo Spark request và kiểm receipt. `runtime.py` gọi khi plan hoặc submit. |
| 3 | `reader.py` | `read_crossing_inputs(spark, plan, catalog)` đọc snapshot pins, lọc version, chuẩn bị road, river và AOI. `spark_job.py` gọi. |
| 4 | `transform.py` | `detect_crossings(roads, rivers, basins, config)` trả ứng viên, overlap và counters. `spark_job.py` gọi ở stage detect. |
| 5 | `quality.py` | `evaluate_crossings` kiểm FK, geometry, phạm vi, key, phân loại và lý do reject theo policy và snapshot đã pin. `spark_job.py` gọi ở stage validate. |
| 6 | `spark_job.py` | `run(request)` dựng Spark session, dispatch detect/validate/publish, lưu staging hoặc output receipt. Gateway gọi thông qua shared Spark CLI. |
| 7 | `runtime.py`, `airflow.py` | `build_crossings_runtime(root=None)` tải config, truy Meta, submit Spark và finalize audit. `airflow.py` nối bốn task và được `airflow/dags/silver_river_crossings.py` import. |
| 8 | `README.md`, `spark/jobs/smoke_silver_crossings.py` | Luồng đọc code, lệnh chạy và smoke trên catalog tạm. |

Tạo `config/pipelines/silver/river_crossings.yaml` và `config/quality/silver_river_crossings.yaml`. Đăng ký schema `silver.river_crossing` trong `storage/iceberg_schemas.py` và dataset trong `config/shared/metadata.yaml`. Tái dùng `shared/spark` cho snapshot, submit, publish, DQ và audit. Phần receipt Parquet của Road là mẫu để dùng chung khi cùng contract, tránh import runtime của Road hoặc River vào Crossing.

## 5. Checklist triển khai và nghiệm thu

### Công việc 1 — Contract và version discovery

- [x] Viết `tests/unit/pipelines/silver_crossings/test_pipeline.py` và `tests/contract/storage/test_silver_crossings_schema.py`. Fixture phải bắt được Road publish dở, River version đã bị bỏ, River enrich chạy sau core, schema thiếu tag, snapshot hết hạn và hai ứng viên version chưa phân giải được.
- [x] Đăng ký schema, config và version discovery. Build signature dùng cả ba snapshot pin, hai version mạng, basin version, config và policy. Chạy `.venv/bin/pytest -q tests/unit/pipelines/silver_crossings tests/contract/storage/test_silver_crossings_schema.py`.

### Công việc 2 — Đọc dữ liệu, spatial join và kiểm DQ

- [x] Tạo fixture trong `tests/integration/silver/test_crossing_transform.py` cho bridge, ford, tunnel, tag mâu thuẫn, geometry-only, hai điểm trên cùng một cặp, shared endpoint, line overlap, điểm trên biên và điểm ngoài AOI. Đảo partition để xác minh ID ổn định.
- [x] Fatal cho input có CRS sai, tổ hợp version không hợp lệ, FK thiếu và key xung đột. Reject geometry lỗi hoặc chỉ chồng tuyến. Warning cho `unknown` và dấu hiệu nhiều reach áp vào một vị trí. Quarantine giữ pinned input và khóa cặp để truy lại.
- [x] Chạy bốn fixture trong image Spark/Sedona. Preview có 5.699.897.952 cặp lý thuyết trước lọc envelope và 587.386.064 cặp lý thuyết sau lọc envelope. Spatial join trả 6.203 cặp thực sự giao nhau. Các số lý thuyết là tích số dòng đầu vào, không phải số cặp Spark materialize.

### Công việc 3 — Staging, publish và audit

- [x] Viết `tests/integration/silver/test_crossings_publish.py` cho retry sau commit và trước audit. Spark smoke kiểm replay, checksum staging, kết quả bị DQ chặn và zero output trên Iceberg tạm.
- [x] Publish idempotent theo `crossing_id`, giữ nguyên bản đã công bố khi replay. Meta ghi DQ, snapshot refs, lineage và versions. Truy vấn bằng road/river version và processing version của run công bố.
- [x] Quy ước zero crossing hợp lệ dùng outcome `no_crossings` trong manifest, số dòng 0 trong audit và không có output snapshot mới. Nếu toàn bộ candidate bị reject, audit là thất bại DQ và giữ bằng chứng quarantine.

### Công việc 4 — DAG, smoke và preview thật

- [x] Thêm `tests/contract/infra/test_silver_crossings_dag.py` để xác nhận Airflow parse/serialize bốn task, mỗi task Spark retry riêng và thứ tự dependency đúng. Dùng `determine_kwargs({"run_id": "manual__crossing_contract_test"})` trên task publish để tái hiện bước bind context từng làm Road lỗi. Kiểm tra runtime nhận đúng `orchestrator_run_id` bằng context giả lập.
- [x] Smoke qua catalog tạm. Replay giữ số dòng và snapshot. Test retry Audit mô phỏng lỗi sau Iceberg commit và đi tiếp từ receipt publish. Smoke fixture ghi 1,59 giây đọc, 7,83 giây spatial join và đếm, 8,02 giây DQ và 3,98 giây ghi Iceberg. Airflow log ghi riêng thời gian chốt Meta audit khi chạy thật.
- [x] Preview chỉ đọc trên Sơn La bằng bundle ở mục 1. Có 6.203 cặp intersect và 7.883 dòng giao trên 161/179 basin, gồm 97 `bridge`, 0 `ford` và 7.786 `unknown`. Có 95 điểm ngoài AOI, 0 overlap và 0 reject. Đã đối chiếu mẫu geometry với đường, sông và tag nguồn. [Kết quả preview](../../../src/flashflood_data/pipelines/silver_crossings/README.md#kết-quả-preview-sơn-la-ngày-27112026).
- [x] V1 đã publish vào lakehouse local ngày 29/11/2026.

## 6. Bổ sung giao điểm có bằng chứng OSM

- [x] Pin `bronze.osm_feature_raw` từ audit của Road. Chỉ đọc way `waterway=river|stream` thuộc cùng object Geofabrik với cạnh đường. Lưu `waterway_osm_id` và `waterway_object_id` để truy nguồn giao điểm chỉ có từ OSM. Những dòng đó để trống `river_reach_id`.
- [x] Chỉ dùng cạnh Road có tag `bridge` hoặc `ford` nhất quán. Cắt điểm giao theo cùng AOI thủy văn. Gộp khi hai ứng viên khớp duy nhất hai chiều trên cùng cạnh và loại trong 15 m. Giữ điểm HydroRIVERS khi gộp và giữ `unknown` cho giao điểm chỉ có bằng chứng hình học.
- [x] Tăng phiên bản xử lý lên `crossing-v2`. Kiểm schema evolve, DQ/FK, trường hợp hai điểm gần nhau và retry không trùng trên Iceberg tạm. Tám fixture Sedona và contract DAG Airflow đều qua kiểm thử.
- [x] Chạy preview chỉ đọc Sơn La. OSM bổ sung 522 `bridge` và 5 `ford` sau khi gộp 36 điểm. V2 có 8.410 dòng, gồm 619 `bridge`, 5 `ford` và 7.786 `unknown`, với 0 reject. Đã đối chiếu mẫu geometry với các way OSM đã pin.
- [x] V2 đã publish 8.410 dòng vào snapshot `6914291308616500562`. `meta.dataset_registry` lưu riêng contract `v1` và `v2`. Retry chỉ chạy `publish_crossings` và dùng lại kết quả validate.
