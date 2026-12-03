# Kế hoạch cập nhật GSMaP và IFS từ Raw đến Silver

> Khi triển khai, dùng skill executing-plans để thực hiện từng task và kiểm tra ở mỗi checkpoint. Các ô bên dưới theo dõi tiến độ triển khai.

**Mục tiêu** — GSMaP NOW cập nhật mưa basin Sơn La ngay khi JAXA có cửa sổ mới mỗi 30 phút. IFS cập nhật dự báo đến hết ngày Việt Nam khi Open-Meteo có cycle mới. Silver chỉ tính các cửa sổ hoặc cycle có đầu vào thay đổi.

**Kiến trúc** — Tái sử dụng loader, Raw MinIO, Bronze Iceberg và Spark/Sedona hiện có. Sau khi Bronze commit và hoàn tất bằng chứng chất lượng, công bố manifest mô tả đúng phần dữ liệu đã thay đổi. Một DAG Silver đọc manifest, xử lý phần thay đổi rồi công bố snapshot đã audit.

**Công nghệ** — Airflow 3, Python, MinIO, Iceberg/Polaris, Spark/Sedona và Trino.

**Căn cứ** — [Workflow Raw → Bronze](../../raw_to_bronze_workflow.md), [runbook repair AOI](../../runbooks/aoi_coverage_repair.md), [kế hoạch Silver weather hiện có](2026-09-30-silver-weather-aggregation.vi.md) và [nhật ký hiệu năng](../../pipeline_performance_optimization_log.md). Phần sau xác định contract vận hành cho đợt sửa này.

## 1. Phạm vi và hành vi vận hành

| Nguồn | Cách chạy | Phần dữ liệu Silver cần cập nhật |
| --- | --- | --- |
| GSMaP NOW | Kiểm tra kỳ mới mỗi 30 phút. Nếu file chưa có, kiểm tra lại trong kỳ đó. Lấy file theo listing thực tế của JAXA. | Một giá trị mưa cho mỗi basin và mỗi cửa sổ 1 giờ vừa về. Hai cửa sổ kết thúc tại phút 00 và 30 lưu riêng. |
| IFS HRES | Phát hiện cycle thực sự khả dụng qua Open-Meteo, giữ nhịp nguồn 4 cycle/ngày. | Các giờ dự báo thuộc ngày vận hành, giữ cycle và biến riêng. |
| GSMaP Standard | Giữ lịch tải và backfill hiện tại. Bronze có dữ liệu mới thì chuyển các cửa sổ tương ứng cho Silver. | Cập nhật mưa Standard theo cửa sổ. NOW và Standard giữ riêng, kể cả khi trùng cửa sổ. |
| ERA5-Land | Tiếp tục workflow hiện tại theo kỳ nguồn và backfill. Có thể dùng cùng manifest cập nhật Silver khi đã nghiệm thu NOW và IFS. | Chỉ cập nhật các giờ bị ảnh hưởng, có thêm dependency giờ kề trước/kề sau khi tính sai phân ERA5. |

- Lưu timestamp bằng UTC. Dùng `Asia/Ho_Chi_Minh` để xác định ngày dự báo IFS và trình bày trên dashboard.
- Phạm vi dữ liệu động là AOI thủy văn Sơn La hiện tại. Dùng bảng grid và trọng số theo đúng version đã đăng ký.
- NOW và IFS tiếp tục lưu Raw 7 ngày, có điều kiện Bronze đã có bằng chứng publish. Standard tiếp tục lưu Raw dài hạn.
- Standard thường công bố sau khoảng 3 ngày và ERA5-Land-T khoảng 5 ngày. Dữ liệu lịch sử tới hôm qua có thể dùng NOW cho mưa, đồng thời giữ IFS dưới nhãn dự báo khi cần hiển thị. Chọn nguồn theo từng cửa sổ và chất lượng thực tế. [JAXA GSMaP Guidelines](https://www.eorc.jaxa.jp/GPM/doc/data_utilization/GSMaP_Guidelines_E.pdf#page=11) · [Copernicus ERA5-Land-T](https://climate.copernicus.eu/c3s-launches-new-era5-land-t-service)
- Mục tiêu pilot là **p95 từ lần đầu thấy file NOW trên nguồn đến Silver đã audit ≤ 10 phút** khi lakehouse hoạt động và nguồn đáp ứng. Đo riêng thời gian phía nguồn, queue, tải, parse, Spark, commit và audit. Gold và dashboard thuộc bước triển khai riêng.

```mermaid
flowchart LR
    NOW["JAXA NOW · file mới"] --> RAW["Raw đã cắt Sơn La"]
    IFS["Open-Meteo · cycle khả dụng"] --> RAW
    HIST["Standard và ERA5 · lịch sử"] --> RAW
    RAW --> B["Bronze raster slice + DQ"]
    B --> M["Manifest cửa sổ thay đổi"]
    M --> S["Silver · tính đúng phạm vi thay đổi"]
    W["Trọng số grid–basin đã có"] --> S
    S --> A["Commit + audit Silver"]
    A --> R["Snapshot và window_end cho bên đọc"]
```

## 2. Bản đồ file

Các đường dẫn viết tương đối từ root repo. Tên hàm mới là giao diện dự kiến giữa các task.

| File hoặc nhóm file | Vai trò |
| --- | --- |
| `config/pipelines/weather/{gsmap_now,ifs}.yaml`, `.env.example` | Cấu hình chế độ live, nhịp kiểm tra, metadata IFS và endpoint NOW mới nhất. Tách lịch vận hành khỏi phạm vi backfill. |
| `src/flashflood_data/pipelines/weather_ingest/live.py` **mới** | Chọn mốc cần tải, lập ngày dự báo IFS và quản lý phạm vi live. Trả kế hoạch đưa vào pipeline Raw → Bronze hiện có. |
| `weather_ingest/providers/{gsmap,ifs_openmeteo}.py` | Giao tiếp JAXA/Open-Meteo. Adapter nhận kế hoạch đã chốt, tải và kiểm tra phản hồi nguồn. |
| `weather_ingest/{models,planner,runtime,airflow}.py` | Schema config/plan, tạo request fingerprint, chạy nhánh `live` qua các task đã có. |
| `weather_ingest/{subset,parsers,landing,bronze}.py`, `src/flashflood_data/catalog/inventory.py` | Giữ quy tắc cắt AOI, ghi Raw, parse raster slice và bằng chứng DQ. Scope tra cứu inventory bằng tập object của batch. |
| `weather_ingest/changes.py` **mới** | Contract `BronzeWeatherChange`, lưu manifest và kiểm tra chứng cứ snapshot. Producer ở `weather_ingest/airflow.py`, consumer ở `silver_weather/incremental.py`. |
| `silver_weather/incremental.py` **mới** | Đọc manifest chưa hoàn tất, pin snapshot, mở rộng đúng phụ thuộc và lập phạm vi đọc/ghi cho Spark. |
| `silver_weather/{airflow,runtime,spark_job,normalize,preference,evidence}.py` | Điều phối snapshot và batch; dùng chung logic chuẩn hóa, tổng hợp, ưu tiên nguồn, DQ, MERGE và audit. |
| `airflow/dags/silver_weather_incremental.py` **mới** | Entrypoint cho DAG Silver incremental. DAG `silver_weather_aggregation` vẫn là lối chạy theo tháng phục vụ backfill, repair và rebuild. |
| `src/flashflood_data/shared/spark/{publish,audit}.py` | Dùng lại publisher và audit hiện có. Thêm phase timing hoặc phạm vi truy vấn ở lớp dùng chung khi bước đo chứng minh cần sửa. |
| `compose.yaml`, README, tài liệu weather và performance log | Cập nhật pool khi cần, mô tả mode mới và lưu kết quả benchmark. |

`weather_ingest/` và `silver_weather/` trong bảng đều nằm dưới `src/flashflood_data/pipelines/`.

## 3. Thứ tự triển khai

### Task 1 — GSMaP NOW phát hiện file mới và đi hết Raw → Bronze

**File** — `.env.example`, `config/pipelines/weather/gsmap_now.yaml`, `weather_ingest/{models,live,runtime,airflow}.py` và `weather_ingest/providers/gsmap.py`.

**Giao diện** — `select_now_windows(available, committed, *, expected_end, limit)` trả các cửa sổ có file nhưng chưa có bằng chứng publish tương ứng. `available` chứa tên file, window và dấu vết provider nếu có. Runtime chuyển window thành `PlannedWeatherObject` dùng cùng grid, fingerprint và cơ chế scope hiện tại.

- [ ] Xác nhận trên listing chỉ đọc rằng endpoint tài khoản có file Gauge NOW cho hai mốc liên tiếp. Ghi lại timestamp và quy tắc tên file, bỏ thông tin đăng nhập. Tài liệu JAXA ghi thư mục binary mới nhất là `/now/latest/`; tên file có cả giờ bắt đầu và kết thúc. [Định dạng Gauge NOW](https://sharaku.eorc.jaxa.jp/GSMaP/document/new/DataFormatDescription_NOW.pdf#page=7)
- [ ] Thêm fixture listing có mốc kết thúc 02:30 UTC và 03:00 UTC, file archive cùng cửa sổ và file sai tên. Chạy `.venv/bin/pytest tests/unit/pipelines/weather_ingest/test_providers.py tests/unit/pipelines/weather_ingest/test_planner.py -q`. Test mới phải tái hiện việc planner hiện còn chờ lag cố định và chưa chọn theo listing.
- [ ] Thêm nhánh `live` cho lịch NOW. Kiểm tra slot vài phút sau phút 00/30, rồi kiểm tra lại cách khoảng 3 phút trong tối đa 15 phút bằng task chờ giải phóng worker. Khi file có, dùng đúng cửa sổ trong tên file; phát hiện qua ngày dựa vào timestamp UTC. Cho phép lấy thêm các file gần đó còn thiếu theo giới hạn mỗi run. Chế độ archive/backfill tiếp tục dùng endpoint và tham số thời gian riêng.
- [ ] Giữ cùng asset identity cho cùng cửa sổ và scope dù lấy từ latest hay archive. Dùng checksum của payload đã cắt AOI để tái sử dụng object. Dấu vết cập nhật trên listing có thể yêu cầu kiểm lại file trong khoảng overlap. Cửa sổ chưa có file ở nguồn vẫn được ghi nhận là chưa hoàn thành. Sự cố mạng hoặc xác thực đi theo nhánh retry/lỗi sẵn có. Checksum đổi tạo revision theo contract hiện tại.
- [ ] Dùng một mốc bắt đầu live rõ ràng khi chuyển đổi. Khi bật lại Docker, xử lý file mới nhất trước và phục hồi các cửa sổ còn thiếu bằng lô giới hạn. Giữ bằng chứng gap để có thể tra lại qua archive.
- [ ] Chạy lại test sau triển khai, thêm contract test `tests/contract/infra/test_dynamic_weather_dags.py`. Nghiệm thu một cửa sổ cũ và một cửa sổ mới đi qua scope Raw, Bronze raster slice và DQ, với `source_product=gauge_now_v8`.

```python
# Fixture mốc UTC, tương ứng 09:30 và 10:00 giờ Việt Nam.
assert new_windows == [
    ("2026-12-02T02:00:00Z", "2026-12-02T03:00:00Z"),
]
assert prior_window_end == "2026-12-02T02:30:00Z"
```

### Task 2 — IFS phát hiện cycle và tải đến hết ngày Việt Nam

**File** — `config/pipelines/weather/ifs.yaml`, `weather_ingest/providers/ifs_openmeteo.py`, `weather_ingest/{live,planner,runtime,subset,parsers}.py`.

**Giao diện** — `plan_ifs_day(cycle_time, target_day)` trả `cycle_time`, `target_day`, `day_start_utc`, `day_end_utc` và `forecast_hours`. Giữ `source_id=ifs_openmeteo` và `source_product=ecmwf_ifs`. Stream `hres_live_day` phân biệt kế hoạch vận hành và stream `hres_single_runs` đang phục vụ backfill.

- [ ] Xác thực metadata của đúng **IFS HRES 9 km**, sau đó probe Single Runs với `models=ecmwf_ifs`, `run=<cycle UTC>`, một điểm Sơn La và vài giờ mưa. Xác nhận trường `last_run_initialisation_time` báo cycle và API trả forecast tại lead dương. Nếu metadata chưa đáng tin ở endpoint đang dùng, probe cycle lân cận trong lịch 00/06/12/18 UTC theo nhịp giới hạn. [Model Updates](https://open-meteo.com/en/docs/model-updates) · [Single Runs API](https://open-meteo.com/en/docs/single-runs-api)
- [ ] Bổ sung fixture cycle chưa có, cycle mới có, lặp lại cùng cycle, qua ngày Việt Nam nhưng cycle chưa đổi, lỗi 429 và runoff toàn null. Chạy `.venv/bin/pytest tests/unit/pipelines/weather_ingest/test_providers.py tests/unit/pipelines/weather_ingest/test_subset.py tests/unit/pipelines/weather_ingest/test_parsers.py -q`.
- [ ] Đặt lịch kiểm tra metadata khoảng 15 phút. Chỉ tải lưới AOI khi có cặp `(cycle_time, target_day)` chưa được publish hoặc có quyết định tải lại revision. Giữ checkpoint retry theo batch tọa độ và pacing hiện hành. Với lỗi đúng nghĩa cycle chưa khả dụng, giữ bản đã publish và kiểm tra lại. Với 429 thì backoff trên lần thử sau.
- [ ] Tính `forecast_hours` từ cycle tới 00:00 ngày kế tiếp, tính cả mẫu ở đầu và cuối nếu API trả từ lead 0. Đọc horizon từ `planned.options` trong `_fetch_points`; hàm hiện đọc giá trị cố định từ stream. Đưa stream, cycle, ngày đích, horizon và scope vào request fingerprint và asset identity. Từ 23:45 giờ Việt Nam, chuẩn bị một gói cho ngày mai bằng cycle mới nhất đã xác nhận. Dashboard chọn gói đó khi đổi ngày, rồi ưu tiên cycle mới hơn khi có. Nếu bỏ lỡ lượt chuẩn bị, poll đầu ngày sẽ lấy bù. Giới hạn live ở 36 mẫu giờ và ghi trạng thái thiếu các giờ chưa phủ khi cycle đã quá cũ.
- [ ] Scope giữ dữ liệu theo ngày đích trước khi upload Raw. Biến tích lũy theo giờ giữ khoảng nằm trong ngày, gồm quan sát có cửa sổ kết thúc đúng 00:00 ngày sau. Biến tức thời dùng khoảng nửa mở `[day_start, day_end)`. Parser đọc và kiểm lại giờ, cycle và cell index. Null runoff giữ nguyên và có tín hiệu chất lượng; kết quả mưa hợp lệ vẫn có thể vào Silver.
- [ ] Nghiệm thu chạy lại cùng cycle/ngày bỏ qua lượt tải lưới, retry được phần tải dở, và chuyển ngày có dự báo chờ sẵn từ cycle trước. Planner chỉ chọn `hres_live_day` ở mode live, còn catchup/backfill cũ chỉ chọn `hres_single_runs` với horizon cũ 360 giờ. Chạy regression để xác nhận hai stream dùng registry chung và cursor độc lập.

```python
# Cycle 07:00 giờ Việt Nam. Mẫu 00:00 ngày sau cách cycle 17 giờ.
assert day_end_utc == "2026-12-02T17:00:00Z"
assert forecast_hours == 18  # lead 0 tới lead 17, xác nhận bằng fixture API

# Đầu ngày mới, cycle 19:00 hôm trước còn dùng được nếu đã khả dụng.
assert next_day_request_key != prior_day_request_key
assert next_day_cycle_time == prior_day_cycle_time
```

### Task 3 — Bronze công bố snapshot và phần dữ liệu vừa đổi

**File** — `weather_ingest/{bronze,changes,airflow}.py`, `src/flashflood_data/catalog/inventory.py`. Test ở `tests/unit/pipelines/weather_ingest/test_bronze.py`, `test_airflow_factory.py` và `test_changes.py` mới.

**Giao diện** — `make_bronze_change(batch_result, accepted_slice_keys)` trả `BronzeWeatherChange` có định danh ổn định. Producer ghi manifest bền vững và gửi Airflow Asset khi có update. Consumer ghi receipt sau khi Silver hoàn tất, dùng cùng định danh để phục hồi khi retry.

```text
BronzeWeatherChange v1
  change_id
  bronze_snapshot_id, bronze_pipeline_run_id
  source_id, source_product, source_grid_version, spatial_scope_id
  object_ids
  groups[{source_cycle_id, valid_time, window_start, window_end, variable, vertical_level}]
  first_seen_at, bronze_committed_at
```

- [ ] Tạo fixture publish một object, batch rỗng, object bị fatal, commit xong rồi task chết trước khi phát event. Chạy `.venv/bin/pytest tests/unit/pipelines/weather_ingest/test_bronze.py tests/unit/pipelines/weather_ingest/test_airflow_factory.py tests/unit/pipelines/weather_ingest/test_changes.py -q` sau khi thêm test.
- [ ] Đổi tra cứu `inventory.available_objects(source_id)` trong fast path sang lọc tập `object_ids` ngay khi scan Iceberg. Tái sử dụng hàm tra cứu theo object ID nếu có. Đánh giá chi phí theo log `inventory_lookup`.
- [ ] Chỉ đóng gói slice key đã được chấp nhận. Ghi manifest sau commit Bronze và bằng chứng DQ/lineage. Dùng `change_id` là hash của snapshot đã ghi và danh sách object/slice key đã sắp thứ tự. Lưu tại `s3://staging/weather/bronze-changes/v1/<emitted_utc_date>/<change_id>.json` ngoài staging của từng run. Payload, pointer và checksum được giữ cho tới khi Silver đã xử lý.
- [ ] Dùng `weather_bronze_updated` đã có. Tách task phát asset khỏi task tổng hợp kết quả để asset task có thể trả `skipped` khi không có manifest. Sự kiện chứa `manifest_uri` và `change_id`. Retry dùng `pipeline_run_id` và snapshot evidence để tìm đúng batch đã ghi, tạo lại manifest bị thiếu và phát lại cùng ID. Nếu Airflow gộp sự kiện, consumer đọc mọi manifest chưa có receipt; lúc khởi động có đối soát manifest còn treo. [Airflow Asset Scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html)
- [ ] Nghiệm thu Bronze DQ fatal làm manifest chưa sẵn sàng. Partial batch chỉ phát slice đã publish và để các object lỗi theo luồng retry/audit hiện có. Một update lớn chia thành manifest theo batch để Silver giới hạn lượng dữ liệu mỗi lượt.

### Task 4 — Silver tính lại đúng cửa sổ và ghi bằng business key

**File** — `silver_weather/{incremental,airflow,runtime,spark_job,normalize,preference,evidence}.py`, `airflow/dags/silver_weather_incremental.py`. Tái sử dụng `aggregate.py`, `weights.py`, `revisions.py` và `quality.py`.

**Giao diện** — `plan_weather_delta(changes, pinned_snapshots)` xác định tập cửa sổ đọc, tập key đầu ra và snapshot dùng để chọn revision. `execute_weather_delta(plan)` trả snapshot Silver, cửa sổ đã publish, phase timings và ID audit.

- [ ] Viết fixture tích hợp có nhiều tháng trong Bronze, trong đó chỉ đổi một cửa sổ NOW. Kiểm tra snapshot Silver sau chạy giữ nguyên các key ngoài phạm vi. Thêm fixture NOW đến muộn, Standard đến sau, IFS có hai cycle trùng valid time, ERA5 đầu tháng và retry sau commit. Các test nằm ở `tests/unit/pipelines/silver_weather/test_incremental.py` mới và `tests/integration/silver/test_weather_aggregation_pipeline.py`.
- [ ] Đọc các manifest chưa hoàn tất, gộp những group trùng và pin Bronze, Meta source objects, grid, basin và snapshot trọng số đúng version. Chọn snapshot Bronze chứa toàn bộ thay đổi đã gom và kiểm tra các snapshot nguồn còn thuộc lịch sử hiện hành. Khi một cửa sổ có nhiều revision, đọc đủ ứng viên của đúng logical group để dùng bộ chọn revision hiện có. Lưu snapshot đã pin theo lượt xử lý để retry dùng cùng plan và build key.
- [ ] Đẩy predicate tại lúc Spark đọc Bronze theo nguồn/product/cycle và `valid_time`, sau đó xác nhận exact keys. Với NOW, Silver giữ cả cửa sổ lệch 30 phút và cửa sổ tròn giờ. Với Standard, xét lại mưa ERA5 fallback **chỉ khi cùng cửa sổ và basin**. Với IFS, tính đúng những giờ nằm trong payload của cycle vừa về, giữ cycle khác. Nếu live và backfill cung cấp cùng cycle/giờ/biến/grid, chọn một revision active qua policy hiện có, giữ provenance các phiên bản. Với ERA5, đọc thêm predecessor và tính lại giờ successor khi nó dùng giá trị thay đổi, kể cả giờ đầu tháng cần đọc file tháng trước.
- [ ] Lấy trọng số grid–basin đã có cho tổ hợp version tương ứng. Nếu có lưới hoặc basin version mới, tạo phần trọng số thiếu bằng path hiện tại rồi xử lý batch đó. Lượt NOW thông thường đi thẳng vào chuẩn hóa `mm/h → mm`, tổng hợp theo diện tích giao và DQ.
- [ ] Giới hạn change detection và `MERGE` theo phạm vi `valid_time` của batch và business key. Chỉ cập nhật các key bị ảnh hưởng. Giữ policy revision hiện hành và bằng chứng chọn revision. Các observation cùng window của NOW và Standard vẫn giữ riêng; chính sách fallback không áp dụng cho IFS hay soil/runoff.
- [ ] Ghi manifest Silver và audit theo một batch, rồi đánh dấu các `change_id` đã hoàn tất. Khi retry sau commit, phục hồi từ manifest/transaction evidence và chạy audit còn thiếu. Dữ liệu đã audit cung cấp snapshot và mốc `window_end` để dashboard đọc, hoặc để Gold nhận sự kiện trong đợt sau.
- [ ] Chạy `.venv/bin/pytest tests/unit/pipelines/silver_weather tests/integration/silver/test_weather_aggregation_pipeline.py tests/contract/infra/test_silver_weather_dag.py -q`. Nghiệm thu đường chạy incremental không gọi `_weather_months`, còn các mode normal và repair hiện tại giữ kết quả đã kiểm thử.

```text
NOW window_end 10:30  → output target 10:30
Standard window_end 10:00  → cùng window 09:00–10:00, kiểm fallback mưa ERA5
IFS cycle 07:00, target_day 02/12  → các giờ trong payload ngày 02/12 của cycle 07:00
ERA5 accumulation t thay đổi  → tính lại lượng giờ tại t và t+1 khi cùng accumulator
```

### Task 5 — Giảm thời gian chờ ghi và đo độ trễ

**File** — `weather_ingest/airflow.py`, `silver_weather/{airflow,runtime,spark_job}.py`, `shared/spark/audit.py`, cấu hình pool trong `compose.yaml` nếu cần cập nhật. Ghi số đo vào `docs/pipeline_performance_optimization_log.md`.

- [ ] Giữ tuần tự khi ghi cùng bảng Iceberg. Tách task Silver backfill đang giữ `silver_writer` cho nhiều tháng thành batch độc lập, nhả lượt ghi sau từng batch và tổng hợp audit ở cuối. Tăng ưu tiên queue cho NOW/IFS. Ưu tiên có hiệu lực ở lượt chọn task tiếp theo, nên phải đo trong lúc backfill đang chạy.
- [ ] Đo riêng `provider_first_seen_at`, `fetch_started_at`, `raw_committed_at`, `bronze_committed_at`, `silver_queued_at`, `spark_started_at`, `silver_committed_at`, `silver_audit_completed_at`. Log monotonic cho phase scan/normalize/aggregate/DQ/MERGE/audit. Báo cả số object, số cửa sổ, số basin và snapshot ID.
- [ ] Smoke dữ liệu đã lưu trước, rồi mới chạy thử nguồn thật theo hướng dẫn vận hành. Kiểm tra no-op skip, restart khi có event trong queue, duplicate event, retry giữa commit và audit, source chậm, hết hạn Raw và re-run một cửa sổ cũ.
- [ ] Nếu runtime/Spark startup chiếm phần lớn, thử làm ấm phiên Spark trong cửa sổ vận hành và đo A/B cùng dữ liệu. Nếu Iceberg/audit chiếm phần lớn, ưu tiên thu hẹp truy vấn, gom append audit thành batch và đo lại. Giữ đủ bằng chứng DQ, snapshot và lineage ở các mốc công bố.
- [ ] Đo ít nhất 24 cửa sổ NOW liên tiếp trong pilot, ghi p50/p95 và số lượt chạy khi có backfill. Chạy test contract cho cả DAG cũ và mới, đọc mẫu bằng Trino, xác nhận cửa sổ 1 giờ trượt 30 phút, timezone ngày IFS, DQ và việc rerun không sinh trùng.

## 4. Chuyển đổi và nghiệm thu

1. Đưa contract manifest và consumer Silver vào trước, giữ lịch live ở trạng thái chưa kích hoạt. Replay fixture từ Raw có sẵn và xác nhận Silver chạm đúng cửa sổ.
2. Bật thử GSMaP NOW với một cửa sổ. Kiểm tra lần poll sau bỏ qua cùng file, file mới lên đúng mốc, và file đến muộn được bổ sung.
3. Bật thử IFS với một cycle, rồi thử chuyển ngày. Kiểm tra có dự báo đến hết ngày, khóa cycle không trùng, và dữ liệu null giữ đúng trạng thái.
4. Chạy thử một batch Standard trong lúc NOW đang cập nhật. Xác nhận thời gian queue, quy tắc mưa fallback cùng cửa sổ và hành vi watermark/backfill hiện tại. Từng nguồn có thể kích hoạt riêng.
5. Khi ổn định, ghi lệnh kiểm tra, cách xem log, cách phát lại manifest và cách quay về lịch cũ trong README và tài liệu pipeline. Khi cần quay về chế độ cũ, pause lịch mới, giữ manifest và dùng lại DAG theo tháng với snapshot đã có.

**Điều kiện bàn giao** — Một file NOW hoặc một cycle IFS đã có trên nguồn tự chạy đến Silver với cửa sổ, revision, snapshot và audit xác minh được. Lượt live chỉ đọc và ghi phần cửa sổ bị ảnh hưởng. Kết quả p50/p95 từ máy chạy thực tế được ghi cùng số batch và điều kiện tải.

## Checkpoint triển khai

- Mã luồng live NOW/IFS, manifest Bronze, Silver incremental và DAG backfill chia tháng đã có. Lịch ingest live vẫn dùng cấu hình opt-in. DAG Silver chạy theo tháng cũ tiếp tục phục vụ các run đang dở.
- Đã kiểm contract IFS ở biên ngày và phản hồi thiếu giờ, lượt retry qua receipt, cursor NOW có cửa sổ thiếu, và Spark/Iceberg với warehouse tạm. Airflow 3.3.1 serialize được DAG source và Silver.
- Pilot qua tài khoản JAXA và phép đo p50/p95 còn chờ chạy dữ liệu thật. Xem [cách chạy thử](../../raw_to_bronze_workflow.md#weather-live) và [nhật ký kiểm chứng](../../pipeline_performance_optimization_log.md#silver_weather_incremental--cập-nhật-02122026).
