# Kế hoạch lập lịch gom manifest và Parquet của Iceberg

**Mục tiêu** là giảm thời gian lập kế hoạch truy vấn và mở nhiều file nhỏ khi Airflow, Spark và Trino đọc weather và Meta. Dùng một DAG bảo trì kiểm tra theo lịch và chỉ viết lại bảng hoặc nhóm file đạt ngưỡng.

**Kiến trúc** dùng lại Spark 4.1.3, Iceberg 1.11, Polaris và MinIO. Trino đo metadata từ snapshot hiện hành. Spark chạy procedure Iceberg và lưu biên nhận bảo trì vào `staging` để lần sau biết đã làm tới đâu. Khi triển khai, theo dõi bằng các checkbox trong tài liệu này.

**Căn cứ** gồm phép đo bên dưới, log tối ưu ngày 14/12 và contract metadata của dự án. [Log tối ưu](../../pipeline_performance_optimization_log.md) · [Contract các tầng](../../schema_contract/data.md).

## Phạm vi và số đo hiện tại

Đếm `$manifests` và `$files` bằng Trino ngày 16/12/2026. Bảng đếm theo file sống của snapshot hiện hành. Các dòng dưới đây có 0 delete file ở thời điểm đo.

| Bảng | Manifest Iceberg | File dữ liệu | File dưới 512 KiB | Dung lượng file dữ liệu |
| --- | ---: | ---: | ---: | ---: |
| `meta.source_objects` | 86 | 2.007 | 2.007 | 44,3 MiB |
| `meta.object_lifecycle` | 29 | 111 | 111 | 2,9 MiB |
| `meta.pipeline_runs` | 27 | 233 | 233 | 2,2 MiB |
| `meta.quality_results` | 29 | 1.752 | 1.752 | 18,2 MiB |
| `bronze.weather_raster_slice` | 2 | 1.230 | 1.081 | 569 MiB |
| `silver.basin_weather_value` | 76 | 614 | 128 | 6.343,5 MiB |

- **Manifest Iceberg** là danh sách file trong metadata của bảng. Dùng `rewrite_manifests` để giảm khối lượng lập plan. Repo đã có script `spark/jobs/optimize_weather_manifests.py` và cấu hình tự gộp `commit.manifest-merge.enabled` ở nhóm bảng weather và Meta. Lượt chạy ngày 14/12 từng giảm `meta.source_objects` từ 1.725 manifest xuống 2. [Iceberg 1.11 — Rewrite manifests](https://iceberg.apache.org/docs/1.11.0/spark-procedures/#rewrite_manifests).
- **Parquet của Iceberg** là dữ liệu bảng. Dùng `rewrite_data_files` để gom nhiều file nhỏ và công bố snapshot vật lý mới. Lần bảo trì trước đã chạy được cho `meta.object_lifecycle` và `meta.pipeline_runs`. Duy trì toàn bộ snapshot cũ phục vụ audit, replay và chiến dịch hiệu chỉnh. Dung lượng lưu trữ có thể tăng trong thời gian cả file cũ lẫn mới còn được tham chiếu. [Iceberg 1.11 — Rewrite data files](https://iceberg.apache.org/docs/1.11.0/spark-procedures/#rewrite_data_files).
- **Manifest JSON của pipeline** như receipt Raw, URI change manifest cho Silver incremental, model release và kết quả audit giữ nguyên ID, đường dẫn và checksum. **Parquet của backfill offline** dùng từng phần trong `.parts` để phục hồi giữa lô. Job offline đã tự gom thành một Parquet và một JSON khi lô hoàn tất, rồi dọn `.parts`. [Cách resume backfill offline](../../calibration/live-source-readiness.md#tiếp-tục-backfill-cả-ba-mùa-20222024).

## Lịch và ngưỡng khởi đầu

Đề xuất DAG `iceberg_weather_maintenance` chạy vào **phút 35 mỗi giờ**, `catchup=False`, `max_active_runs=1`. Trước khi đọc danh sách file, kiểm tra biên nhận gần nhất của từng bảng và từng thao tác. Nhờ vậy Docker có thể tắt qua đêm và lần chạy hợp lệ tiếp theo sẽ xét việc còn đến hạn. Lịch chỉ dùng để kiểm tra cơ hội chạy, với giới hạn riêng bên dưới.

| Thao tác | Tần suất xét đủ điều kiện | Ngưỡng và mức ưu tiên |
| --- | --- | --- |
| Gom manifest Iceberg | Tối đa một lần mỗi bảng trong 24 giờ | Từ **128 manifest**. Danh sách 8 bảng đang dùng trong `WEATHER_MANIFEST_TABLES`. Gom sau Parquet nếu cả hai loại cùng đến hạn và còn ngân sách chạy. |
| Gom Parquet của Meta | Mỗi bảng tối đa một lần trong 24 giờ | Từ **128 file ứng viên dưới 512 KiB**. Bắt đầu với `meta.pipeline_runs` và `meta.object_lifecycle` theo cách sắp xếp hiện tại. Thử thêm `meta.quality_results` và `meta.source_objects` sau khi đối chiếu dữ liệu, tốc độ truy vấn và chi phí upsert. |
| Gom Parquet của Bronze weather | Xét mỗi 7 ngày sau pilot | Từ **256 file ứng viên dưới 8 MiB** tại phạm vi được chọn. Mỗi lượt thử một nhóm giới hạn theo nguồn và tháng cũ, có mục tiêu ban đầu **64 MiB/file**. |
| Silver weather | Đo metadata, pilot thủ công sau cùng | Đo truy vấn theo basin và cửa sổ. Thử một nhóm nguồn/tháng cũ khi file nhỏ khiến số file đọc hoặc p95 vượt baseline. Hiện bảng khoảng 6,2 GiB, nên thử nhóm nhỏ trước khi bật lịch. |

- Lần rollout đầu triển khai chế độ `inspect`. Trigger thủ công mặc định `{"mode":"inspect"}`. Chuyển cấu hình áp dụng tự động sau khi pilot đã qua. Trigger `{"mode":"apply","tables":["meta.pipeline_runs"]}` chỉ xét bảng được phép và vẫn áp dụng giới hạn tài nguyên.
- Mỗi lượt áp dụng thử **một bảng**, tối đa **5 phút** cho job Spark. Nếu còn việc, lần xét giờ kế tiếp chọn lại phần chưa làm. Nếu có writer đang ghi bảng đích, backfill offline đang giữ khóa, hoặc hạ tầng đang thiếu RAM, ghi `deferred` và xét lại vào lượt sau. Phiên bản đầu dùng ngưỡng cục bộ **2 GiB RAM khả dụng trước khi submit** và cập nhật sau pilot. Lượt chỉ đo metadata vẫn được phép chạy.
- Dùng pool `weather_maintenance` 1 slot cho bảo trì. Bronze có bước áp dụng dùng `weather_bronze_writer`, Silver dùng `silver_writer` khi pilot bảng Silver được bật. Cho các task apply mức ưu tiên thấp hơn Live. Pool bảo trì chỉ giới hạn các lượt bảo trì với nhau. Các writer từ job Spark khác, CLI hoặc DAG Meta vẫn có thể ghi cạnh tranh, nên mỗi lần apply kiểm tra snapshot lần nữa và dựa vào xác thực commit của Iceberg.
- Ghi lý do riêng cho `below_threshold`, `not_due`, `writer_busy`, `offline_backfill_active`, `low_memory` và `snapshot_changed`. Giữ hai mốc riêng `last_evaluated_at` và `last_applied_at`. Lượt tự động kiểm tra đủ metadata và kết luận `below_threshold` được ghi vào `last_evaluated_at`, tránh quét lại bảng mỗi giờ. Lượt defer vì tải cao hoặc writer bận có thể kiểm lại vào giờ kế tiếp. Chỉ cập nhật `last_applied_at` sau khi xác nhận commit và lưu biên nhận. Sau timeout, đọc lại snapshot và biên nhận trước khi submit. Khi commit xung đột, giữ snapshot hiện hành và lập kế hoạch mới để bảo toàn commit ingest đã công bố.

## Các file triển khai

| File | Vai trò |
| --- | --- |
| `config/maintenance/weather_iceberg.yaml` | Danh sách cho phép, ngưỡng, thời gian giữa các lượt và giới hạn riêng theo bảng. |
| `src/flashflood_data/pipelines/weather_maintenance/planning.py` | Quyết định thao tác từ metadata, trạng thái writer và biên nhận. Tách hàm quyết định khỏi I/O để test được. |
| `src/flashflood_data/pipelines/weather_maintenance/runtime.py` | Đọc số liệu Iceberg, kiểm tra điều kiện vận hành, gọi Spark và lưu biên nhận. |
| `src/flashflood_data/pipelines/weather_maintenance/spark_job.py` | Entry point `run(request)` cho Spark gateway. Dùng chung logic đang có trong script Spark. |
| `spark/jobs/optimize_weather_manifests.py` | Giữ cách gọi CLI hiện tại. Tách phần chọn và thực thi procedure thành logic dùng chung cho CLI và DAG. |
| `airflow/dags/iceberg_weather_maintenance.py` | Khai báo lịch và các task `inspect_tables`, `select_candidate`, `compact_table`, `verify_and_record`. |
| `compose.yaml`, `src/flashflood_data/shared/spark/submit.py`, `spark/jobs/submit_gateway.py` | Tái sử dụng image và giao thức Spark ở một gateway nội bộ dành riêng cho bảo trì. Cho phép `local[1]` qua cấu hình riêng đã kiểm tra để bảo trì dùng CPU/RAM riêng khỏi hàng chờ submit của Silver và Gold. |
| `tests/unit/pipelines/weather_maintenance/test_planning.py`, `tests/unit/pipelines/weather_maintenance/test_runtime.py` | Kiểm tra ngưỡng, chọn bảng, skip, timeout, conflict, chạy lại, bảo toàn snapshot và phân biệt receipt weather. |
| `docs/runbooks/iceberg_weather_maintenance.md` | Lệnh kiểm tra và chạy thử, hướng dẫn đọc biên nhận, dừng lịch và xử lý xung đột. |

## Các bước triển khai

### 1. Lập baseline và bật chế độ chỉ đọc

- [ ] Viết fixture cho planner gồm 127 và 128 manifest, 127 và 128 file nhỏ, một bảng đang ghi, một bảng đã bảo trì trong 24 giờ và một lượt có cả hai loại công việc. Kỳ vọng chỉ chọn đúng bảng/tác vụ được phép, tối đa một ứng viên apply.
- [ ] Đọc metadata hiện hành, lấy `snapshot_id`, `content`, `file_size_in_bytes`, số file và tổng byte. Dùng allowlist để tạo câu SQL tên bảng. Không list bucket MinIO. Khi chưa đến hạn, trả `not_due` trước khi đọc metadata.
- [ ] Dùng các query cố định để so p50, p95 và số file đọc. Chọn inventory theo `source_id`/`source_product`, đọc lifecycle theo danh sách `object_id`, và đọc Bronze/Silver theo nguồn và cửa sổ cụ thể. Chạy cùng bộ tham số trên snapshot trước và sau bảo trì, lấy cả lượt đầu lẫn lượt lặp.

Ví dụ đo metadata riêng một bảng:

```sql
SELECT count_if(content = 0) AS data_files,
       count_if(content = 0 AND file_size_in_bytes < 524288) AS small_files,
       count_if(content <> 0) AS delete_files
FROM lakehouse.meta."pipeline_runs$files";

SELECT count(*) AS manifests FROM lakehouse.meta."pipeline_runs$manifests";
```

### 2. Tách thực thi Spark và chạy pilot cho Meta

- [ ] Dùng chung hai procedure hiện tại. Thêm ranh giới theo thời gian và giới hạn bằng `min-input-files=5`, `max-files-to-rewrite=256`, `max-concurrent-file-group-rewrites=1`, `use-starting-sequence-number=true` và `partial-progress.enabled=false`. Với hai bảng Meta theo khóa, giữ đích **1 MiB/file** trong lượt đầu để đo lại tốc độ cập nhật theo khóa. Chỉ tăng nếu thử nghiệm cho thấy update và MERGE vẫn nhanh.
- [ ] Chạy trên bảng fixture; sau đó chạy thử một lần cho `meta.pipeline_runs`, rồi mới mở phạm vi `meta.quality_results` và `meta.source_objects`. Dùng `checked_at` và `retrieved_at` sau khi kiểm kiểu schema, để giới hạn vùng dữ liệu cũ của hai bảng mở rộng. Cutoff bắt đầu **48 giờ**. Điều kiện `where` của Iceberg chọn file có thể giao phạm vi, vì vậy kiểm bounds của ứng viên và defer vùng nếu file còn lẫn dữ liệu nóng. Giới hạn số file theo metadata và giới hạn Spark đều phải có.
- [ ] Với Bronze, chọn thử một nguồn và một tháng đã ổn định, ngoài 48 giờ gần đây. `SHOW CREATE TABLE` hiện cho thấy Bronze/Silver weather chưa khai báo partition, nên không xem một predicate theo tháng là bảo đảm chỉ viết lại trọn một partition. Đo mức bỏ qua file theo bounds trước khi nới phạm vi. Xét sắp xếp theo nguồn và thời gian nếu benchmark xác nhận tăng khả năng đọc chọn lọc. Để dự án partition evolution/đổi schema thành việc riêng.

Ví dụ procedure trong fixture Spark chứa các file nhỏ đã ổn định:

```sql
CALL flood_lakehouse.system.rewrite_data_files(
  table => 'smoke_weather_maintenance.pipeline_runs',
  strategy => 'sort',
  sort_order => 'pipeline_run_id ASC',
  options => map('target-file-size-bytes', '1048576',
                 'min-input-files', '5',
                 'max-files-to-rewrite', '256',
                 'max-concurrent-file-group-rewrites', '1',
                 'partial-progress.enabled', 'false',
                 'use-starting-sequence-number', 'true')
);
```

### 3. Nghiệm thu cùng ingest, Silver incremental và Historical Replay

- [ ] Trên fixture, đối chiếu `EXCEPT ALL` cả hai chiều giữa snapshot cha của commit bảo trì và snapshot bảo trì. Kiểm thêm số dòng, số khóa, bản ghi null và tập revision. Trên bảng thật, kiểm các cửa sổ và các khóa mẫu cố định, audit và snapshot history. Trường hợp chỉ gom manifest phải giữ nguyên tập data file path.
- [ ] Ghim một snapshot trước bảo trì và đọc lại từ Historical Replay, Gold release và campaign Parquet offline. Phát lại một manifest Bronze đã xử lý, xác nhận Silver incremental báo skip và không ghi thêm dòng. Xử lý một manifest đến muộn mới, xác nhận chạy đúng cửa sổ. Maintenance có thể tạo snapshot `replace`; giữ nó ngoài các sự kiện publish business và các mốc hiệu lực của Gold. Với truy vấn đang bắt buộc ghim snapshot cũ, tốc độ có thể chỉ cải thiện sau lần publish dữ liệu kế tiếp.
- [ ] Kiểm tra cạnh tranh với ingest. Nếu có một commit dữ liệu giữa lần lập kế hoạch và lúc bảo trì, verify hoặc replan theo snapshot mới, giữ commit dữ liệu đã có. Thử mất kết nối sau commit và chạy lại, chứng minh số dòng giữ nguyên và lần kế tiếp bỏ qua thao tác đã xong nếu ứng viên không còn dưới ngưỡng.
- [ ] Trong ít nhất ba lượt pilot, yêu cầu số file sống của phạm vi giảm ít nhất **50%** khi có đủ file nhỏ, các truy vấn mẫu giảm thời gian planning hoặc số lần mở file, p95 ingest Live không tăng quá **10%** so với baseline cùng khung tải, và p95 upsert theo khóa của Meta không tăng. Nếu thao tác Parquet có kết quả đọc tốt nhưng ghi Meta chậm, giữ lịch manifest và giảm kích thước đích hoặc giới hạn nhóm file trước khi thử lại. Đây là mục tiêu nghiệm thu cần đo.
- [ ] Theo dõi `added-data-files`, `added-records` và số commit theo DAG. Nếu một bảng lại vượt ngưỡng ngay sau hai lượt bảo trì, kiểm batch commit ở nguồn phát sinh file. Đo thử batch lớn hơn trên backfill và gom ghi audit có cùng phạm vi; nghiệm thu số file trên mỗi 1.000 dòng cùng thời gian ghi và peak RAM. Giữ nhịp công bố Live hiện tại để dashboard tiếp tục nhận cửa sổ mới ngay khi sẵn sàng.

### 4. Lập lịch có thể vận hành lại

- [ ] Đặt `inspect` mặc định và dùng HTTP nội bộ của gateway bảo trì. Cấu hình gateway `local[1]`, driver 640 MiB ở pilot và giới hạn container 1.536 MiB. Ghi báo cáo JSON vào `s3://staging/maintenance/weather_iceberg/<run_id>/<table>.json` theo đường dẫn bucket cấu hình. Biên nhận ghi `operation`, `snapshot_before`, `snapshot_after`, số file/byte trước và sau, thời gian chạy, trạng thái và lý do. Dùng con trỏ riêng theo bảng/thao tác cho lần kiểm tra sau. Trigger `inspect` thủ công ghi báo cáo riêng, giữ nguyên các mốc của lịch apply.
- [ ] Khi Docker bật lại, kiểm `catchup=False` và trạng thái biên nhận. Lượt theo lịch kế tiếp chỉ xét bảng đến hạn. Chạy thử hai lượt liên tiếp để xác nhận lần thứ hai skip và snapshot giữ nguyên. Khi phát hiện `CommitFailedException`, `ValidationException` do cạnh tranh ghi hoặc timeout, lưu trạng thái và kiểm chứng kết quả trước khi xét lại.
- [ ] Sau khi đo đạt, bật manifest và Parquet Meta trước. Bật Bronze sau khi nghiệm thu nhu cầu đọc, giữ Silver ở chế độ đo cho đến khi pilot có kết quả. `expire_snapshots`, `remove_orphan_files` và retention vật lý là một đợt thiết kế riêng, cần kiểm tập snapshot mà Gold, replay, audit và hiệu chỉnh đang ghim trước khi xóa.
