# Gold Basin Flood Assessment

`gold_basin_flood_assessment` đọc snapshot đã audit của `silver.dim_basin`,
`silver.basin_curve_number` và `silver.basin_weather_value`. DAG tính mưa,
mưa dư SCS–CN và runoff theo các cửa sổ 1, 3, 6 giờ trong
`gold.basin_flood_assessment`. Mỗi giờ đích và độ dài cửa sổ có một
`assessment_set_id`, cùng phiên bản và phạm vi basin. Gold Impact chọn set 3 giờ.

## Chạy lượt đầu

Bật Airflow, MinIO, Polaris và Spark. Stack mới tạo pool `gold_writer` khi
chạy `airflow-init`. Với stack đang chạy, có thể tạo pool một lần bằng lệnh:

```bash
docker compose exec airflow-scheduler airflow pools set gold_writer 1 "Serializes Gold Iceberg publication"
```

Trên Airflow, unpause DAG và trigger theo ví dụ dưới. Ví dụ dùng khoảng
khí tượng đã đối chiếu trên máy triển khai. Kiểm tra coverage và lịch sử
snapshot trước khi dùng mốc này trên máy mới.

```json
{
  "start": "2022-06-24T00:00:00Z",
  "end": "2022-06-24T06:00:00Z",
  "as_of_time": "2026-12-04T00:00:00Z"
}
```

`start` là giờ đích đầu tiên. `end` loại trừ, nên ví dụ có sáu giờ đích
từ 00 đến 05 UTC. Mỗi giờ có ba cửa sổ, tổng cộng 18 set. Có thể chạy
tối đa 72 giờ đích một lượt. Mặc định DAG đọc thêm 48 giờ trước `start`
để tìm khoảng khô xác nhận đầu đợt. Có thể truyền `warmup_start` theo giờ
UTC hoặc truyền `basin_ids` để thử vài basin. Giữ cùng `as_of_time` khi
muốn kiểm tra retry. Để chọn lại chính xác bản nguồn cũ, truyền thêm
`basin_version`, `cn_build_version` và `weather_snapshot_id` đã audit.

`as_of_time` trong lượt hồi cứu là cutoff chọn các hàng Weather đã khả
dụng trong kho. Mốc này có thể sau trận mưa. Replay theo mốc vận hành cần
thêm bằng chứng dữ liệu đã được hệ thống công bố tại mốc đó.

Mặc định khoảng khô cần đủ sáu giờ đúng 0 mm. Hồi cứu có thể chọn
`retrospective_dry_gap.hourly_max_mm` và `retrospective_dry_gap.total_max_mm`
trong cấu hình Gold để kiểm chứng trường hợp mưa rất nhỏ. Giờ thiếu mưa
làm đứt chuỗi. Để trống cấu hình này khi chạy theo quy tắc đúng 0 mm.
[Thử nghiệm trên các snapshot Sơn La](../../../../docs/calibration/son-la-dry-gap-study.md)

## Mưa theo P99 và CN theo độ ẩm

Chạy `gold_basin_scs_cn_reference` với `reference_start`, `reference_end`
và `as_of_time` tường minh. Kỳ tham chiếu phải kết thúc trước hoặc đúng đầu
cửa sổ dài nhất đang đánh giá. Lấy `reference_set_id` từ kết quả task cuối và
truyền vào cấu hình trigger Assessment. `as_of_time` của Assessment phải
sau khi bộ tham chiếu được công bố. Có thể ghim ID mặc định riêng cho hồi cứu
và operational trong `config/pipelines/gold/basin_flood_assessment.yaml`.

- `rain_reference_mm` là P99 cho đúng basin và cửa sổ. `rain_ratio` là
  `rainfall_mm / rain_reference_mm` khi cả hai hợp lệ và P99 dương.
- Độ ẩm ERA5-Land 0–7 cm được lấy trước đầu đợt, tối đa sáu giờ. Q33/Q67
  của mùa được dùng để chọn CN I/II/III một lần cho cả đợt. Gold giữ ID
  tham chiếu và bằng chứng nguồn của mẫu độ ẩm. Khi thiếu mẫu hoặc thiếu phân
  vị đủ điều kiện, dùng CN II nếu có và ghi cờ fallback.
- Chạy không kèm reference vẫn có tổng mưa 1/3/6 giờ. Điểm so với P99 để
  trống. Ngưỡng nguy cơ đã kiểm chứng là bước hiệu chỉnh riêng.

### Công bố bộ tham chiếu mùa 6–9 đã hiệu chỉnh offline

`gold_basin_scs_cn_reference` có chế độ `publish_seasonal` cho bộ nghiên cứu
Sơn La theo ERA5-Land. Airflow hiển thị ba bước sau.

| Tên trên Airflow | Task ID | Công việc |
| --- | --- | --- |
| **Plan SCS-CN reference inputs** | `plan` | Kiểm tra cấu hình trigger, ghim các snapshot đầu vào và xác định `reference_set_id`. Với `publish_seasonal`, bước này kiểm tra thêm bộ artifact. |
| **Choose reference publication path** | `choose_fit` | Chuyển các bộ ngưỡng đã đóng băng đến thẳng bước công bố. |
| **Fit percentiles with Spark** | `fit` | Chạy Spark tính P99 và Q33/Q67 ở chế độ thông thường. |
| **Publish Gold references and record audit** | `publish` | Ghi các ngưỡng vào `gold.basin_scs_cn_reference`, lưu audit và trả `reference_set_id`. |

Để công bố bộ ngưỡng offline, chuẩn bị `season-selection.json`,
`season-frozen-thresholds.json` và `season-thresholds-by-basin.csv` trong
cùng một thư mục dưới `dataset/`, nơi container Airflow đọc được. Giữ ba
file gốc cùng báo cáo ở `docs/calibration/` để tái lập phép thử. Tính khóa
kiểm tra cho thư mục đã chuẩn bị bằng hàm `artifact_digest`.

```bash
.venv/bin/python -c 'from pathlib import Path; from flashflood_data.pipelines.gold_scs_cn_reference.seasonal import artifact_digest; print(artifact_digest(Path("dataset/lakehouse/staging/seasonal-threshold-study-repaired")))'
```

Truyền JSON sau khi trigger bằng Airflow UI, với SHA-256 thu được ở bước trên.

```json
{
  "mode": "publish_seasonal",
  "artifact_dir": "dataset/lakehouse/staging/seasonal-threshold-study-repaired",
  "artifact_sha256": "<SHA-256 của bộ ngưỡng đã chọn>"
}
```

Khi bước **Publish Gold references and record audit** thành công, dùng `reference_set_id` trả về để trigger
Assessment hồi cứu. Với đợt mưa giữ riêng, đặt `as_of_time` sau khi bộ
reference được công bố và `warmup_start` lùi bảy ngày so với `start`. Bộ này giữ CN
nền II theo phép hiệu chỉnh và đối chiếu chính xác hồ sơ nguồn ERA5. Các
cửa sổ tháng 6–9 được xác định theo giờ Việt Nam. Một tín hiệu chỉ có ID
tham chiếu khi hồ sơ nguồn và kỳ áp dụng khớp. Q33/Q67 tiếp tục dùng chế độ
fit truyền thống cho bài toán hiệu chỉnh CN theo độ ẩm. Bộ mùa 6–9 giữ
trạng thái `experimental` cho historical replay.
Khi nhập `weather_snapshot_id` qua Airflow UI hoặc gửi qua JavaScript, đặt
ID trong dấu ngoặc kép để giữ đủ chữ số của snapshot Iceberg.

### Đủ đầu vào để live công bố mức cảnh báo

Replay tháng 7/2025 đã dùng CN II, P99 mưa cho 1, 3 và 6 giờ và Policy A cho
CURRENT 3 giờ. Để live có cùng các kết quả, dùng đúng nguồn mưa hoạt động
trong hai lượt hiệu chỉnh và vận hành. Bổ sung Q33/Q67 khi bật CN theo độ ẩm.

1. Backfill mưa PDIR-Now trên đúng AOI Sơn La và giữ riêng các đợt kiểm thử.
   Tính P99 mưa và P95 mưa dư cho PDIR-Now. GSMaP NOW cần mẫu và bộ ngưỡng
   tương ứng khi có dữ liệu. [Runbook PDIR-Now](../../../../docs/runbooks/pdir_now_fallback.md)
2. Operational v3 dùng `surface_runoff` GFS từ cycle mới nhất đủ từng giờ
   cho cả cửa sổ tại `as_of_time`. Khi thiếu cycle đủ điều kiện, Gold dùng
   chuỗi runoff ERA5-Land cho cửa sổ. P95 cần hiệu chỉnh theo từng nguồn và
   lưới. [Kết quả kiểm tra và cách hiệu chỉnh GFS](../../../../docs/calibration/gfs-runoff-live.md)
3. Kiểm thử độ phủ, tải cảnh báo và các sự kiện lũ xác minh trên tập giữ
   riêng. Công bố bộ tham chiếu theo chế độ operational rồi ghim phiên bản
   tương ứng của P99 và Policy A khi đã xác minh. Với Q33/Q67, dùng nguồn
   ẩm có mẫu trước đầu đợt và còn đủ mới theo cấu hình của lượt đánh giá.

Đối chiếu Bronze và Silver ngày 11/12/2026 ghi nhận 73 cửa sổ PDIR-Now trước
pilot, chưa có GSMaP NOW. Runoff bề mặt ERA5-Land trong Silver kết thúc tại
`2026-11-30T23:00:00Z`. IFS trong Silver có 390 mốc thời gian từ tháng 1/2026.
Các lượt này chưa cung cấp đủ mẫu mưa và runoff cùng thời điểm cho bộ ngưỡng
live. Lịch tự động của Assessment và Impact vẫn tắt trong cấu hình.
[Kết quả pilot PDIR-Now và kiểm tra GFS](../../../../docs/calibration/live-source-readiness.md)

## Policy A cho CURRENT 3 giờ

Policy A so mưa dư `excess_rainfall_mm` và runoff bề mặt `runoff_mm` với
hai ngưỡng mm tương ứng. Cả hai đạt ngưỡng thì `PRIORITY_REVIEW`, một tín hiệu
đạt thì `MONITOR`, cả hai dưới ngưỡng thì `NOT_FLAGGED`. Giá trị bằng ngưỡng
được tính là đạt. Khi chỉ so được một tín hiệu, kết quả có cờ `PARTIAL`.
Không so được tín hiệu nào thì mức ưu tiên rỗng với `NO_DATA`. Cửa sổ 1 và 6
giờ tiếp tục lưu chỉ số thủy văn. Tỷ lệ lớn nhất dùng để xếp hạng trong nhóm
cùng tín hiệu, nguồn và phân vị.

Khi có kết quả hiệu chỉnh, đặt `classification_thresholds_file` trong
`config/pipelines/gold/basin_flood_assessment.yaml` tới file JSON mà Airflow
đọc được. Giá trị mặc định `null` giữ kết quả thủy văn ở trạng thái
`uncalibrated`. JSON có cấu trúc sau.

| Phần | Các trường |
| --- | --- |
| Bộ ngưỡng | `version`, `unit` bằng `mm`, `cohort_id`, `calibration_run_id`, `validation_status` là `experimental` hoặc `validated`, các mốc ISO `reference_start`, `reference_end`, `published_at`. |
| `quality_gate` | `minimum_samples`, `minimum_independent_storms`, `minimum_tail_samples`, `minimum_coverage_fraction` theo lựa chọn đã khóa của lượt hiệu chỉnh. |
| Mỗi dòng trong `thresholds` | `basin_id`, `basin_version`, `configuration_id`, `run_mode`, `signal` là `excess_rainfall_mm` hoặc `runoff_mm`, `quantile`, `value_mm`, `sample_count`, `independent_storm_count`, `tail_sample_count`, `reference_coverage_fraction`. |
| `source_profile` của mỗi dòng | Danh sách bộ ba `[source_id, source_product, source_grid_version]` thực dùng. Với mưa dư, tập nguồn gồm cả phần khởi tạo trạng thái đợt mưa. |
| Dòng ngưỡng mưa dư | Thêm `cn_build_version` và `moisture_reference_set_id` nếu có bộ tham chiếu. |

DAG ghim phiên bản và SHA-256 của file trong plan và Meta. Các cột
`excess_threshold_ref_id` và `runoff_threshold_ref_id` định danh từng
ngưỡng đã áp dụng. Giữ tỷ lệ tín hiệu trong các cột tương ứng. Giá trị
ngưỡng theo mm, nguồn đã đối chiếu, thống kê tham chiếu và trạng thái
tín hiệu ban đầu nằm trong `source_refs.classification`. Kỳ tham chiếu phải
kết thúc trước cửa sổ được đánh giá, kể cả phần khởi tạo đợt dùng để tính mưa
dư. Bộ ngưỡng phải được công bố trước hoặc tại `as_of_time`.
`experimental` chỉ chạy hồi cứu. Impact chỉ dùng kết quả `validated` đủ
tín hiệu để quyết định một chiều đường đủ điều kiện.

Để đối chiếu khóa của một bộ ngưỡng trước khi bật, lấy `configuration_id`
và phiên bản basin/CN từ assessment CURRENT 3h. `source_refs.hours` giữ các
bộ ba nguồn cho từng giờ. `source_refs.curve_number` giữ phiến bản CN;
ID bộ tham chiếu ẩm nằm ở `reference_set_id` trong metadata của run.

## Workflow và file code

| Task | File chính | Kết quả |
| --- | --- | --- |
| `plan_assessment` | `models.py`, `config.py`, `runtime.py` | Kiểm request rồi ghim basin, CN và Weather từ Meta audit. |
| `stage_weather_windows` | `spark_job.py`, `inputs.py` | Hồi cứu chọn mưa theo thứ tự GSMaP Standard → PDIR-Now → ERA5-Land. Operational chọn GSMaP NOW → PDIR-Now và giữ các cycle GFS khả dụng. Đọc runoff ERA5-Land và ghi checkpoint có checksum. |
| `compute_assessment` | `spark_job.py`, `storm.py`, `scoring.py`, `runoff.py` | Tìm đầu đợt từ khoảng khô, khóa CN theo độ ẩm khả dụng rồi tính mưa dư từ đầu đợt. Chọn cycle GFS cho từng cửa sổ Operational, sau đó cộng mưa, mưa dư và runoff. |
| `publish_assessment` | `publish.py`, `runtime.py`, `airflow.py` | Kiểm đủ basin cho từng giờ đích. Ghi Iceberg, Meta, lineage và DQ. Phát asset `flood_assessment_published` sau khi audit. Retry có thể phát lại cùng ID và snapshot đã audit. |

`publish_assessment` gom các giờ đã tính xong của cùng run thành một batch.
Mỗi giờ giữ `assessment_set_id` và bằng chứng riêng. Các bảng snapshot refs,
DQ và lineage được commit một lần mỗi bảng. Trạng thái hoàn tất của batch
được ghi vào `meta.pipeline_runs` sau khi các bằng chứng đã commit. Log
`gold_assessment_publish` ghi riêng thời gian chuẩn bị/ghi Gold và thời gian audit.

Đọc trường `sets` trong kết quả task cuối hoặc event để lấy `assessment_set_id`,
`snapshot_id`, `target_time`, `window_hours`, `scope_id`, `run_mode`, `is_full_scope`
và `row_count`.
`is_full_scope=false` đánh dấu kết quả chỉ chứa một phần tập basin đã audit. Truy vấn bằng Trino:

```sql
SELECT target_time, window_hours, assessment_set_id, data_status, count(*) AS basins
FROM lakehouse.gold.basin_flood_assessment
WHERE assessment_set_id = '<assessment_set_id>'
GROUP BY 1, 2, 3, 4;
```

Muốn đọc chi tiết, lọc cùng `assessment_set_id` rồi chọn `rainfall_mm`,
`excess_rainfall_mm`, `runoff_mm`, `reason_codes`, `coverage_by_signal`
và `source_refs`. Chọn set đã audit thành công trong `meta.pipeline_runs`
qua `pipeline_run_id`. Basin thiếu CN hoặc thiếu đoạn mưa đủ điều kiện vẫn
có dòng với cờ dữ liệu.

PDIR-Now mặc định được bật làm mưa dự phòng. Gold chọn một nguồn mưa cho mỗi
basin và cửa sổ giờ tròn, sau khi kiểm thời điểm khả dụng, giá trị và độ phủ.
`PDIR_NOW_FALLBACK` ghi rõ khi PDIR đóng góp trong cửa sổ hoặc phần warm-up
của đợt. Để dùng backfill PDIR cho hồi cứu, đặt `as_of_time` sau khi batch
đã khả dụng trong Silver. [Chạy thử PDIR](../../../../docs/runbooks/pdir_now_fallback.md)

Hệ số `Ia/S = 0.2`, khoảng khô sáu giờ, coverage Weather 0,8 và CN 0,95
là cấu hình của lượt đầu. Xem [file cấu hình](../../../../config/pipelines/gold/basin_flood_assessment.yaml).
ARC theo độ ẩm đã dùng được khi có bộ tham chiếu. Dự phóng IFS và các chính
sách chọn cửa sổ nâng cao nằm trong
[kế hoạch Gold](../../../../docs/superpowers/plans/2026-12-04-gold-pipelines.vi.md).
