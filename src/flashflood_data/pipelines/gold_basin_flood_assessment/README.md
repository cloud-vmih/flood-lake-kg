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

## Workflow và file code

| Task | File chính | Kết quả |
| --- | --- | --- |
| `plan_assessment` | `models.py`, `config.py`, `runtime.py` | Kiểm request rồi ghim basin, CN và Weather từ Meta audit. |
| `stage_weather_windows` | `spark_job.py`, `inputs.py` | Hồi cứu chọn mưa theo thứ tự GSMaP Standard → PDIR-Now → ERA5-Land. Operational chọn GSMaP NOW → PDIR-Now. Đọc riêng `surface_runoff` ERA5-Land và ghi checkpoint có checksum. |
| `compute_assessment` | `spark_job.py`, `storm.py`, `scoring.py` | Tìm đầu đợt từ khoảng khô, khóa CN theo độ ẩm khả dụng rồi tính mưa dư từ đầu đợt. Cộng mưa, mưa dư và runoff theo từng cửa sổ. |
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
Mức ưu tiên và thứ hạng đợi bộ ngưỡng đã khóa. ARC theo độ ẩm, khung 1/6
giờ, dự phóng IFS và lịch incremental thuộc các bước mở rộng trong
[kế hoạch Gold](../../../../docs/superpowers/plans/2026-12-04-gold-pipelines.vi.md).
