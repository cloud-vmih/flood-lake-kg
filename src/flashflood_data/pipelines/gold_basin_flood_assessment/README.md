# Gold Basin Flood Assessment

`gold_basin_flood_assessment` đọc snapshot đã audit của `silver.dim_basin`,
`silver.basin_curve_number` và `silver.basin_weather_value`. Bản đầu tính
hồi cứu cửa sổ 3 giờ dùng CN II và ghi `gold.basin_flood_assessment`.
Mỗi giờ đích công bố một tập kết quả theo đúng phiên bản và phạm vi basin.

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

`start` là giờ đích đầu tiên. `end` loại trừ, nên ví dụ có sáu kết quả
giờ từ 00 đến 05 UTC, mỗi giờ dùng ba interval liền trước. Có thể chạy
tối đa 72 giờ đích một lượt. Mặc định DAG đọc thêm 48 giờ trước `start`
để tìm khoảng khô xác nhận đầu đợt. Có thể truyền `warmup_start` theo giờ
UTC hoặc truyền `basin_ids` để thử vài basin. Giữ cùng `as_of_time` khi
muốn kiểm tra retry. Để chọn lại chính xác bản nguồn cũ, truyền thêm
`basin_version`, `cn_build_version` và `weather_snapshot_id` đã audit.

`as_of_time` trong lượt hồi cứu là cutoff chọn các hàng Weather đã khả
dụng trong kho. Mốc này có thể sau trận mưa. Replay theo mốc vận hành cần
thêm bằng chứng dữ liệu đã được hệ thống công bố tại mốc đó.

## Workflow và file code

| Task | File chính | Kết quả |
| --- | --- | --- |
| `plan_assessment` | `models.py`, `config.py`, `runtime.py` | Kiểm request rồi ghim basin, CN và Weather từ Meta audit. |
| `stage_weather_windows` | `spark_job.py`, `inputs.py` | Spark đọc đúng khoảng thời gian, ưu tiên GSMaP Standard cho mưa rồi dùng mưa ERA5-Land khi cấu hình cho phép. Đọc riêng `surface_runoff` ERA5-Land. Ghi checkpoint có checksum. |
| `compute_assessment` | `spark_job.py`, `storm.py`, `scoring.py` | Khóa CN II, tìm đợt từ khoảng khô, tính mưa dư từ đầu đợt rồi cộng theo khung 3 giờ. Giữ 0 hợp lệ và giữ null cho tín hiệu thiếu. |
| `publish_assessment` | `publish.py`, `runtime.py` | Kiểm đủ basin cho từng giờ đích. Ghi Iceberg, Meta, lineage và DQ. Dùng lại set đã có nếu dữ liệu và ngữ cảnh khớp. |

Đọc trường `sets` trong kết quả task cuối để lấy `assessment_set_id`,
snapshot ID và số dòng theo giờ. Truy vấn bằng Trino:

```sql
SELECT target_time, assessment_set_id, data_status, count(*) AS basins
FROM lakehouse.gold.basin_flood_assessment
WHERE assessment_set_id = '<assessment_set_id>'
GROUP BY 1, 2, 3;
```

Muốn đọc chi tiết, lọc cùng `assessment_set_id` rồi chọn `rainfall_mm`,
`excess_rainfall_mm`, `runoff_mm`, `reason_codes`, `coverage_by_signal`
và `source_refs`. Chọn set đã audit thành công trong `meta.pipeline_runs`
qua `pipeline_run_id`. Basin thiếu CN hoặc thiếu đoạn mưa đủ điều kiện vẫn
có dòng với cờ dữ liệu.

Hệ số `Ia/S = 0.2`, khoảng khô sáu giờ, coverage Weather 0,8 và CN 0,95
là cấu hình của lượt đầu. Xem [file cấu hình](../../../../config/pipelines/gold/basin_flood_assessment.yaml).
Mức ưu tiên và thứ hạng đợi bộ ngưỡng đã khóa. ARC theo độ ẩm, khung 1/6
giờ, dự phóng IFS và lịch incremental thuộc các bước mở rộng trong
[kế hoạch Gold](../../../../docs/superpowers/plans/2026-12-04-gold-pipelines.vi.md).
