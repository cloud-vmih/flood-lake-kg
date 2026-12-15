# Gold SCS–CN Reference

DAG [`gold_basin_scs_cn_reference`](../../../../airflow/dags/gold_basin_scs_cn_reference.py)
công bố các bộ ngưỡng và phân vị có phiên bản cho
[Gold Flood Assessment](../gold_basin_flood_assessment/README.md). Mỗi lần
đánh giá có thể ghim đúng bộ tham chiếu dùng để tính.

## Hai cách chạy

### Tính phân vị từ Silver

Sau khi có `silver.dim_basin` và `silver.basin_weather_value` đã audit, bật Spark
và trigger với `reference_start`, `reference_end`, `as_of_time` có múi giờ.
Khoảng mẫu dùng `[reference_start, reference_end)` với hai cận tròn giờ UTC.
`as_of_time` phải bằng hoặc sau `reference_end`. Có thể ghim thêm `basin_version` và
`weather_snapshot_id`.

- `rain_p99` lưu phân vị 99 của mưa tích lũy 1, 3 và 6 giờ theo từng basin,
  với nhãn mùa `ALL`.
- `soil_moisture_q33_q67` lưu phân vị 33 và 67 của độ ẩm đất tầng mặt ERA5-Land,
  nhóm theo `DJF`, `MAM`, `JJA`, `SON` theo giờ Việt Nam.
- Theo mặc định, bộ lọc yêu cầu tối thiểu 365 mẫu mưa, 90 mẫu độ ẩm và độ phủ
  thời gian 0,8. Các tham số `minimum_rain_samples`, `minimum_moisture_samples`
  và `minimum_reference_coverage` điều chỉnh các điều kiện này.

### Công bố bộ ngưỡng mùa đã hiệu chỉnh offline

Trigger với `mode=publish_seasonal`, `artifact_dir` tương đối từ root repo và
`artifact_sha256` là mã băm đã duyệt của bộ hồ sơ. Thư mục cần
`season-selection.json`, `season-thresholds-by-basin.csv` và
`season-frozen-thresholds.json`. Pipeline kiểm tra hash, kỳ mẫu và điều kiện
chọn ngưỡng trước khi công bố. Bộ thử nghiệm tháng 6–9 dùng ERA5-Land, gồm
P99 mưa và P95 cho hai tín hiệu mưa dư và runoff bề mặt của Policy A.
[Quy trình nghiên cứu theo mùa](../../../../docs/superpowers/plans/2026-12-10-seasonal-thresholds-offline.vi.md).

## Flow và đầu ra

| Task | Công việc |
| --- | --- |
| `plan` | Kiểm tra yêu cầu và ghim snapshot đầu vào hoặc xác minh hồ sơ offline. |
| `fit` | Chạy Spark tính phân vị hoặc dùng lại bộ ngưỡng đã chốt trong hồ sơ. |
| `publish` | Ghi bộ tham chiếu vào `gold.basin_scs_cn_reference` và ghi audit. |

Dùng `reference_set_id` để đối chiếu nguồn, giai đoạn, mùa, cửa sổ và số mẫu
của ngưỡng. Chọn cấu hình bộ tham chiếu tương ứng trong Assessment trước khi
chạy đánh giá. [Hướng dẫn Gold Assessment](../gold_basin_flood_assessment/README.md).

## File để đọc

1. [airflow.py](airflow.py) và [models.py](models.py) định nghĩa luồng task và tham số.
2. [runtime.py](runtime.py) điều phối công bố. [spark_job.py](spark_job.py) tính
   phân vị từ Silver. [seasonal.py](seasonal.py) xác minh hồ sơ offline.
3. [Cấu hình DQ](../../../../config/quality/gold_basin_scs_cn_reference.yaml)
   và [hồ sơ hiệu chỉnh Sơn La](../../../../docs/calibration/README.md).
