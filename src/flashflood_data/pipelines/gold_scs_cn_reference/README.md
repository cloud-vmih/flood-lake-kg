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

### Công bố bộ ngưỡng PDIR‑Now thử nghiệm

Trong Airflow, mở DAG `gold_basin_scs_cn_reference` và trigger với
`{"mode":"publish_live_pdir_trial"}`. Nếu lưu hồ sơ ở thư mục khác, truyền
thêm `artifact_dir` là đường dẫn tương đối từ root repo. Thư mục mặc định
là `dataset/qa/weather_calibration/live-reference-20261216-5h` và cần hai
file `experimental-reference.json` và `pdir-signals.json` từ lượt fit 5 giờ.
Máy khác có thể chép hai file này hoặc tạo lại theo quy trình hiệu chỉnh.
[Quy trình hiệu chỉnh PDIR‑Now](../../../../docs/calibration/son-la-live-rainy-reference-20261216.md).

```bash
docker compose exec -T airflow-scheduler airflow dags trigger gold_basin_scs_cn_reference \
  --conf '{"mode":"publish_live_pdir_trial"}'
```

Chế độ này kiểm tra checksum và đối chiếu từng ngưỡng với cấu hình Live,
ghim phiên bản basin, Curve Number và snapshot thời tiết đã audit. Hồ sơ
đã đóng băng đi thẳng đến bước publish. Bảng Gold ghi P99 mưa 1/3/6 giờ
và P95 mưa dư 3 giờ với `reference_set_kind = 'live_pdir_experimental_v1'`.
Các basin thiếu ngưỡng vẫn có dòng DQ với giá trị `NULL`. Chạy lại cùng
hồ sơ trả `skipped` và giữ nguyên `reference_set_id`.

Bộ ngưỡng được fit từ archive PDIR ngoài lakehouse cho tháng 6–9 của
2022–2023. Audit ghi riêng 2024 là mùa giữ lại đánh giá. Cột
`weather_snapshot_id` và `as_of_time` ghi snapshot nền và giờ audit của
chiến dịch. Mốc khả dụng lịch sử của từng lát PDIR chưa xác minh được.
Dashboard Live đọc cấu hình JSON đã ghim cho thử nghiệm. Gold Assessment
chọn bộ tham chiếu đủ điều kiện cho policy của từng chế độ.

## Flow và đầu ra

| Task | Công việc |
| --- | --- |
| `plan` | Kiểm tra yêu cầu và ghim snapshot đầu vào hoặc xác minh hồ sơ offline. |
| `choose_fit` | Chuyển hồ sơ đã đóng băng thẳng đến `publish` và đưa yêu cầu fit mới vào Spark. |
| `fit` | Chạy Spark tính phân vị cho yêu cầu fit mới. |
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
