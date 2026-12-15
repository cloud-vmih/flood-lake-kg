# Silver Basin Curve Number

DAG [`silver_basin_curve_number`](../../../../airflow/dags/silver_basin_curve_number.py)
tính Curve Number cho từng basin L12. Kết quả là đầu vào của
[Gold Flood Assessment](../gold_basin_flood_assessment/README.md) khi tính mưa dư SCS–CN.

## Đầu vào và cách chạy

- Chạy `silver_basin_topology` để có bản `silver.dim_basin` đã audit.
- Nạp HYSOGs250m (`hysogs250m`) và ESA WorldCover (`esa_worldcover_2021_v200`) qua
  Landing và Bronze để có đối tượng raster trong Meta và `bronze.raster_coverage`
  cho Environmental AOI hiện hành.
- Bật Spark, rồi trigger thủ công với conf `{}` để tính cho cả phạm vi basin của build.
  Có thể truyền `basin_version` để chọn bản basin hoặc `basin_ids` để thử trên một nhóm nhỏ.

| Task | Công việc |
| --- | --- |
| `plan_curve_number` | Ghim snapshot basin, catalog raster và đối tượng nguồn, kiểm tra phạm vi AOI, xác định phiên bản build. |
| `publish_curve_number` | Chạy Spark để tính diện tích giao nhau của basin, nhóm đất thủy văn và lớp phủ. Tra CN cho từng tổ hợp, lấy trung bình theo diện tích và công bố kết quả vào Iceberg. |

## Bảng đầu ra và chất lượng

`silver.basin_curve_number` lưu theo `basin_id`, `basin_version`, `cn_build_version`.
`cn_ii` là CN theo điều kiện ẩm trung bình. `cn_i` và `cn_iii` là các giá trị
quy đổi tương ứng với điều kiện khô và ẩm. Bảng còn giữ thành phần đất và lớp phủ,
diện tích hợp lệ và `coverage_fraction` để giải thích kết quả.

Ngưỡng độ phủ hiện tại là 95% diện tích basin có tổ hợp đất và lớp phủ hợp lệ.
Dưới ngưỡng, pipeline giữ thông tin thành phần và cờ `warning`, còn các giá trị
CN để null. Chạy lại với cùng đầu vào và phạm vi đã công bố có thể trả `skipped`.

## File để đọc

1. [airflow.py](airflow.py) nối hai task. [runtime.py](runtime.py) chọn dữ liệu,
   điều phối Spark, công bố kết quả và ghi audit.
2. [spark_job.py](spark_job.py) xử lý theo basin.
   [overlay.py](overlay.py) tính phần diện tích giao của raster và polygon.
   [curve_number.py](curve_number.py) tra và tổng hợp CN.
3. [Cấu hình pipeline](../../../../config/pipelines/silver/basin_curve_number.yaml)
   quy định nguồn và độ phủ. [Bảng tra CN](../../../../config/pipelines/silver/curve_number_lookup.yaml)
   ánh xạ nhóm đất và lớp phủ.
