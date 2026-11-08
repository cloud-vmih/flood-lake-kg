# Basin static features

DAG manual: `silver_basin_static_features`, gồm `plan_static_build` →
`execute_static_build`. Pipeline đọc snapshot Bronze và `silver.dim_basin`, tạo
feature có version, lineage và object dẫn xuất. Không ghi hoặc sửa `dim_basin`.

## Phạm vi hiện hành

Cấu hình production bật `terrain`, `soil`, `landcover`, `atlas`:

- Terrain: elevation min/mean/max, relief và slope từ DEM.
- SoilGrids 0–30 cm: divisor riêng từng property, trọng số độ dày 5/10/15 cm,
  field capacity, wilting point, AWC và uncertainty.
- WorldCover: aggregate categorical raster trên native grid; class không nhận
  diện và NoData làm giảm coverage, không tự gán thành class hợp lệ.
- BasinATLAS: map allowlist; giữ riêng các field tham chiếu với đơn vị nguồn.

Đã kiểm chứng phạm vi 179 basin với bốn nhóm trên; rerun sạch tái sử dụng toàn bộ
publication. Hydrology/Tc/Kb chưa nghiệm thu và chưa bật production. Soil 30–100 cm
chưa được hỗ trợ; không đổi nghĩa các cột 0–30 cm để chứa band khác.
WorldPop thuộc pipeline exposure theo contract ETL, không ghép vào bảng static.

## Luồng xử lý

1. Pin snapshot, chọn revision nguồn và kiểm metadata/object checksum.
2. Python xác minh cache và audit; Spark join với snapshot basin đã pin để chọn
   dirty/reused. Spark gateway phải hoạt động ngay cả với rerun sạch.
3. Python/Rasterio tính raster theo batch và ghi Parquet staging, không commit Silver.
4. Spark kiểm staging/checksum, chạy DQ/quarantine và publish feature/lineage.
5. Đăng ký derived object, lưu audit/output snapshot refs rồi cleanup sau thành công.

Cache theo basin/source group chỉ được reuse khi dependency, checksum, registry
và audit hợp lệ. Basin sạch giữ producing version cũ; chỉ basin dirty được publish.
Retry có thể khôi phục batch staging đã hoàn tất. Failure manifest giữ bằng chứng
snapshot đã commit để sửa tiếp khi feature thành công nhưng lineage/audit chưa xong.

## Cấu hình và đơn vị

Cấu hình tại `config/pipelines/silver/basin_static_features.yaml`; policy tại
`config/quality/silver_static_features.yaml`. `pipeline_config.py` là config
production, khác với `config.py` của kernel legacy.

Terrain mặc định EPSG:32648 ở 30 m. CRS phải dùng mét, resolution phải dương;
ngưỡng coverage mặc định 0.99 được đưa vào build identity.

Soil raw → Silver: clay/sand/silt/cfvo/soc chia 10; bdod chia 100;
wv0033/wv1500 chia 1000. Uncertainty là `(Q95-Q05)/Q50` của clay sau aggregate độ
sâu, không được diễn giải thành phân phối joint đã kiểm định.
Xem [SoilGrids units](https://docs.isric.org/globaldata/soilgrids/SoilGrids_faqs_01.html).

## Giới hạn hydrology

`flow.py` dùng priority-flood/D8 trên DEM có context, đo contribution riêng basin.
Điểm nhận nước được đối soát với river reference. `sinks.py` giữ các sink nội bộ
đã xác định, không ép lưu vực kín thoát qua đường phân thủy.

HydroSHEDS DIR có source đăng ký và checksum/version; dùng native-grid reference
độc lập, không nội suy mã D8 hoặc coi coverage native là coverage 30 m.
Các thử nghiệm conditioning/breaching là diagnostic, không tự bật method production.
Tc/Kb giữ null khi routing/outlet không đạt hoặc mô hình cho basin kín chưa xác thực.
Không hạ gate 99% để chấp nhận kết quả thử.

## Vận hành và nghiệm thu

Cần các bảng input có snapshot và dữ liệu nguồn available, bucket `derived`,
Spark master/worker/gateway và cấu hình writer pool của Airflow. DAG không có
schedule và có `max_active_runs=1`. `dag_run.conf.basin_ids` cho phép chọn tập con.

Kiểm tra đầu ra bằng Trino trên `silver.basin_static_feature` và
`silver.basin_feature_lineage`. Chọn đúng `basin_version` và producing build từ
plan (`reused_publications` cho basin sạch, build mới cho basin dirty); không dùng
`MAX(feature_build_version)` vì version là hash và bảng lưu lịch sử.

Các công cụ `tools/smoke/static_*_review.py` phục vụ kiểm thử tích hợp, rerun,
recovery và diagnostic. Đọc docstring trước khi chạy: một số công cụ có thể ghi
feature, audit hoặc quarantine; các review chẩn đoán chỉ ghi staging được nêu rõ.
Không cần các ghi chú nghiệm thu nội bộ để chạy pipeline hoặc unit/contract test.

## Điểm vào code

- `airflow.py`, `runtime.py`: orchestration, nguồn/staging, submit và audit.
- `spark_planner.py`: read-only dirty-basin selection và manifest validation.
- `execution_plan.py`, `models.py`, `planner.py`: identity và batch ổn định.
- `raster_inputs.py`, `terrain.py`, `source_features.py`: raster/feature transforms.
- `group_cache.py`, `publication.py`, `revisions.py`: reuse và source selection.
- `flow.py`, `sinks.py`, `native_reference.py`: hydrology và đối soát.
- `quality.py`, `spark_job.py`: DQ, quarantine và Spark publication.

Contract và schema đích: `docs/silver_basin_static_features_etl.md`,
`docs/schema_contract/data.md`.
