# Silver Road Network

DAG manual `silver_road_network` chọn một object Geofabrik đã parse và một `basin_version` Sơn La đã publish. Ba bảng đầu ra là `silver.dim_road_node`, `silver.dim_road_edge` và `silver.road_basin`. Một cạnh giữ nguyên hình học giữa hai nút. `road_basin.length_inside_m` chỉ đo phần nằm trong từng basin.

## Đọc code theo thứ tự chạy

| Task | File | Công việc |
| --- | --- | --- |
| `plan_road_network` | `runtime.py`, `pipeline.py`, `config.py` | Pin ba snapshot, chọn object OSM và basin version, tạo build signature, kiểm tra bộ snapshot đã audit để quyết định chạy hoặc skip. |
| `normalize_road_ways` | `spark_job.py`, `reader.py`, `normalize.py` | Đọc snapshot đã pin, lọc lớp đường, chuẩn hóa tag và chiều đi, giữ whole way giao AOI. Way lỗi được lưu staging để đưa vào quarantine. |
| `build_road_graph` | `spark_job.py`, `topology.py` | Tách LineString tại vertex có thể nối, tạo ID node/cạnh, gắn bằng chứng grade. Dữ liệu graph ghi vào staging. |
| `publish_road_network` | `spark_job.py`, `basin_overlay.py`, `quality.py`, `runtime.py` | Đo giao theo basin bằng EPSG:32648, chọn cạnh và node đầu cuối, kiểm tra khóa/geometry/FK, ghi Iceberg rồi audit và lineage. |

`airflow/dags/silver_road_network.py` nạp DAG từ `airflow.py`. `models.py` khai báo khóa, thứ tự và kiểu cột. `staging.py` ghi các phần Parquet theo build/stage trong checkpoint dùng chung và kiểm checksum khi tái sử dụng. XCom chuyển receipt nhỏ, gồm đường dẫn và số dòng. MinIO giữ receipt hoàn tất mỗi stage.

## Phạm vi và dữ liệu đầu ra

- Graph nối khi có vertex chung và grade tương thích. Các đường chỉ giao nhau trong mặt phẳng, cầu và hầm khác mức có thể tạo các component riêng. OSM Bronze hiện thiếu chuỗi ID node của từng way nên `osm_node_id` để trống.
- `oneway=-1` đảo chiều geometry cùng thứ tự hai node. Đường hai chiều lưu một cạnh, consumer tạo thêm cung ngược khi cần. `base_travel_time_s` trống khi config chưa có tốc độ.
- Đường chính theo allowlist có coverage tốt hơn đường địa phương phụ thuộc policy OSM Bronze. Cạnh được giữ khi có giao tuyến dương với basin. Cạnh chỉ chạm một điểm bị loại. Ranh AOI có thể cắt kết nối với đoạn bên ngoài.
- Bảng quarantine giữ way lỗi với snapshot Bronze và khóa dòng chứa object nguồn. Fatal DQ chặn ba bảng nghiệp vụ. Warning vẫn được ghi nhận trong Meta.
- Road version chứa object OSM được chọn, snapshot Bronze OSM, basin version và config. Snapshot Bronze mới có thể chứa bản parse sửa cho cùng object. Thay đổi Meta từ một nguồn khác, trong khi object OSM còn giữ nguyên, không tự tạo bản Road mới.
- Iceberg commit từng bảng. Khi retry, khóa theo version giúp giữ đúng dữ liệu đã commit. Consumer đọc `build_metadata.road_version` và `build_metadata.basin_version` trong `meta.pipeline_runs.metrics_json` của một run Meta đã audit đủ ba output snapshot. River Crossings là DAG riêng.

## Kiểm tra và chạy

```bash
.venv/bin/pytest -q tests/unit/pipelines/silver_road tests/contract/storage/test_silver_road_schema.py
docker compose --profile spark run --rm --no-deps spark-submit \
  --master 'local[1]' --driver-memory 768m /opt/spark/jobs/smoke_silver_road.py
```

`spark/jobs/preview_silver_road.py` nhận JSON của task `plan_road_network` làm đối số. Job đọc snapshot đã pin và in số cách phân loại đường, node, edge, quan hệ basin, số component, kết nối ở biên và kết quả DQ. Preview chỉ đọc lakehouse.

Khi sẵn sàng triển khai lên Airflow, build lại image Airflow để nó nhận package Python mới. Spark dùng code mount từ workspace.

```bash
docker compose build airflow-scheduler
docker compose up -d --no-deps airflow-api-server airflow-scheduler airflow-dag-processor
docker compose exec -T airflow-scheduler airflow dags unpause silver_road_network
docker compose exec -T airflow-scheduler airflow dags trigger silver_road_network
```

Xem [plan Road Network](../../../../docs/superpowers/plans/2026-11-08-silver-road-network.vi.md) cho tiêu chí nghiệm thu trước publish.
