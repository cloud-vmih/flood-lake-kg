# Silver River Crossings

`silver_river_crossings` tạo bảng `silver.river_crossing`. Mỗi dòng mô tả một vị trí giao giữa một cạnh đường và một reach sông trong AOI thủy văn của Road. Một cặp có thể giao tại nhiều điểm. Tọa độ lưu bằng WKB ở EPSG:4326.

## Luồng chạy và thứ tự đọc code

| Task Airflow | Công việc | File đọc theo thứ tự |
| --- | --- | --- |
| `plan_river_crossings` | Chọn Road/River đã audit đủ snapshot. Pin Basin và Bronze OSM từ audit Road. Skip nếu đã audit thành công và snapshot kết quả vẫn tồn tại. | `airflow.py` → `runtime.py` → `discovery.py` → `pipeline.py` |
| `detect_crossing_candidates` | Đọc snapshot và version đã pin. Tìm điểm giao với HydroRIVERS và OSM waterway trong AOI. Đối chiếu điểm từ hai nguồn rồi ghi Parquet và receipt. | `spark_job.py` → `reader.py` → `transform.py` → `staging.py` |
| `validate_crossings` | Kiểm FK, CRS, phiên bản, loại giao cắt và khóa điểm. Ghi riêng dòng đạt, dòng reject và kết quả rule. | `spark_job.py` → `quality.py` → `staging.py` |
| `publish_crossings` | Kiểm receipt, ghi Iceberg theo `crossing_id`, ghi quarantine và audit Meta. Dùng lại receipt publish nếu Iceberg đã commit mà audit bị gián đoạn. | `airflow.py` → `runtime.py` → `spark_job.py` → `shared/spark/audit.py` |

Ba task Spark dùng `silver_writer`. File trung gian nằm trong staging Parquet dùng chung giữa driver và worker. XCom chỉ truyền plan và tham chiếu receipt có checksum. Task publish lấy `run_id` từ context Airflow và ghi thành `orchestrator_run_id` ở Meta.

`bridge` và `ford` dựa trên tag dương của cạnh đường OSM. Điểm chỉ có bằng chứng giao hình học, đường hầm hoặc tag mâu thuẫn nhận `unknown`. `deck_height_m` để `null`. Việc đánh giá khả năng đi qua khi ngập sẽ cần dữ liệu bổ sung ở Gold.

## Bổ sung OSM waterway trong `crossing-v2`

Nhánh OSM chỉ xét cạnh đường có tag `bridge` hoặc `ford` nhất quán và giao với way `waterway=river` hoặc `waterway=stream` thuộc cùng object Geofabrik. Giữ các điểm nằm trong hoặc trên biên AOI. Nếu hai nguồn có đúng một điểm tương ứng hai chiều trên cùng cạnh, cùng loại và cách nhau tối đa 15 m, giữ dòng HydroRIVERS. Các trường hợp nhiều điểm gần nhau được giữ để kiểm tra. Tiêu chí khoảng cách này dùng để gộp điểm đã có tag xác nhận.

Dòng giao được bổ sung từ OSM lưu `waterway_osm_id` và `waterway_object_id`. `river_reach_id` để trống cho các dòng này. `river_version` vẫn ghi phiên bản HydroRIVERS của bộ input đã pin. Khi tiếp tục dùng các bảng River, join bằng `river_reach_id` và `river_version` cho các dòng có reach.

Lần đầu publish schema v2 sẽ thêm hai cột nullable và chuyển `river_reach_id` sang nullable ngay trên bảng Iceberg. Khi truy vấn, lọc `geometry_processing_version` theo lần build cần dùng vì bảng còn giữ v1.

OSM waterway được đọc từ Bronze đã pin. Parser Bronze hiện giữ các way waterway giao AOI exposure. Một phần AOI thủy văn nằm ngoài vùng này nên số điểm OSM bổ sung phản ánh phạm vi dữ liệu hiện có.

### Kết quả preview v1 ở Sơn La ngày 27/11/2026

Preview dùng Road `road-c7072645b85978ef72e1`, River `river-908118d2908038a2` và Basin `basin-0a49319fd6108824`. Sedona tìm 6.203 cặp intersect, loại 95 điểm ngoài AOI và giữ 7.883 dòng trên 161/179 basin. DQ ghi 97 dòng `bridge`, 0 `ford`, 7.786 `unknown` và 0 dòng reject. Trong nhóm `unknown` có 7.785 tọa độ phân biệt sau khi làm tròn 7 chữ số thập phân. Mẫu đối chiếu là OSM way `893279525` có `bridge=true` và way `884964215` thiếu tag phân loại. Cả hai điểm nằm trên hình học đường và sông đầu vào trong sai số tính toán.

### Kết quả preview v2 ở Sơn La ngày 29/11/2026

V2 dùng cùng ba snapshot Silver và thêm Bronze OSM `4781185842373314053`. Tìm được 563 điểm OSM trong AOI, gộp 36 điểm với giao điểm HydroRIVERS và giữ thêm 527 dòng. Tổng kết quả là 8.410 dòng trên 161/179 basin. DQ ghi 619 `bridge`, 5 `ford`, 7.786 `unknown` và 0 reject. Tỷ lệ `unknown` giảm từ 98,8% xuống 92,6% vì bổ sung điểm có bằng chứng. Mẫu mới gồm đường `896916160` giao waterway `483695770` có tag cầu và đường `948086057` giao waterway `1375140111` có tag `ford`.

## Chạy sau khi duyệt preview

Chạy `make spark-up` sau khi các run đang xử lý kết thúc để Airflow nhận package mới và Spark gateway sẵn sàng. Trên Airflow UI, unpause `silver_river_crossings` rồi trigger manual. DAG sẽ tự chọn snapshot đã audit từ lakehouse hiện tại.

Run River core/full mới có `river_version` trong Meta. Với một catalog dùng audit River cũ, `legacy_river_versions` trong `config/pipelines/silver/river_crossings.yaml` cần đúng cặp run và version đã đối chiếu ở catalog đó.

V2 đã publish vào snapshot `6914291308616500562`. Meta giữ contract `v1` và `v2` riêng theo khóa `(dataset_id, contract_version)`. Kiểm dữ liệu theo version của run trong `meta.pipeline_runs` và `meta.table_snapshot_ref`.

```sql
SELECT crossing_type, quality_status, count(*) AS rows
FROM flood_lakehouse.silver.river_crossing
WHERE road_version = 'road-c7072645b85978ef72e1'
  AND river_version = 'river-908118d2908038a2'
  AND geometry_processing_version = 'crossing-v2'
GROUP BY crossing_type, quality_status;
```

Xem thêm [schema bảng](../../../../docs/schema_contract/data.md#silverriver_crossing--một-dòng--crossing_id) và [kế hoạch triển khai](../../../../docs/superpowers/plans/2026-11-08-silver-river-crossings.vi.md).
