# Silver Road Access Points

[Danh mục bổ sung](../../../../docs/runbooks/road_access_study/README.md) qua `supplemental_points_path` chứa địa danh có tên và công trình chưa xác minh. Silver ghim mã băm tệp, lọc trùng, kiểm tra khoảng cách và giữ riêng `reviewed_points_path` cho các vị trí đã rà soát. Hai ứng viên sát nhau chỉ có thể cùng đại diện một nút khi cả hai chiếu đúng vào nút chung trên đồ thị.

DAG [`silver_road_access_points`](../../../../airflow/dags/silver_road_access_points.py)
gắn khu dân cư, công trình và điểm ra vào phạm vi định tuyến với vị trí trên
mạng đường. Định tuyến dùng vị trí dọc cạnh làm điểm đi hoặc điểm đến.

## Đầu vào và cách chạy

Cần Road Silver đã audit với Routing AOI có phiên bản, Facilities Silver và
OSM Bronze có dữ liệu `place`. DAG cũng tạo điểm ra vào từ mạng đường ở ranh
Routing AOI. Nếu có danh sách điểm đã rà soát, khai báo GeoJSON theo đường dẫn
tương đối trong `reviewed_points_path`.
[Cấu hình điểm tiếp cận](../../../../config/pipelines/silver/road_access_points.yaml).

Trigger thủ công với conf `{}` hoặc truyền `{"road_version":"<road_version>"}`
để ghim phiên bản mạng đường.

| Task | Công việc |
| --- | --- |
| `plan_access_points` | Chọn bản Road, ghim snapshot graph, Facilities và OSM Bronze. |
| `snap_to_graph` | Thu thập các điểm trong AOI, tìm cạnh đường đủ điều kiện và ghi kết quả tạm. |
| `publish_access_points` | Công bố `silver.road_access_point` và audit, kèm thống kê ghép điểm theo nhóm. |

`snap_to_graph` đọc theo file Iceberg và từng lô Arrow. Task giữ hình học của
các cạnh trong bán kính ghép của ít nhất một điểm và chỉ kiểm tra tag truy cập
OSM cho tập cạnh đó. Bước chọn điểm biên vẫn xét cạnh trên toàn mạng để giữ
đúng nút ra vào. Log ghi riêng số điểm, số cạnh đã đọc và số cạnh giữ để ghép.

Các task LocalExecutor và job offline chạy qua `docker compose exec`
dùng chung giới hạn RAM của scheduler. Compose mặc định 2 GiB cho scheduler và
có thể chỉnh qua `AIRFLOW_SCHEDULER_MEMORY`.

## Đọc kết quả

Kiểm tra `road_version`, `access_build_version` và `snap_status` trước khi dùng
điểm để định tuyến. Với điểm ghép thành công, `edge_fraction` là vị trí tương đối
dọc theo `road_edge_id`. Khoảng cách ghép và trạng thái giúp rà soát điểm ở xa
đường hoặc có nhiều cạnh ứng viên. Thông tin rà soát điểm đến đến từ dữ liệu
nguồn và danh sách điểm đã kiểm tra. Ghép được vào graph chỉ xác nhận vị trí
tiếp cận trên mạng đường.

[Các bước đưa điểm tiếp cận vào định tuyến](../../../../docs/runbooks/road_routing_accessibility.md).

## File để đọc

1. [airflow.py](airflow.py) và [runtime.py](runtime.py) lên kế hoạch, ghi staging
   và công bố phiên bản đầu ra.
2. [reader.py](reader.py) đọc đầu vào và tạo tập điểm ứng viên. [snap.py](snap.py)
   đánh giá ứng viên, chọn cạnh và tính vị trí trên cạnh.
3. [schemas.py](schemas.py) khai báo bảng và khóa ghi.
