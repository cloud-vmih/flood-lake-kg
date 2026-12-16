# Silver Road Routing Profile

[Cấu hình ô tô](../../../../config/pipelines/silver/road_routing_profile.yaml) dùng hệ số giả định theo mặt đường, độ phẳng OSM và dốc lên P95 theo chiều. Khi DEM phủ ít nhất 80%, dốc lên làm tăng thời gian 2% mỗi điểm phần trăm dốc, tối đa 30%. [Độ phủ đầu vào và cách áp dụng](../../../../docs/runbooks/road_access_study/README.md).

DAG [`silver_road_routing_profile`](../../../../airflow/dags/silver_road_routing_profile.py)
bổ sung địa hình và thời gian đi ước tính theo từng chiều của cạnh đường.
Kết quả được ghim khi đồng bộ KG và dùng để tính chi phí định tuyến theo release.

## Đầu vào và cách chạy

Cần `silver_road_network` đã audit cho Routing AOI, tile Copernicus DEM và lớp
Mountain Classes của UNEP-WCMC đã parse vào Bronze. Bật Spark, rồi trigger
với conf `{}` để dùng bản Road đã audit gần nhất hoặc truyền
`{"road_version":"<road_version>"}` để chọn phiên bản cụ thể.
[Chuẩn bị AOI, raster và chạy Silver](../../../../docs/runbooks/road_routing_accessibility.md#1-chuẩn-bị-đầu-vào-và-chạy-silver).

| Task | Công việc |
| --- | --- |
| `plan_routing_profile` | Xác định bản Road, ghim snapshot nguồn và cấu hình. |
| `build_edge_terrain` | Lấy mẫu cao độ theo hình học cạnh, tính độ dốc, độ phủ DEM và tỷ lệ đoạn đường qua vùng núi. |
| `build_travel_profile` | Dùng kết quả địa hình cùng thông tin cạnh để xây hồ sơ di chuyển từng chiều. |
| `publish_routing_profile` | Hoàn tất công bố và ghi audit cho bộ snapshot địa hình, hồ sơ di chuyển. |

## Bảng đầu ra

| Bảng | Nội dung |
| --- | --- |
| `silver.road_edge_terrain` | Mặt cắt cao độ, độ dốc, độ phủ DEM và tỷ lệ đoạn đường qua vùng núi. Điểm thiếu DEM tạo khoảng trống trong mặt cắt và được phản ánh qua cờ chất lượng. |
| `silver.road_edge_travel_profile` | Quyền đi theo chiều, tốc độ cơ sở theo loại đường, hiệu chỉnh theo mặt đường và ETA trước, sau hiệu chỉnh. |

Tốc độ mặc định là ước lượng cho ô tô. Đổi hệ số bề mặt có thể chạy lại riêng
DAG này và dùng lại địa hình nếu đầu vào địa hình giữ nguyên. Để áp dụng vào
release trên web, đồng bộ [KG Graph Sync](../knowledge_graph/README.md) rồi
công bố lại [Gold Impact](../gold_impact/README.md) cho khung giờ cần xem.

## File để đọc

1. [airflow.py](airflow.py), [plan.py](plan.py) và [runtime.py](runtime.py) điều phối build,
   dùng lại snapshot phù hợp và công bố kết quả.
2. [spark_job.py](spark_job.py), [raster.py](raster.py), [terrain.py](terrain.py)
   và [mountain.py](mountain.py) tính hồ sơ địa hình.
3. [speed.py](speed.py) áp dụng tốc độ theo loại đường và mặt đường trong
   [config](../../../../config/pipelines/silver/road_routing_profile.yaml).
   [calibration.py](calibration.py) hỗ trợ đối chiếu với dữ liệu hành trình.
