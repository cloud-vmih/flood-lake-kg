# Chạy định tuyến và mô phỏng cô lập

Luồng routing có hồ sơ địa hình, tốc độ ước tính theo loại đường, điểm tiếp cận
và kịch bản gián đoạn. [Kế hoạch và sơ đồ DAG](../superpowers/plans/2026-12-03-road-routing-terrain-accessibility.vi.md)

## 1. Chuẩn bị đầu vào và chạy Silver

1. Dựng riêng AOI routing bằng `make lakehouse-routing-aoi`. Phạm vi mặc định
   dùng ranh Sơn La với buffer 25 km giới hạn trong Việt Nam. Khai báo hành lang
   đường vòng hoặc điểm đến đã rà soát trong `routing_aoi_layers` ở
   [config AOI](../../config/study_area.yaml). Nếu máy chưa có hai file ranh
   hành chính Sơn La và Việt Nam, chạy `make lakehouse-aoi` một lần để chuẩn bị.
2. Đặt lớp **Mountain Classes** của UNEP-WCMC tại
   `dataset/raw/_cache/unep_wcmc_mountain_class_2002/MountainClasses.tif`.
   Giữ mã phân loại, NoData và lưới gốc. Tạo file checksum
   `MountainClasses.tif.sha256` cùng thư mục.
   [Nguồn UNEP-WCMC](https://resources.unep-wcmc.org/products/9613e454c5b54b2b85627ca6c8a658d5) ·
   [Điều khoản sử dụng](https://www.unep-wcmc.org/en/general-data-license) ·
   [Hướng dẫn Landing](../../src/flashflood_data/pipelines/static_landing/README.md)
3. Trigger `static_source_landing` với conf
   `{"source_id":"unep_wcmc_mountain_class_2002"}`, rồi
   `static_source_to_bronze` với cùng conf. Trigger lại Bronze cho
   `geofabrik_vietnam_snapshot` để parse OSM place và các cạnh nằm trong AOI
   routing mới từ PBF Raw.
4. Chạy `silver_road_network`, rồi `silver_river_crossings` với cùng phiên bản
   graph. Chạy `silver_road_routing_profile` và `silver_road_access_points`
   khi các đầu vào đã audit. DAG điểm tiếp cận cần Facilities Silver. Có thể
   cấu hình danh mục cơ sở đã rà soát tại `reviewed_points_path` trong
   [config điểm tiếp cận](../../config/pipelines/silver/road_access_points.yaml).

Tốc độ mặc định theo lớp đường là **ước lượng cho ô tô**. Thay cấu hình
[speed profile](../../config/pipelines/silver/road_routing_profile.yaml) rồi chạy
lại riêng `silver_road_routing_profile`; phiên bản graph và hồ sơ địa hình có
thể dùng lại. Mặt cắt dùng các tile DEM đã có trong Bronze. Đoạn nằm ngoài
phạm vi được phủ DEM có cờ chất lượng và khoảng trống trong mặt cắt cao độ.
Để đối chiếu với dữ liệu đo hành trình, chuẩn bị CSV có
`road_edge_id,highway_class,observed_at,distance_m,duration_s`, rồi chạy lệnh:

```bash
PYTHONPATH=src .venv/bin/python tools/routing/calibrate_speed.py measured_roads.csv \
  --cutoff 2025-07-01T00:00:00Z --minimum-edges 5
```

Script trả tốc độ theo lớp và MAE trên các cạnh giữ riêng để đánh giá. Kiểm
cỡ mẫu và sai số trước khi dùng các giá trị này trong cấu hình.

## 2. Chạy kịch bản gián đoạn

Đưa CSV/GeoJSON có nguồn và thời hiệu vào `s3://staging/road-status/inbox/`,
rồi trigger `road_status_ingest` với conf. Thay URI và checksum theo file
đã upload.

```json
{"object_uri":"s3://staging/road-status/inbox/reports.csv","sha256":"<sha256 của file>"}
```

Báo cáo mơ hồ được giữ để rà soát. Khi đổi graph, gửi `road_version` và bỏ
`object_uri` để chạy ghép lại dữ liệu trạng thái đã nằm trong Bronze.

Để mô phỏng, trigger `gold_road_accessibility` với `road_edge_id` đã ghi trong
Road version hoặc `crossing_ids` của cầu, ngầm đã nhận diện.

```json
{"mode":"scenario","vehicle_profile_id":"car","close_edge_ids":["<road_edge_id>"]}
```

DAG Gold nghe asset `road_status_updated` sau commit. Đầu nối
`flood_assessment_updated` cần pipeline Gold đánh giá lũ có publish snapshot
đã audit kèm `assessment_set_id`. Mô phỏng gián đoạn và xử lý báo cáo đường
chạy được độc lập với đầu nối khí tượng.

Dùng `operational_replay` nếu có phiên bản graph, profile, điểm nối và bằng
chứng đã khả dụng ở `as_of`. Dùng `retrospective` để phân tích sự kiện cũ
với graph hiện nay và báo cáo đến sau. Một điểm chỉ bị đánh dấu có thể cô lập
khi baseline có đường tới nhóm đích và kịch bản làm mất kết nối. Nếu còn
đường tới biên chưa khảo sát, kết quả được giữ ở trạng thái chưa xác định.

## 3. Xem bản đồ tuyến và độ cao

Sau khi có một kịch bản đã audit, chạy từ thư mục project với Polaris và
MinIO hoạt động:

```bash
PYTHONPATH=src .venv/bin/python -m flashflood_data.serving.routing.server
```

Mở [panel định tuyến](http://127.0.0.1:8099/), chọn kịch bản và hai điểm.
Panel hiển thị các tuyến baseline, tuyến xét gián đoạn/nguy cơ, ETA ước tính,
biểu đồ cao độ và khả năng tiếp cận theo nhóm đích. Dùng `scenario_id` để
tra đúng kết quả trong `gold.road_scenario`,
`gold.road_disruption_scenario` và `gold.settlement_accessibility`.
