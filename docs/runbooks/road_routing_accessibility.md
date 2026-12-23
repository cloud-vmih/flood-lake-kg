# Chạy định tuyến và mô phỏng cô lập

Luồng routing có hồ sơ địa hình, tốc độ ước tính theo loại đường, điểm tiếp cận
và kịch bản gián đoạn. [Kế hoạch và sơ đồ DAG](../superpowers/plans/2026-12-03-road-routing-terrain-accessibility.vi.md)

[Kiểm tra độ phủ Sơn La, ghim A/B và so sánh theo xã](road_coverage_son_la.md)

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
lại riêng `silver_road_routing_profile`. Mạng đường và hồ sơ địa hình có thể
dùng lại. Mặt cắt dùng các tile DEM đã có trong Bronze. Đoạn nằm ngoài
phạm vi được phủ DEM có cờ chất lượng và khoảng trống trong mặt cắt cao độ.

Hồ sơ ô tô dùng bộ giả định `son_la_surface_assumed_v1`. Tốc độ nhân `0,90`
với mặt đầm chặt hoặc sỏi mịn, `0,85` với `unpaved`, `0,80` với sỏi và
`0,65` với đường đất. Đường nhựa, bê tông và các tag chưa có hệ số giữ tốc độ
cơ sở. Hồ sơ giữ ETA trước và sau hiệu chỉnh cùng `adjustment_sources` để
đối chiếu. Với `smoothness` là `intermediate`, `bad`, `very_bad`, tốc độ
nhân lần lượt 0,95, 0,80 và 0,60. Nếu DEM phủ ít nhất 80%, mỗi điểm phần trăm
dốc lên P95 theo chiều đi tăng 2% thời gian, tối đa 30%.
[Xem độ phủ, ghim bổ sung và kiểm tra kết nối](road_access_study/README.md). Các hệ số phục vụ
phép so sánh trong khóa luận và đang chờ số liệu ô tô thực địa.

Để dùng hồ sơ ETA mới trong risk release, đồng bộ `kg_graph_sync` sau khi
Silver công bố thành công. Graph ghim đúng snapshot địa hình mà hồ sơ ETA
đã dùng. Sau đó công bố Impact với graph mới cho khung giờ cần xem.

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

## 4. Đọc trạng thái và so sánh tuyến theo risk release

Bản đồ chính ở [dashboard](http://127.0.0.1:8097/) có tab **Định tuyến**.
Chọn một mốc đã công bố rồi chọn điểm A và B. Web vẽ tuyến ngay trên bản đồ
lưu vực và xóa kết quả trước khi chuyển sang release khác. Compose chạy
service `dashboard-routing` nội bộ để phục vụ tab này.

Bật thêm Trino với `make query-up`, rồi chạy server ở bước 3. Server
dùng `http://127.0.0.1:8083` cho Trino. Có thể đổi bằng `--trino-url`.
Dùng ID từ task `publish_release` của `gold_impact_and_publish` và giờ đích
của release.

```bash
curl --get http://127.0.0.1:8099/api/v1/routing/release-road-states \
  --data-urlencode "release_id=<release_id>" \
  --data-urlencode "target_time=<target_time_ISO_8601>" \
  --data-urlencode "vehicle_profile_id=car" \
  --data-urlencode "limit=1000" \
  --data-urlencode "offset=0"
```

Gửi tiếp `offset=next_offset` đến khi API trả `null`. Kết quả gồm tổng số
chiều đường trong graph của profile, `routing_status`, cờ loại, trạng thái
hiện trường và bằng chứng coverage theo chiều. API phân biệt cảnh báo lưu vực
với các lý do chặn đường. Một chiều không có dòng ngoại lệ vẫn đủ điều kiện
đi qua khi artifact xác nhận coverage. Chiều cấm sẵn bởi hướng
đường hoặc quy tắc truy cập của profile nằm ngoài tập chiều ứng viên.

Kết quả tái hiện trạng thái lúc release được công bố. Khi một release
operational hết hạn, `is_stale=true` để dashboard tránh dùng làm trạng
thái live. Chọn kịch bản qua `scenario_id` khi dùng panel ở chế độ kịch bản.
Mở panel với `/?release_id=<release_id>&target_time=<giờ UTC ISO-8601 có đuôi Z>&vehicle_profile_id=car`
để chọn khu dân cư và điểm sơ tán đã xác minh từ snapshot của release.
API `POST /api/v1/routing/release-compare` nhận `release_id`, `target_time`,
`vehicle_profile_id`, `origin` và `destination`. `origin` và `destination`
là ID các điểm nối trong `silver.road_access_point`. Các phương án dùng
trạng thái của cùng giờ đích. Chính sách `minimize_basin_warning_distance_v1`
ưu tiên giảm quãng đường qua lưu vực **Ưu tiên rà soát**, sau đó giảm tổng quãng
đường qua các lưu vực cảnh báo, rồi mới xét ETA. Vì vậy, tuyến có thể đi qua
nhiều lưu vực cảnh báo khi đó là đường duy nhất tới đích. Cạnh được phép đi
qua cảnh báo có trạng thái `BASIN_WARNING` từ API. Đường đóng đã xác nhận,
đoạn thuộc vùng ngập đã xác minh và đoạn thiếu dữ liệu vẫn bị loại.
API trả `warning_distance_m` và `priority_review_distance_m` trên mỗi phương án,
tính theo phần đường thực sự giao với các polygon cảnh báo của release.
Danh mục `reviewed_points_path` cần có điểm sơ tán đã xác minh và ghép được
vào mạng đường để panel hiện lựa chọn điểm đến.

Trong dashboard, có thể tìm điểm dân cư hoặc công trình theo tên trong danh
sách, hoặc ghim điểm trực tiếp trên bản đồ. Bản đồ hiện tên các điểm gợi ý
khi rê chuột hoặc đưa bàn phím tới điểm. Khi release đã ghim AOI định tuyến,
điểm tự ghim trong AOI có thể nối tới cạnh đủ điều kiện gần nhất kể cả khi
cách hơn 100 m. Với release cũ thiếu AOI đã ghim, bán kính vẫn là 100 m.
Điểm dân cư và công trình đã có điểm nối đã xác minh dùng lại điểm nối đó.
Điểm có tên chưa có điểm nối đủ gần có thể dùng quy tắc ghim của tuyến mô
phỏng. Đoạn nét đứt từ ghim đến mạng đường là khoảng cách đường thẳng, được
ghi riêng với chiều dài và ETA trên mạng đường.

Release dùng `experimental_basin_exclusion_v1` có thể dùng kết quả đánh giá
`experimental` khi dữ liệu và phân loại đều `OK`. Panel ghi **Tuyến mô phỏng**
và cho chọn điểm dân cư hoặc cơ sở đã nối graph làm đích mô phỏng. Danh sách điểm sơ
tán đã xác minh tiếp tục theo đúng nhãn và snapshot gốc. Chiều đường thiếu
ánh xạ, chưa rõ quyền đi hoặc đi qua basin thiếu dữ liệu vẫn giữ trạng thái
chưa xác minh.

Lượt `replay_son_la_experimental_routing` đã công bố lại đủ bốn mốc.
Ở 01:00 ngày 27/07/2025, panel tính được tuyến mô phỏng từ điểm dân cư
Phù Yên tới Bệnh viện Đa khoa khu vực Phù Yên. Chiều dài 219 m và ETA ô tô
ước tính 38 giây. [Mở panel theo release 01:00](http://127.0.0.1:8099/?release_id=risk-release-41cddc13efda9d92abd9ff93bb9275e88d8021c03abf850ebe19b3b0d09c76e1&target_time=2025-07-26T18%3A00%3A00Z&vehicle_profile_id=car)

`alternative` là phương án **ít đoạn dốc hơn theo DEM** nếu tìm được tuyến
khác đủ độ phủ, giảm ít nhất 100 m và 10% chiều dài trên cạnh dốc, thêm tối
đa 15 phút so với tuyến chính. `alternative_reason` giải thích khi thiếu
phương án. Khi chưa tìm được tuyến ít dốc, API thử tìm `detour` bằng cách
ưu tiên các cạnh ngoài tuyến chính. Web chính hiển thị kết quả này với nhãn
**Tuyến vòng**. Nếu cả hai tìm kiếm đều thiếu kết quả, web báo lý do.
Tuyến chính có thể trùng tuyến ngắn nhất khi cùng một cách đi thỏa các tiêu
chí. Với mỗi tuyến vòng, panel hiện chênh lệch chiều dài, ETA và quãng đường
trong vùng cảnh báo khi có số liệu để giải thích giá trị của phương án đó.
Ngưỡng thử nghiệm là P95 độ dốc lên theo chiều từ 8% và độ phủ
DEM cạnh từ 80%. Tỷ lệ vùng núi được hiển thị kèm độ phủ của lớp UNEP-WCMC.
Trong panel kịch bản, lượt tìm tuyến phụ giữ hệ số xếp hạng theo nguy cơ của
lượt chính rồi cộng chi phí địa hình. ETA hiển thị vẫn là thời gian di chuyển
ước tính theo hồ sơ đường và hạn chế tốc độ đã ghi nhận.
Trino đọc snapshot đã ghim theo [Iceberg time travel](https://trino.io/docs/current/connector/iceberg.html#time-travel-queries).

### Release hồi cứu đã kiểm tra

Run `seasonal_surface_impact_20250727T0200_retry` công bố release
`risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51`
cho 02:00 ngày 27/07/2025 theo giờ Sơn La (`2025-07-26T19:00:00Z`). Release
ghim hồ sơ ETA theo mặt đường và snapshot địa hình dùng để so sánh tuyến.
Trino ghi nhận 90 basin có phơi nhiễm tiềm năng và 2 basin hạ lưu cần rà soát.
Assessment dùng ngưỡng `experimental`, vì vậy cả 401.685 chiều đường đều
thiếu bằng chứng đủ điều kiện cho định tuyến nghiêm ngặt. Phiên bản điểm nối
có 161 điểm dân cư và chưa có điểm sơ tán đã xác minh ghép được vào graph.
Kiểm thử HTTP đọc được trang đầu và trang cuối của trạng thái cạnh, cùng danh
sách 161 điểm nối. Yêu cầu thử giữa hai điểm dân cư trả `NO_VERIFIED_ROUTE`
và tham chiếu đúng `terrain_version` của hồ sơ.
