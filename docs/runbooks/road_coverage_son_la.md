# Kiểm tra định tuyến mô phỏng tại Sơn La

[Kết quả bổ sung địa danh, rà soát điểm và phân tích WorldPop](road_access_study/README.md). Số liệu 26/75 xã và hồ sơ ETA bên dưới thuộc bản công bố trước khi bổ sung.

[Bảng kết quả 75 xã, phường](road_coverage_20250727_0100.csv) · [Cách chạy các DAG](road_routing_accessibility.md)

Đo ngày 16/12/2026 với bản phát lại CURRENT 3 giờ tại **01:00 ngày 27/07/2025** (UTC+7), hồ sơ ô tô, chính sách mặc định, không xét giờ tiếp theo. Bản phát lại dùng mạng `road-6f0fce19456259cfe362` và OSM Geofabrik Việt Nam ngày 27/09/2026. Đây là phép mô phỏng với hạ tầng của snapshot, không thể hiện chính xác tình trạng đường thực địa năm 2025.

## Mạng đường

Đo trong ranh 75 xã, phường của tỉnh, cắt đường theo polygon ở EPSG:32648. Khi tìm đường vẫn giữ phần mạng mở rộng ngoài tỉnh để xét đường vòng. Mỗi đoạn tính một lần theo chiều dài, kể cả đường hai chiều.

| Chỉ số | Kết quả |
|---|---:|
| Chiều dài các lớp đường ô tô trong OSM gốc | 16.360,01 km |
| Phần thiếu khi so từng mã way giữa OSM và Silver | 0,92 km (0,0056%) |
| Tổng đường Silver, gồm cả lớp ngoài mẫu đối chiếu | 16.359,49 km |
| Có ít nhất một chiều đi được theo hồ sơ ô tô cơ sở | 16.358,31 km |
| Có ít nhất một chiều đủ điều kiện tại mốc replay | 16.137,20 km |
| Xã, phường có đường đủ điều kiện | 75/75 |
| Chiều dài chưa có thông tin mặt đường | 79,07% |
| Độ phủ DEM / phân loại vùng núi theo chiều dài | 94,92% / 93,09% |

Mẫu so sánh dùng `default_allowed_classes` trong [cấu hình ô tô](../../config/pipelines/silver/road_routing_profile.yaml), bỏ vùng `area=yes`. Khoảng 1.715 km `track` cùng lối bộ và đường mòn nằm ngoài mẫu này. Cộng phần hụt dương từng `osm_way_id`, không để đoạn dư bù đoạn thiếu. Có 7 mã way trong mẫu không khớp mã Silver. Phép đo kiểm tra mức giữ lại so với chính nguồn OSM, chưa đo đường thực tế bị thiếu trong OSM. Cần danh mục giao thông độc lập để kết luận tỷ lệ đó.

## Khả năng tiếp cận

| Dữ liệu trong tỉnh | Có trong nguồn | Đã nối vào mạng | Chưa nối |
|---|---:|---:|---:|
| Điểm dân cư | 70 | 47 | 23 (32,86%) |
| Công trình các loại | 105 | 73 | 32 (30,48%) |
| Trong đó có cơ sở y tế | 22 | 16 | 6 (27,27%) |
| Trong đó có đối tượng gắn loại shelter | 2 | 1 | 1 (50%) |

- 70 mã điểm dân cư đều khớp PBF gốc, gồm 47 village, 12 hamlet, 9 town và 2 city. Trong 23 điểm chưa ghép, 12 vượt khoảng cách và 11 có nhiều đoạn gần ngang nhau. Trong 32 công trình chưa ghép, 17 ở xa và 15 mơ hồ. Cả 6 cơ sở y tế chưa ghép đều mơ hồ.
- 41 xã, phường chưa có điểm dân cư thuộc bốn nhóm này. Thêm 8 nơi có điểm nhưng chưa ghép được điểm nào. Tổng cộng 49/75 (65,33%) thiếu điểm xuất phát có sẵn. Ghim tự chọn hỗ trợ khảo sát từng vị trí, chưa khắc phục thiếu dữ liệu đầu vào cho tính toán tự động.
- Duyệt ngược đồ thị có hướng từ 16 cơ sở y tế đã ghép trong tỉnh. Giữ chiều đường, điểm cắt giữa cạnh và tập chiều đường bị loại theo bản công bố. Cả **47/47** điểm dân cư đã ghép tới được ít nhất một cơ sở. Chỉ tính điểm có tên ở cả hai đầu thì **41/41** tới được ít nhất một trong 15 cơ sở có tên.
- Trên toàn mạng, khoảng **2,31%** chiều dài trong tỉnh không nối được tới cơ sở y tế ở điều kiện cơ sở. Tỷ lệ này là **4,44%** tại mốc replay, tương đương khoảng 727 km. Mẫu số gồm cả chiều dài đoạn bị loại. Chỉ cần đi được theo một chiều tới một cơ sở. Một số đoạn bị loại do thiếu bằng chứng về trạng thái đường. Không thể quy toàn bộ phần thiếu cho ngập hay cô lập ngoài thực địa.
- **Chưa có điểm sơ tán đã xác minh** trong bộ điểm. Tuyến đến cơ sở y tế, công trình hoặc ghim do người dùng chọn là kết quả mô phỏng. Các tỷ lệ trên không đo phần trăm dân số có thể sơ tán hay sức chứa điểm đến.

| Nơi cần rà soát | Thiếu đường tới y tế ở điều kiện cơ sở | Thiếu tại mốc replay |
|---|---:|---:|
| Kim Bon | 35,37% | 94,17% |
| Ngọc Chiến | 0,56% | 89,80% |
| Tân Phong | 40,27% | 87,04% |
| Phiêng Cằm | 34,75% | 34,75% |

Có 7/75 xã, phường trên 10% chiều dài đường chưa có tuyến đến y tế ở giờ này. Ưu tiên kiểm tra nút nối, chiều đường và vị trí lối vào cơ sở ở các xã có tỷ lệ thiếu cao ngay trên mạng cơ sở. Với các xã chênh lệch lớn theo giờ, kiểm tra các chiều đường bị loại cùng lý do và độ phủ trạng thái ở đúng release. Bổ sung điểm dân cư, cổng cơ sở và điểm sơ tán đã kiểm chứng trước khi dùng số liệu để đánh giá diện rộng.

CSV dùng `eligible_km` cho chiều dài có ít nhất một chiều hợp lệ và `reachable_healthcare_km` cho phần tới được cơ sở y tế. Hai cột `missing_healthcare_pct` và `baseline_missing_healthcare_pct` dùng cùng mẫu số `road_km`. Cạnh qua ranh xã đồng thời có điểm cắt được tính theo tỷ lệ phần cạnh nối được. Đếm điểm theo vị trí nguồn, kể cả khi điểm nối trên đường nằm ở xã bên cạnh. Các cột `*_count` và `*_snapped` lần lượt là số điểm nguồn và số đã ghép.

## Cách chọn tuyến và ghim

1. [API](../../src/flashflood_data/serving/routing/release.py) đọc đúng phiên bản đường, hồ sơ tốc độ, điểm tiếp cận, địa hình và trạng thái của release. [Thuật toán Dijkstra](../../src/flashflood_data/serving/routing/graph.py) chạy trên đồ thị đường có hướng trong bộ nhớ. KG cung cấp quan hệ tác động thông qua kết quả đã công bố.
2. Tuyến đối chứng tối thiểu hóa quãng đường và tránh đoạn đã xác nhận đóng. Tuyến chính loại cả hướng thiếu căn cứ hoặc bị loại theo chính sách. Khi cảnh báo chỉ đến từ lưu vực, mặc định ưu tiên giảm chiều dài trong vùng ưu tiên rà soát, sau đó giảm chiều dài qua tất cả vùng cảnh báo, rồi giảm thời gian dự kiến. Chính sách nghiêm ngặt loại luôn các hướng qua vùng cảnh báo. Khi thiếu ETA, hệ thống có thể so theo chiều dài và ưu tiên tuyến ít phơi nhiễm hơn.
3. ETA cộng thời gian theo phần cạnh thực đi. Tốc độ ô tô giả định theo lớp đường, giới hạn theo OSM nếu có và điều chỉnh theo mặt đường cùng trạng thái đi lại. Trên toàn phạm vi routing có 14.280 chiều có thời gian điều chỉnh khác thời gian nền. Chưa bật hệ số riêng cho độ phẳng và dốc lên. Chưa có tốc độ đo thực địa.
4. [Tuyến phụ](../../src/flashflood_data/serving/routing/terrain.py) xét dốc lên P95 từ 8% và độ phủ DEM từ 80%. Thuật toán thử giảm dốc khi có đoạn dốc hoặc tỷ lệ miền núi lớn. Mục tiêu là giảm ít nhất 100 m và 10% đường dốc, tăng tối đa 15 phút. Nếu chưa có tuyến đạt, hệ thống thử đường vòng ít trùng. Đường vòng chưa chắc ít dốc hơn.
5. Trong **So sánh tuyến**, chọn A/B từ danh sách hoặc bấm nút ghim rồi bấm trên bản đồ. Có thể kết hợp hai cách. [Xử lý ghim](../../src/flashflood_data/serving/routing/pins.py) dùng đường thuộc hồ sơ xe và lớp cho phép, tránh ghép tự do vào cầu, hầm, đường khác tầng và lớp cần lối vào cụ thể. Từ chối nếu xa hơn 100 m hoặc hai ứng viên chênh nhau tối đa 3 m. Ghim được ghép trước khi xét trạng thái đóng đường. Việc tách cạnh chỉ có hiệu lực trong yêu cầu hiện tại. Độ dài và ETA không gồm phần từ ghim tới đường.
6. Danh sách trên toàn vùng routing có 161 điểm dân cư và 100 công trình. Có 23 điểm dân cư và 52 công trình thiếu tên nguồn. Dashboard xếp các điểm này cuối danh sách, hiển thị loại và tọa độ nối đường. Trong ranh tỉnh, 97/105 vị trí công trình là điểm đại diện lấy từ hình học của đối tượng, 8 là điểm gốc. Điểm đại diện không nhất thiết là cổng vào. [Bộ đọc Silver](../../src/flashflood_data/pipelines/silver_road_access_points/reader.py) còn sinh 345 nút biên cho toàn mạng, các nút này không có trong danh sách A/B.

## Chạy lại phép đo

Chạy tại thư mục gốc với Docker profile `query` và môi trường Python địa không gian của dự án. Lệnh sao chép PBF bên dưới dùng đúng object Raw của lần kiểm tra này. Bỏ qua bước sao chép nếu đã có file tương ứng. Thay đồng thời release và giờ UTC khi kiểm tra mốc khác. Mã chỉ đọc lakehouse.

```bash
work=dataset/.routing-check
mkdir -p "$work"
docker compose --profile query exec -T dashboard-routing python - > "$work/vietnam.osm.pbf" <<'PYTHON'
import shutil, sys
from flashflood_data.serving.routing.server import RoutingService, PyArrowS3ObjectStore
fs = PyArrowS3ObjectStore.from_settings(RoutingService().runtime.settings).filesystem
path = "raw/static/geofabrik_vietnam_snapshot/snapshot/country=vietnam/snapshot=latest_resolved/geofabrik-osm-20260927-pbf/vietnam-20260927.osm.pbf"
with fs.open_input_stream(path) as f:
    shutil.copyfileobj(f, sys.stdout.buffer, 2**20)
PYTHON

release=risk-release-41cddc13efda9d92abd9ff93bb9275e88d8021c03abf850ebe19b3b0d09c76e1
docker compose --profile query exec -T dashboard-routing python - "$release" 2025-07-26T18:00:00Z \
  < tools/routing/export_release.py > "$work/release.zip"

.venv/bin/python tools/routing/extract_osm_reference.py \
  "$work/vietnam.osm.pbf" "$work/reference.parquet"

PYTHONPATH=src .venv/bin/python tools/routing/check_release_coverage.py \
  "$work/release.zip" "$work/reference.parquet" --pbf "$work/vietnam.osm.pbf" \
  --communes-csv "$work/communes.csv"
```

Có thể dùng lại Parquet đối chiếu khi giữ nguyên file OSM và ranh tỉnh. Khi thay đổi hồ sơ lớp đường, dùng đúng cấu hình tương ứng với bản công bố.
