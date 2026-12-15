# Kế hoạch hiệu chỉnh tốc độ theo mặt đường và gợi ý tuyến thay thế

**Mục tiêu.** Dùng tag `surface` để hiệu chỉnh ETA ô tô, hiển thị tỷ lệ đường qua vùng núi cùng độ phủ và tìm một tuyến thay thế có lợi ích địa hình đo được khi dữ liệu cho phép.

**Thiết kế.** Silver tiếp tục tạo hồ sơ thời gian theo chiều bằng DAG `silver_road_routing_profile`. Serving tìm tuyến theo yêu cầu trên mạng đường và trạng thái của cùng kịch bản hoặc release. Các tuyến được so sánh với cùng điểm đi, điểm đến, hồ sơ xe và thời điểm đánh giá.

**Thành phần.** OpenStreetMap, Copernicus DEM, UNEP-WCMC, Spark, Iceberg, Airflow và API định tuyến hiện có. [Contract đường Silver](../../schema_contract/data.md) · [Runbook định tuyến](../../runbooks/road_routing_accessibility.md)

## Dữ liệu đã kiểm tra ngày 11/12/2026

Phạm vi thống kê là graph định tuyến ghim trong risk release `PUBLISHED`, `road-6f0fce19456259cfe362`. Đây là phạm vi của graph, gồm cả đường vòng ngoài các basin Sơn La dùng cho đánh giá lũ.

| Dữ liệu | Kết quả | Ý nghĩa khi triển khai |
| --- | --- | --- |
| `silver.dim_road_edge` | 201.339 cạnh, 31.190,8 km. Có `surface` ở 20.883 cạnh, tương đương 19,3% chiều dài. | ETA vẫn dựa chủ yếu vào tốc độ theo loại đường. Báo số km bị tác động khi bật hệ số. |
| Tag `surface` phổ biến | `unpaved` 3.352,88 km, `asphalt` 2.112,76 km, `concrete` 497,78 km, `gravel` 3,95 km. | Cần quy tắc riêng cho `unpaved` vì đây là nhãn tổng quát và chiếm phần lớn nhóm mặt đường có thể bị giảm tốc. Giữ các giá trị không hợp lệ như `residential` ở nhóm chưa xác định. |
| `silver.road_edge_terrain` từ UNEP-WCMC | 145.003 cạnh có giá trị, tất cả có `mountain_fraction = 1`. Còn 56.336 cạnh không có phân loại. Độ phủ tính theo chiều dài là 79,4%, khoảng 6.414,28 km chưa phân loại. | Có thể mô tả độ phủ. Tập đường đã phân loại chưa có chiều dài được xác nhận là ngoài núi. Xếp hạng theo tỷ lệ này sẽ dễ ưu tiên đoạn thiếu dữ liệu. |
| Kiểm tra raster nguồn | GeoTIFF có `NoData=255`. Mẫu hộp tọa độ `102.8,20.4,105.3,22.4` chỉ có lớp 3–7 trong các pixel hợp lệ. | Giữ `NoData` là chưa phân loại trong phép tính đường. Chỉ xác nhận vùng ngoài núi khi có căn cứ về mặt nạ đất liền và quy ước của raster. [Dữ liệu gốc UNEP-WCMC](https://resources.unep-wcmc.org/products/9613e454c5b54b2b85627ca6c8a658d5) |
| Độ dốc dọc đường từ DEM | 93,8% tổng chiều dài được hỗ trợ tính độ dốc. 125.096 cạnh có P95 theo từng chiều và độ phủ cạnh từ 80%. Ở ngưỡng thử 8%, có 48.995 cạnh chiều thuận và 44.484 cạnh chiều ngược đạt ngưỡng. | Có thể thử tìm tuyến **ít đoạn dốc hơn theo DEM**. Đây là tiêu chí mô tả địa hình. Xác nhận đường đi được dựa vào trạng thái của release hoặc kịch bản. |
| `silver.road_edge_travel_profile` | 402.678 chiều trong hồ sơ `car`, có 401.629 chiều ở trạng thái `allowed` và có ETA. | Có mạng để chạy thử. Kết quả vẫn phụ thuộc quyền đi theo chiều, dữ liệu ETA và ảnh hưởng của từng release. |

Có thể kiểm tra lại bằng Trino trên đúng `road_version` đã ghim.

```sql
SELECT coalesce(surface, '(unknown)') AS surface_type,
       count(*) AS edge_count, round(sum(length_m) / 1000, 2) AS km
FROM lakehouse.silver.dim_road_edge
WHERE road_version = 'road-6f0fce19456259cfe362'
GROUP BY 1 ORDER BY km DESC;

SELECT count_if(mountain_fraction = 1) AS all_mountain,
       count_if(mountain_fraction < 1) AS has_verified_non_mountain_part,
       count_if(mountain_fraction IS NULL) AS unclassified,
       round(sum(road_length_m * dem_coverage_fraction) / sum(road_length_m), 3) AS dem_coverage
FROM lakehouse.silver.road_edge_terrain
WHERE road_version = 'road-6f0fce19456259cfe362';
```

## 1. Công bố ETA ô tô có hiệu chỉnh `surface`

- [ ] Thêm `surface_adjustments` dưới `vehicle_profiles.car` trong `config/pipelines/silver/road_routing_profile.yaml`. Dùng hồ sơ giả định có định danh `son_la_surface_assumed_v1`. Chỉ khai báo nhóm giảm tốc để các tag còn lại giữ ETA cơ sở. Nhận diện riêng tag thiếu hoặc chưa được hỗ trợ trong báo cáo độ phủ.

  ```yaml
      surface_adjustments:
        compacted: {speed_factor: 0.90, source: son_la_surface_assumed_v1}
        fine_gravel: {speed_factor: 0.90, source: son_la_surface_assumed_v1}
        gravel: {speed_factor: 0.80, source: son_la_surface_assumed_v1}
        unpaved: {speed_factor: 0.85, source: son_la_surface_assumed_v1}
        ground: {speed_factor: 0.65, source: son_la_surface_assumed_v1}
        dirt: {speed_factor: 0.65, source: son_la_surface_assumed_v1}
        earth: {speed_factor: 0.65, source: son_la_surface_assumed_v1}
  ```

- [ ] Dùng lại `build_direction()` trong `src/flashflood_data/pipelines/silver_road_routing_profile/speed.py`. Spark đang lấy `surface` từ tag OSM và có giá trị dự phòng từ cạnh Silver. `adjusted_travel_time_s` bằng thời gian cơ sở chia `speed_factor`. Các điều kiện về quyền truy cập và chiều đi vẫn áp dụng. Hệ số `unpaved=0.85` là giả định riêng cho nhóm vật liệu chưa chi tiết.
- [ ] Bổ sung ca kiểm tra trong `tests/unit/pipelines/silver_road_routing_profile/test_profiles.py`. Cùng một cạnh có ETA cơ sở 120 giây, `gravel` phải cho 150 giây, `asphalt` hoặc tag thiếu phải giữ 120 giây, còn chiều bị cấm phải có ETA `NULL`. Không bật cấu hình `smoothness_adjustments` ở giai đoạn này.
- [ ] Chạy `silver_road_routing_profile` với `road_version` cũ. Đối chiếu `terrain_version` được dùng lại, `routing_profile_version` mới và số chiều mỗi hệ số làm thay đổi ETA. So tổng thời gian các tuyến mẫu và báo số tuyến đổi đường. ETA mới mang nhãn giả định trong hồ sơ khóa luận. Với Gold release, đồng bộ `kg_graph_sync` với hồ sơ mới rồi chạy `gold_impact_and_publish` cho khung giờ cần công bố. Giữ release cũ để replay theo phiên bản đã ghim.

## 2. Tính tuyến thay thế trong Serving

- [ ] Giữ thông tin vùng núi từ `silver.road_edge_terrain` và `RoutingService._summarize_terrain()` trong `src/flashflood_data/serving/routing/api.py`. Hiển thị song song tỷ lệ vùng núi trên phần có phân loại và phần chiều dài chưa phân loại. Đặt nhãn để người xem phân biệt thông tin địa hình với báo cáo ngập, sạt lở và đóng đường.
- [ ] Thử chế độ **ít đoạn dốc hơn theo DEM** nếu tuyến chính có đoạn dốc hoặc tỷ lệ vùng núi từ 80% với độ phủ phân loại từ 80%. Tải P95 độ dốc theo chiều và độ phủ DEM bằng `terrain_version` đã ghim. Trong chế độ thử nghiệm, một phần cạnh được tính vào mét chiều dài trên các cạnh dốc khi P95 theo hướng đi từ 8% và cạnh có độ phủ DEM từ 80%. Phần thiếu dốc được cộng vào chiều dài chưa xác định. Ngưỡng P95 dùng để gắn nhãn theo chiều cạnh, và thống kê tổng hợp chiều dài đi qua các cạnh được gắn nhãn.
- [ ] Mở rộng `src/flashflood_data/serving/routing/graph.py` để lượt Dijkstra phụ nhận chi phí theo cung. Dùng lại các chiều đường được phép và hệ số thời gian theo trạng thái hiện có. Chi phí thử là `thời gian đã áp điều kiện đường + beta × số mét đi trên cạnh dốc`, với `beta` lần lượt `0.10` và `0.30` giây/mét. Tính chiều dài từ phần cạnh thực sự đi qua, kể cả khi điểm nối nằm giữa cạnh. ETA trả cho người dùng lấy từ thời gian di chuyển, bỏ phần cộng thêm để xếp hạng.
- [ ] Lọc phương án theo `ordered_edge_refs`. Chỉ hiện tuyến khác nếu cả hai tuyến có ETA, phương án phụ khác tuyến chính, giảm ít nhất 100 m và ít nhất 10% chiều dài trên các cạnh dốc, mất thêm tối đa 15 phút, có độ phủ DEM của tuyến từ 80%, và không tăng chiều dài chưa xác định so với tuyến chính. Các giá trị này là thông số thử nghiệm phục vụ so sánh. Nếu cả hai lượt sinh phương án trùng nhau, chỉ trả về một phương án. Nếu không đạt, trả lý do `NO_DISTINCT_ALTERNATIVE`, `NO_MEASURABLE_IMPROVEMENT`, `INSUFFICIENT_TERRAIN_COVERAGE` hoặc `ETA_UNAVAILABLE` để UI giải thích.
- [ ] Tích hợp trước vào `POST /api/v1/routing/compare` cho cùng `scenario_id`. Giữ ba kết quả hiện có và thêm `alternative` cùng lý do khi thiếu phương án. Cập nhật `web/road_routing/app.js` và `web/road_routing/index.html` để hiện ETA, chênh thời gian, số mét trên cạnh dốc, độ phủ và các đoạn có báo cáo tác động. Nếu tuyến chính không có đường sau khi xét tác động, giữ kết quả không xác minh được tuyến. Tuyến dự phòng dùng cùng phạm vi AOI và mọi chặn đường của kịch bản.
- [ ] Khi nối vào dashboard live/replay theo release, dùng `ReleaseRoadService` trong `src/flashflood_data/serving/routing/release.py` để dựng trạng thái cạnh cho `release_id`, `target_time` và `vehicle_profile_id`. Chỉ đưa các chiều `ELIGIBLE` vào phép tìm đề xuất sơ tán. Dùng lại hàm tìm tuyến, ghim cùng điểm nối và hồ sơ thời gian từ manifest. Serving tính đường đi khi nhận yêu cầu.
- [ ] Kiểm thử graph mẫu trong `tests/unit/pipelines/gold_road_accessibility/test_accessibility.py` hoặc test đồ thị kế bên. Tuyến A nhanh qua cạnh dốc và tuyến B vòng 6 phút nhưng ít cạnh dốc phải trả B là phương án phụ. Nếu B đi qua một chiều đã bị release loại ở basin khác thì không xuất B. Kiểm tra riêng cạnh không có DEM, trường hợp cả hai chi phí chọn cùng tuyến, điểm nối nằm giữa cạnh và trường hợp vượt giới hạn thời gian. Chạy thử các cặp bản – điểm sơ tán đã xác minh trên dữ liệu hiện có và ghi số cặp có phương án, thời gian xử lý và lý do khi không có phương án.

## Điều kiện để gợi ý đúng nghĩa “ít qua vùng núi”

- [ ] Đối chiếu metadata nguồn với các ô `255` ở vùng đất liền đã biết và vùng ngoài miền phân loại. Nếu chưa xác minh được đây là vùng ngoài núi theo định nghĩa nguồn, giữ trạng thái chưa phân loại. Có thể đánh giá một nguồn phân vùng khác có đủ cả lớp núi và ngoài núi bằng cùng test độ phủ trước khi chọn.
- [ ] Chỉ bật chế độ `less_mountain` khi lớp đã kiểm chứng có chiều dài ngoài núi dương trên mạng định tuyến và có cặp tuyến mẫu thật sự khác nhau. So **chiều dài qua núi**, đồng thời yêu cầu độ phủ phân loại vùng núi đủ cao và chiều dài chưa phân loại không tăng. Nếu lớp mới vượt qua bước kiểm tra, công bố `terrain_version` mới bằng pipeline hiện có rồi xây lại hồ sơ đường tương ứng. Trong giai đoạn dùng DEM, nhãn phương án là **“Ít đoạn dốc hơn theo DEM”**.

**Kiểm thử tập trung.** Chạy `.venv/bin/pytest -q tests/unit/pipelines/silver_road_routing_profile tests/unit/pipelines/gold_road_accessibility tests/unit/pipelines/gold_impact/test_release_road_states.py`, rồi kiểm tra hình học và số liệu hiển thị bằng panel trong runbook. Tiêu chí nghiệm thu là hồ sơ mặt đường có thể tái lập, phương án phụ có lợi ích đo được, và không sử dụng chiều đã bị loại trong giờ đánh giá.

## Kết quả triển khai ngày 11/12/2026

Run `surface_v1_sonla_20261211` công bố snapshot hồ sơ thời gian
`8861195486263346760`, dùng lại snapshot địa hình `753920233782181212`.
Trino xác nhận 14.280 trong 402.678 chiều của hồ sơ mới có thời gian điều
chỉnh lớn hơn thời gian cơ sở. Run `kg_surface_v1_sonla_20261211` xác nhận
graph `kg-c26491c2bcf1dae611f3b1b9079f1e46683c3dd213804ae2ca08c7ccd02ac37c`
ở trạng thái `READY` với cả hai snapshot đã ghim.

API và panel đã có phương án ít đoạn dốc hơn theo DEM. Bộ kiểm thử dùng
graph có đường vòng, chiều đường bị loại trong release và cạnh có độ phủ
khác nhau. Phiên bản điểm nối hiện tại có 161 điểm dân cư đã ghép với graph
và chưa có điểm sơ tán đã xác minh nào ghép được. Vì vậy phép kiểm tra tuyến
tới điểm sơ tán bằng dữ liệu thật cần thêm đầu vào khảo sát cho Silver.
