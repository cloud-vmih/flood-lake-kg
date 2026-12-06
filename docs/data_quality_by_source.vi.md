# Tra cứu Data Quality theo nguồn dữ liệu

Tài liệu này mô tả các kiểm tra trong pipeline từ Landing đến Silver, đơn vị bị
loại khi vi phạm và nơi tra bằng chứng. Xem [runbook DQ](runbooks/data_quality_and_quarantine.md)
để audit, retry hoặc chạy lại một object.

## 1. Cách đọc kết quả

| Mức | Tác động | Nơi tra |
| --- | --- | --- |
| `fatal` | Chặn object hoặc kết quả cả batch, tùy phạm vi của rule. Ví dụ file hỏng chặn object, graph có vòng chặn kết quả topology. | `meta.quality_results`, log task và `quarantine.rejected_objects` khi pipeline ghi lỗi cấp object. |
| `reject` | Loại bản ghi cụ thể như một feature, một raster slice hoặc một dòng kết quả theo basin. Phần đạt vẫn có thể được ghi. | `quarantine.rejected_rows` và `meta.quality_results`. |
| `warning` | Giữ dữ liệu với bằng chứng chất lượng. Một số pipeline giữ bản ghi nhưng để trường thiếu tin cậy là `null`. | `meta.quality_results` và cờ chất lượng của bảng đích. |

Landing kiểm định dạng, khả năng đọc, kích thước và checksum theo policy của
nguồn. File không đạt cổng kiểm tra bị chặn trước khi đăng ký là Raw khả dụng.
Bronze kiểm lại object trước khi parse. Lỗi kết nối, timeout hoặc lỗi commit
được xử lý theo luồng retry vận hành. [Policy Landing](../config/quality/raw_landing.yaml) ·
[Phân biệt lỗi dữ liệu và lỗi vận hành](runbooks/data_quality_and_quarantine.md#1-ý-nghĩa-trạng-thái)

## 2. Dữ liệu tĩnh

Bronze vector kiểm khóa, kiểu hình học và bbox từng feature. Hình học sửa được có
thể được giữ với warning, còn geometry hoặc key lỗi có thể bị loại riêng. Bronze
raster đọc header, kiểm CRS và band, rồi ghi metadata và URI vào
`bronze.raster_coverage`. Pixel nằm trong file Raw và được đọc khi Silver tính
đặc trưng. [Policy Bronze static](../config/quality/bronze_static.yaml) ·
[Parser Bronze static](../src/flashflood_data/pipelines/static_bronze/parsers.py)

| Nguồn | Bronze kiểm gì? | Silver kiểm gì và xử lý ra sao? |
| --- | --- | --- |
| **HydroBASINS L12** | Polygon/MultiPolygon, CRS, `HYBAS_ID`, khóa và bbox. | `silver_basin_topology` kiểm diện tích dương, khóa duy nhất, graph không có vòng và các basin hạ lưu nội bộ phải tồn tại. Lỗi graph chặn publish topology. Lệch diện tích hoặc gợi ý thứ tự `SORT` bất nhất thì ghi warning. [Policy](../config/quality/silver_basin_topology.yaml) |
| **BasinATLAS L12** | Kiểm polygon và `HYBAS_ID` theo quy tắc vector. Parser chỉ lấy thuộc tính đã chọn trong allowlist. | Kiểm khả năng ghép bản ghi Atlas với basin. Rule `basin_atlas_joinable` có thể loại basin đầu vào bị lỗi. Khi map thuộc tính tham chiếu, giá trị không hữu hạn hoặc sentinel `-9999` thành `null`. [Policy topology](../config/quality/silver_basin_topology.yaml) · [Mapping Atlas](../src/flashflood_data/pipelines/silver_static_features/source_features.py) |
| **HydroRIVERS** | LineString/MultiLineString, CRS, `HYRIV_ID`, khóa và bbox. | Mạng sông phải có chiều dài dương, tham chiếu hạ lưu nội bộ hợp lệ và topology không có vòng. Reach đầu vào thiếu ID hoặc geometry dùng được có thể bị loại. Thiếu mẫu DEM để tính slope được ghi warning và để trống trường bị ảnh hưởng. [Policy](../config/quality/silver_river_network.yaml) · [Xử lý mẫu DEM](../src/flashflood_data/pipelines/silver_river/README.md#cao-độ-và-channel-slope-từ-dem-bổ-sung-15112026) |
| **Sơn La Admin 2025** | Polygon, CRS, bbox và khóa theo mã hành chính nguồn. | Luồng dân số dùng bản GeoParquet ranh xã 2025 đã chuẩn hóa để tính `population_by_admin`. Kết quả mang phiên bản ranh riêng. [Dân số theo địa giới](../src/flashflood_data/pipelines/silver_population/README.md#regional-totals) |
| **GADM 4.1** | Kiểm polygon, CRS, bbox và định danh hành chính tương tự Sơn La Admin 2025. | Luồng dân số đọc bộ ranh lịch sử riêng để tính cùng bảng đích. `parent_admin_id` liên kết đơn vị trong cùng bộ ranh. [Dân số theo địa giới](../src/flashflood_data/pipelines/silver_population/README.md#regional-totals) |
| **Copernicus DEM GLO-30** | Kiểm tile hoặc archive có raster đọc được, CRS, band và bbox. | Static features yêu cầu `dem_coverage_fraction ≥ 0.99`, cao độ hữu hạn theo thứ tự min ≤ mean ≤ max, relief không âm và slope trong 0–90°. Vi phạm rule reject thì loại dòng static feature của basin đó. [Rule terrain](../src/flashflood_data/pipelines/silver_static_features/quality.py) |
| **SoilGrids 2.0** | Kiểm raster và nhãn `property`, `depth_interval`, `statistic`. | Static features yêu cầu đủ tổ hợp đầu vào và `soil_coverage_fraction ≥ 0.99`. Dưới 99%, loại dòng static feature của basin và lưu trong quarantine. Xem ví dụ bên dưới. |
| **ESA WorldCover 2021** | Kiểm header tile, CRS, band và bbox. | Static features tính coverage từ pixel mang mã lớp phủ nhận diện được. Dưới **99%** hoặc tỷ lệ lớp phủ ngoài 0–100% thì loại dòng qua rule `landcover_coverage_valid`. Pipeline CN dùng coverage của tổ hợp WorldCover × HYSOGs với ngưỡng riêng **95%**. [Rule static features](../src/flashflood_data/pipelines/silver_static_features/quality.py) · [Rule CN](../src/flashflood_data/pipelines/silver_curve_number/spark_job.py) |
| **HYSOGs250m** | Kiểm GeoTIFF đã cắt AOI, CRS và band. | CN dùng các nhóm đất có mapping với WorldCover. Nếu diện tích đã ánh xạ dưới **95%** diện tích basin, giữ dòng `basin_curve_number` với warning và để `cn_i`, `cn_ii`, `cn_iii` là `null`. Kết quả đủ độ phủ phải thỏa `0 < CN I ≤ CN II ≤ CN III ≤ 100`. [Cấu hình CN](../config/pipelines/silver/basin_curve_number.yaml) · [Rule CN](../src/flashflood_data/pipelines/silver_curve_number/spark_job.py) |
| **HydroSHEDS Flow Direction 15″** | Archive có checksum và kích thước đã ghim. Bronze đọc metadata raster trên lưới gốc, với `property = flow_direction`. | Nhánh hydrology có thể dùng raster này làm tham chiếu lưới gốc. Kiểm độ phủ và tính hợp lệ của flow path, outlet, slope, Tc khi nhánh được bật. Cấu hình static features mặc định hiện tắt nhánh hydrology. [Adapter HydroSHEDS](../src/flashflood_data/pipelines/static_landing/adapters/hydrosheds.py) · [Cấu hình static features](../config/pipelines/silver/basin_static_features.yaml) |
| **WorldPop Việt Nam 2025** | Kiểm GeoTIFF, CRS, band và NoData qua header. | Silver kiểm pixel khớp lưới gốc và có khóa `source_grid`. Lệch lưới hoặc thiếu tham chiếu là fatal. Dân số âm hoặc không hữu hạn bị loại. NoData giữ `null`, giá trị 0 hợp lệ. [Policy](../config/quality/silver_population.yaml) · [Cách tính dân số](../src/flashflood_data/pipelines/silver_population/README.md) |
| **OSM Geofabrik** | Kiểm PBF, CRS, geometry, khóa và bbox. Parser chỉ lấy feature giao AOI phơi nhiễm và thỏa bộ lọc tag. | **Road:** kiểm geometry và hướng đường, sự khớp giữa OSM node refs và đỉnh geometry, cùng khóa và liên kết node–edge. **Facilities:** kiểm geometry, loại cơ sở và sức chứa. Thiếu sức chứa thì warning, sức chứa âm bị loại. **Crossings:** kiểm điểm giao và bằng chứng phân loại. Loại giao chưa xác định có thể giữ với warning. [Road](../config/quality/silver_road_network.yaml) · [Facilities](../config/quality/silver_facilities.yaml) · [Crossings](../config/quality/silver_river_crossings.yaml) |

### Ví dụ đầy đủ với SoilGrids dưới 99%

1. **Ở Bronze**, một raster `clay × 0–5 cm × mean` có thể qua kiểm tra nếu
   object đúng checksum, file đọc được, có CRS và ít nhất một band, cùng nhãn
   thuộc tính, độ sâu và thống kê hợp lệ. Dòng `raster_coverage` lúc này mô tả
   được raster. Phần độ phủ pixel theo basin được tính ở Silver.
2. **Ở Silver**, cấu hình 0–30 cm yêu cầu đủ **8 thuộc tính × 3 lớp sâu × 4
   thống kê** cho đầu vào. Thiếu cả một tổ hợp đầu vào có thể chặn ngay lúc lập
   kế hoạch. Nếu đã có đủ raster, code đếm số pixel có giá trị hữu hạn trên
   tổng pixel thuộc mặt nạ basin cho từng tổ hợp. `soil_coverage_fraction` lấy
   tỷ lệ **thấp nhất** trong các tổ hợp. Ví dụ, nếu một lớp chỉ đạt 98,5% thì
   coverage của nhóm soil cũng chỉ đạt tối đa 98,5%, dù các lớp khác đều đủ.
3. **Khi dưới 99%**, rule `soil_coverage_valid` loại **dòng
   `silver.basin_static_feature` của basin trong batch đó**. Vì terrain, soil
   và lớp phủ nằm trong cùng dòng feature, cả dòng này đi vào
   `quarantine.rejected_rows`. Raw và chỉ mục Bronze vẫn dùng được để kiểm tra.
   Các basin đạt vẫn được ghi. Nếu cả batch không còn dòng đạt, task lỗi sau
   khi ghi quarantine.

Nguồn code để đối chiếu: [planner yêu cầu đủ tổ hợp](../src/flashflood_data/pipelines/silver_static_features/runtime.py#L314),
[đếm pixel và tính coverage](../src/flashflood_data/pipelines/silver_static_features/source_features.py#L30),
[rule 99%](../src/flashflood_data/pipelines/silver_static_features/quality.py#L42)
và [ghi quarantine](../src/flashflood_data/pipelines/silver_static_features/spark_job.py#L143).

## 3. Dữ liệu thời tiết

Bronze kiểm checksum, khả năng đọc, biến yêu cầu, hai mảng cell index và value
cùng độ dài, tập ô khớp scope đã đăng ký, đơn vị và window. Lỗi cấu trúc có thể
chặn cả object. Lát mưa hoặc runoff âm vượt dung sai `1e-6` bị loại. Giá trị
âm trong dung sai được đưa về 0 với warning. Tỷ lệ ô có giá trị `null` trên
**5%** cũng ghi warning. [Policy Bronze Weather](../config/quality/bronze_weather.yaml)

| Nguồn | Bronze kiểm riêng theo dữ liệu | Silver kiểm thêm và xử lý |
| --- | --- | --- |
| **GSMaP NOW** | Mảng mưa đúng lưới và đúng cửa sổ 1 giờ của file. Các cửa sổ mới cách nhau 30 phút. | Chọn revision đủ ô rồi quy đổi mưa từ `mm/h` sang `mm` theo window. Giữ danh tính product NOW và các window lệch nửa giờ. Nếu lát có tập ô thiếu so với yêu cầu Silver và nhóm đó chưa có revision hợp lệ, áp dụng quarantine ở cấp slice. |
| **GSMaP Standard** | Cùng cấu trúc mảng với NOW, nhưng phân biệt product và window theo giờ. | Cùng rule quarantine thiếu ô. Với đúng basin và window, GSMaP qua kiểm tra độ phủ và giá trị được ưu tiên khi so với mưa ERA5. |
| **ERA5-Land** | Kiểm các biến bắt buộc ở từng mốc có trong object. Mưa, surface runoff và subsurface runoff giữ dạng tích lũy nguồn, còn độ ẩm đất là giá trị tức thời. | Kiểm giờ liền trước có tương thích để lấy sai phân tích lũy. Khi thiếu giờ trước cần thiết, lượng theo giờ để `null` và giảm coverage. Chế độ repair kiểm predecessor nghiêm ngặt. |
| **IFS/Open-Meteo** | Kiểm tập ô và biến theo giờ. Với live, đối chiếu các giờ và biến của ngày yêu cầu theo cycle. Giữ thời điểm phát hành dự báo. | Kiểm miền vật lý sau chuẩn hóa, ví dụ độ ẩm thể tích trong 0–1 và mưa hoặc runoff không âm. Giữ riêng các dự báo có cycle khác nhau. |

[Cách parse từng nguồn](raw_to_bronze_workflow.md#63-cách-parse-từng-nguồn-dynamic) ·
[Kiểm scope, biến và giờ ở Bronze](../src/flashflood_data/pipelines/weather_ingest/quality.py) ·
[Chuẩn hóa đơn vị ở Silver](../src/flashflood_data/pipelines/silver_weather/normalize.py)

### Thiếu ô và giá trị null có cách xử lý khác nhau

- **Thiếu hẳn chỉ số ô bắt buộc.** Nếu nhóm GSMaP chưa có revision đủ ô,
  backfill thường và incremental loại slice và ghi rule
  `weather_missing_required_cells` kèm danh sách ô thiếu. Các slice hợp lệ
  tiếp tục được xử lý. Mưa ERA5 có thể bù cho cùng basin và window. Chế độ
  `coverage_repair` vẫn chặn khi chưa có revision đủ ô.
- **Có chỉ số ô nhưng giá trị bị thiếu.** Silver tính
  `valid_coverage_fraction` theo phần diện tích basin có giá trị dùng được.
  Dưới **80%**, giữ dòng quan sát với `value = null` và cờ
  `low_coverage`. Ngưỡng 5% ở Bronze đếm ô null trong cả slice, còn ngưỡng
  80% ở Silver tính riêng phần diện tích hợp lệ của từng basin.
- **Dòng Silver sai miền vật lý.** Ví dụ giá trị độ ẩm sau tổng hợp lớn hơn 1
  thì rule `weather_physical_range` loại dòng basin–window đó vào quarantine.
  Khóa, đơn vị hoặc window sai có thể là fatal.

[Kiểm revision và tập ô bắt buộc](../src/flashflood_data/pipelines/silver_weather/revisions.py#L283) ·
[Tính độ phủ theo basin](../src/flashflood_data/pipelines/silver_weather/aggregate.py#L118) ·
[Rule Silver Weather](../src/flashflood_data/pipelines/silver_weather/quality.py) ·
[Cách chạy bù GSMaP](runbooks/data_quality_and_quarantine.md#gsmap-thiếu-ô-ở-silver)

## 4. Hồ sơ lũ lịch sử và tin báo

| Nguồn | Bronze kiểm gì? | Silver kiểm gì và xử lý ra sao? |
| --- | --- | --- |
| **Excel tổng hợp lũ Sơn La** | Kiểm toàn vẹn file và schema nguồn. Các dòng ngoài sự kiện vẫn có thể được giữ với warning để truy vết. | Mention và sự kiện chuẩn hóa cần liên kết đến bằng chứng hợp lệ. Địa điểm mơ hồ hoặc thiếu giờ có thể giữ với warning. |
| **Tin báo đã crawl** | Kiểm toàn vẹn dữ liệu tải và phần văn bản. Tin chưa qua đối chiếu độc lập được đánh dấu warning. | Kiểm mention thực sự mô tả lũ đã xảy ra, bằng chứng tồn tại và liên kết đúng phiên bản basin. Chỉ ghi diện tích ảnh hưởng khi có footprint đã xác minh. |

[Policy Excel Bronze](../config/quality/bronze_historical_events.yaml) ·
[Policy tin báo Bronze](../config/quality/bronze_flood_news.yaml) ·
[Policy Flood Events Silver](../config/quality/silver_flood_events.yaml)

## 5. Tra dòng SoilGrids bị loại bằng Trino

```sql
SELECT
    q.rejected_at,
    q.pipeline_run_id,
    json_extract_scalar(q.record_json, '$.basin_id') AS basin_id,
    try_cast(json_extract_scalar(q.record_json, '$.soil_coverage_fraction') AS double)
        AS soil_coverage_fraction,
    q.rule_ids,
    q.input_snapshot_id
FROM lakehouse.quarantine.rejected_rows q
WHERE q.layer = 'silver'
  AND q.target_dataset_id = 'silver.basin_static_feature'
  AND contains(q.rule_ids, 'soil_coverage_valid')
ORDER BY q.rejected_at DESC
LIMIT 100;
```

Dùng `pipeline_run_id` để xem thêm finding trong `meta.quality_results`. Khi
sửa raster nguồn, đối chiếu lại phạm vi và metadata ở Raw/Bronze trước khi
trigger Silver với snapshot mới. Một dòng quarantine ghi lại lần dữ liệu bị
loại. Kiểm tra đầu ra Silver mới để xác nhận basin đã được bổ sung.
