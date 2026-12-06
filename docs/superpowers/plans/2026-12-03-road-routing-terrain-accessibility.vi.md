# Kế hoạch bổ sung định tuyến, địa hình và khả năng cô lập

**Mục tiêu.** So sánh tuyến ngắn nhất, tuyến có thời gian di chuyển cơ sở thấp
nhất và tuyến xét nguy cơ. Phân tích khả năng tiếp cận của khu dân cư khi cầu,
ngầm hoặc đoạn đường gián đoạn. Dùng cùng quy tắc cho Live và Historical Replay.

**Kiến trúc.** Silver giữ hình học và topology của graph, địa hình và tốc độ theo
cạnh, cùng điểm nối khu dân cư và đích đến. Gold ghép trạng thái đường và đánh giá
lũ tại một thời điểm để tạo kịch bản và tính khả năng tiếp cận. API tìm đường khi
người dùng yêu cầu. Spark/Sedona xử lý không gian, Rasterio đọc DEM theo cửa sổ,
Iceberg/MinIO giữ dữ liệu và snapshot, Airflow điều phối các bước publish.

**Thiết kế tham chiếu.** [Schema Road, Crossing và Gold](../../schema_contract/data.md#silverdim_road_node--road_node_id-road_version) ·
[Dashboard v2](../../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md) ·
[Road Network hiện tại](../../../src/flashflood_data/pipelines/silver_road/README.md)

## 1. Chốt DAG mới và DAG sửa

| DAG hoặc service | Quyết định | Khi nào chạy và ghi gì |
| --- | --- | --- |
| `static_source_landing` | **Bổ sung vào DAG cũ** | Thêm lớp phân loại núi tham chiếu dưới dạng nguồn static có phiên bản. Chạy nguồn này khi nạp hoặc thay bản phân loại. Giữ nguyên vòng đời DEM và Geofabrik. |
| `static_source_to_bronze` | **Bổ sung vào DAG cũ** | Lập chỉ mục raster phân loại núi. Mở rộng parse OSM để lấy điểm dân cư và bảo toàn tag phục vụ kiểm tra xe, mặt đường và giới hạn tốc độ. Parse lại riêng OSM khi parser đổi. |
| `silver_road_network` | **Sửa phạm vi của DAG cũ** | Giữ cả các cạnh kết nối và đường vòng trong phạm vi routing đã chốt. `road_basin` tiếp tục chỉ ghi phần giao với basin. Khi đổi dữ liệu đường hoặc phạm vi graph, publish `road_version` mới. |
| `silver_river_crossings` | **Mở rộng tham số phạm vi của DAG cũ** | Dùng cùng phạm vi routing và `road_version` để bao phủ cả các điểm giao trên đường vòng. Chạy sau khi graph, mạng sông hoặc policy tìm giao điểm đổi. |
| `silver_road_routing_profile` | **DAG Silver mới** | Tính mặt cắt cao độ, độ dốc, địa hình núi và chi phí thời gian theo chiều đi và profile phương tiện. Khi chỉ đổi tốc độ, dùng lại địa hình đã tính và publish profile mới. |
| `silver_road_access_points` | **DAG Silver mới** | Nối khu dân cư, cơ sở và nút ra khỏi khu vực vào graph. Chạy khi graph, nguồn điểm hoặc quy tắc nối đổi. |
| `road_status_ingest` | **DAG nguồn mới** | Tiếp nhận bằng chứng đóng, hạn chế hoặc mở đường từ file có nguồn và thời gian. Nạp theo phần thay đổi, chuẩn hóa và ghép vào đúng phiên bản graph. Có thể thêm adapter API khi xác định được nguồn cập nhật. |
| `gold_road_accessibility` | **DAG Gold mới** | Khi có assessment set hoặc bằng chứng đường mới, xác định cạnh bị ảnh hưởng theo thời điểm, chạy phân tích tiếp cận và ghi kết quả cô lập hoặc đường vòng. Có mode chạy kịch bản và replay theo phạm vi được chọn. |
| Routing API | **Service gọi theo yêu cầu** | Đọc graph và kịch bản đã publish rồi tìm đường cho cặp điểm. Dùng chung kernel với Gold. |

**Lý do tách tốc độ ra khỏi Road Network.** Code hiện có
`speed_kmh_by_class` và công thức tính `base_travel_time_s`, nhưng bảng tốc độ
đang trống. Hash cấu hình tham gia `road_version`, nên chỉ sửa tốc độ trong
YAML Road cũng có thể tạo graph version mới và kéo theo việc tính lại crossings.
Kế hoạch dùng `routing_profile_version` riêng cho chi phí di chuyển. [Cấu hình Road](../../../config/pipelines/silver/road_network.yaml) ·
[Khóa phiên bản graph](../../../src/flashflood_data/pipelines/silver_road/pipeline.py#L107)

```mermaid
flowchart TD
    B[Static Landing và Bronze] --> R[silver_road_network]
    R --> X[silver_river_crossings]
    R --> P[silver_road_routing_profile]
    B --> P
    R --> A[silver_road_access_points]
    F[Silver Facilities và điểm dân cư Bronze] --> A
    E[road_status_ingest] --> G[gold_road_accessibility]
    H[Gold Flood Assessment đã publish] --> G
    X --> G
    P --> G
    A --> G
    G --> S[Routing API và dashboard Live hoặc Replay]
```

## 2. Bảng đầu ra và khóa phiên bản

| Dataset | Grain và nội dung tối thiểu |
| --- | --- |
| `bronze.raster_coverage` | Tái sử dụng cho lớp núi. Thêm `property=mountain_class` cùng source ID, URI, version, CRS và NoData. |
| `silver.road_edge_terrain` | `road_edge_id × road_version × terrain_version`. Cao độ hai đầu, độ leo và xuống dốc, phân vị dốc dọc, tỷ lệ chiều dài có mẫu DEM, tỷ lệ chiều dài thuộc vùng núi, tỷ lệ có dữ liệu phân loại núi và các cờ QA. Lưu snapshot tile và lớp phân loại đã dùng. |
| `silver.road_edge_travel_profile` | `road_edge_id × road_version × direction × vehicle_profile_id × routing_profile_version`. Trạng thái cho phép đi theo chiều, tốc độ cơ sở `km/h`, thời gian cơ sở và thời gian có hiệu chỉnh địa hình `s`, nguồn tốc độ, `terrain_version` và cờ chất lượng. |
| `silver.road_access_point` | `access_point_id × road_version × access_build_version`. Loại `settlement`, `facility` hoặc `external_gateway`, ID nguồn, cạnh nối, vị trí dọc cạnh, khoảng cách snap, lối tiếp cận và trạng thái QA. |
| `bronze.road_status_raw` và `silver.road_status_evidence` | Bronze giữ bản ghi nguyên dạng kèm object và thời điểm thu nhận. Silver giữ `evidence_id`, cạnh hoặc crossing kèm version, hướng, loại xe, thời hiệu, `available_at`, tình trạng `OPEN`, `RESTRICTED` hoặc `CLOSED`, nguồn, độ tin cậy và trạng thái review. |
| `gold.road_disruption_scenario` | Dùng contract hiện có cho cạnh được đánh giá. Bổ sung phiên bản profile, phân biệt trạng thái xác nhận với giả định của kịch bản, cùng tham chiếu bằng chứng. Mỗi scenario công bố kèm metadata về phạm vi, mốc thời gian và cách diễn giải cạnh không có dòng riêng. |
| `gold.settlement_accessibility` | `scenario_id × access_point_id × destination_group`. Lưu độ tiếp cận baseline và trong kịch bản, đích tìm được, độ chênh thời gian/quãng đường, cờ cô lập hoặc chưa đủ dữ liệu, cạnh gián đoạn liên quan và chất lượng kết quả. |
| `gold.evacuation_route` | Dùng contract hiện có khi cần lưu kết quả để audit hoặc replay. Tuyến truy vấn tức thời có thể trả qua API. |

Mỗi build ghim snapshot đã audit và lưu lineage. Hai phiên bản của dữ liệu có
thể tồn tại đồng thời. Consumer chọn đúng bộ `road_version`,
`routing_profile_version`, `access_build_version` và `scenario_id`. Retry cùng
đầu vào tái sử dụng bằng chứng publish và khóa ổn định.

Trong từng task, đăng ký schema vật lý ở
`src/flashflood_data/storage/iceberg_schemas.py` và dataset ở
`config/shared/metadata.yaml` trước khi viết publisher. Ghi grain, khóa,
version và nullable vào `docs/schema_contract/data.md`. Dùng
`shared/spark/snapshots.py`, `publish.py`, `audit.py` và quarantine hiện có.
Thêm contract test cho schema và một regression test cho từng hành vi tự động
được mô tả trong task trước khi chạy trên dữ liệu Sơn La.

## 3. Task 1 — Bổ sung đầu vào và phạm vi mạng đường

- [ ] **Chốt phạm vi routing độc lập với phạm vi báo cáo lưu vực.** Tạo lớp AOI
  routing có version trong package `pipelines/study_area/`; đưa vào phạm vi
  các xã, điểm đến và hành lang đường vòng được đánh giá. Lưu danh sách nút
  ra khỏi phạm vi để kiểm kết quả ở biên. Road `reader.py`, `normalize.py`,
  `spark_job.py` dùng scope này để giữ cạnh làm đường vòng dù không giao basin.
  Bài kiểm thử có tuyến vòng ra ngoài basin rồi quay lại và có cạnh cắt biên AOI.
- [ ] **Nạp lớp phân loại núi.** Thêm `config/sources/mountain_class.yaml`, cập
  nhật danh sách nguồn của Static Landing, `config/pipelines/static_landing.yaml`
  và `config/pipelines/static_bronze.yaml`. Adapter mới dưới
  `pipelines/static_landing/adapters/` lấy phiên bản UNEP-WCMC đã chốt và ghi
  checksum/CRS/mã phân loại. Cắt payload theo phạm vi routing mà giữ giá trị
  phân lớp gốc. Đưa nguồn vào parser raster có sẵn. Kiểm thử phân biệt ô ngoài
  vùng núi, NoData và ngoài phạm vi dữ liệu. [Lớp tham chiếu UNEP-WCMC](https://resources.unep-wcmc.org/products/9613e454c5b54b2b85627ca6c8a658d5)
- [ ] **Bổ sung OSM place và kiểm nguồn tag.** Mở rộng
  `config/pipelines/static_bronze_osm.yaml` và parser
  `pipelines/static_bronze/osm.py` cho `place=hamlet|village|town|city` trong
  phạm vi routing. Bảo toàn tag `access`, `vehicle`, `motor_vehicle`,
  `motorcar`, `maxspeed`, `surface`, `smoothness` và các tag theo hướng
  nếu có. Đổi parser version, parse lại riêng Geofabrik từ PBF Raw hiện có khi
  object còn khả dụng. Đưa AOI routing vào scope parser đường để giữ các cạnh
  kết nối ngay từ Bronze. Fixture phải giữ được điểm dân cư và node refs của đường.
- [ ] **Dùng cùng phạm vi cho Crossings.** Cập nhật config, `runtime.py` và
  `transform.py` trong `pipelines/silver_crossings/`. Crossings ghim Road
  version đã publish, phân biệt cầu/ngầm có bằng chứng tag với giao điểm
  `unknown`. Kiểm thử điểm giao trên đường vòng và bridge/river giao hình học.

**Gate bàn giao.** Road và Crossings dùng cùng graph/scope version. Graph giữ
được đường vòng trong fixture. `road_basin` vẫn đo đúng chiều dài giao basin.

## 4. Task 2 — Địa hình và tốc độ theo loại đường

Tạo package `pipelines/silver_road_routing_profile/`, DAG entrypoint
`airflow/dags/silver_road_routing_profile.py` và cấu hình nguồn tham số tại
`config/pipelines/silver/road_routing_profile.yaml`.

- [ ] **`terrain.py`** lấy mẫu dọc LineString trong CRS mét. Dùng lại cách chọn
  tile theo bbox và đọc cửa sổ raster từ [kernel DEM mạng sông](../../../src/flashflood_data/pipelines/silver_river/dem.py).
  Tính `grade_pct = 100 × Δz / Δs` trên khoảng lấy mẫu có chiều dài hỗ trợ
  phù hợp với độ phân giải DEM. Lưu số mẫu, chiều dài hợp lệ, độ leo/xuống và
  chỉ số dốc theo hướng. Gắn cờ cầu, hầm, đoạn ngắn và khoảng thiếu mẫu. Với
  cầu hoặc hầm, chỉ dùng độ dốc mặt đường khi có bằng chứng cao độ thích hợp.
  Thử đường có hai đầu bằng nhau nhưng giữa đường có đoạn leo. [Copernicus DEM](https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM)
- [ ] **`mountain.py`** chồng hình học cạnh lên lớp phân loại và lưu tỷ lệ
  chiều dài thuộc lớp núi trên phần có dữ liệu, kèm tỷ lệ được phủ dữ liệu.
  Từ DEM có thể tính thêm relief hoặc dốc địa hình quanh tuyến để giải thích.
  Nhãn vùng núi dùng cho hiển thị và phân tầng đánh giá. Chi phí di chuyển
  dùng các đại lượng dọc đường và điều kiện mặt đường đã hiệu chỉnh. Thử đường
  bằng phẳng ở đáy thung lũng vẫn giao vùng núi.
- [ ] **`speed.py`** đọc bảng tốc độ theo `highway_class × vehicle_profile`
  và nguồn quan trắc nếu có. Chuẩn hóa `maxspeed` OSM có đơn vị rõ ràng và
  dùng nó làm giới hạn trên khi phù hợp với chiều đi, phương tiện và thời
  điểm. Trường hợp tag mơ hồ giữ cờ chất lượng. Tính ETA từ tốc độ cơ sở và
  điều chỉnh theo surface/smoothness và độ dốc có bằng chứng. Giá trị thiếu
  để `null` hoặc dùng fallback có provenance theo profile. Test đơn vị
  `1.600 m × 3,6 / 40 km/h = 144 s` và tuyến ngắn nhưng chậm hơn tuyến dài.
- [ ] **`quality.py`, `spark_job.py`, `runtime.py`, `airflow.py`** dựng
  chuỗi `plan_routing_profile → build_edge_terrain → build_travel_profile →
  publish_routing_profile`. Khóa cache địa hình theo graph, DEM và phương
  pháp. Khóa profile thời gian thêm config tốc độ. Kiểm duy nhất theo cạnh và
  chiều, coverage 0–1, tốc độ hữu hạn dương, thời gian hợp lệ và FK. Tách dòng
  sai miền vào quarantine, giữ cờ thiếu dữ liệu ở dòng dùng được.

### Bảng tốc độ sẽ được xây như thế nào?

| Nhóm `highway_class` | Tách lớp và hiệu chỉnh |
| --- | --- |
| `motorway`, `trunk`, `primary`, `secondary`, `tertiary` | Giữ tốc độ riêng từng lớp. Khi đủ dữ liệu, đo riêng theo chiều và phân tầng đô thị, ngoài đô thị hoặc mặt đường. |
| Các lớp `*_link` | Lấy mẫu riêng cho nhánh lên xuống hoặc chuyển hướng. Khi dùng fallback từ lớp đường cha, ghi rõ nguồn và hệ số đã xác nhận. |
| `residential`, `unclassified`, `living_street`, `service` | Hiệu chỉnh theo đường địa phương và loại mặt đường; phân biệt hạn chế vào khu vực và khả năng tiếp cận của từng phương tiện. |
| `track` và lớp chưa có mapping | Phân loại khả năng đi theo phương tiện trước. Chỉ đưa vào graph định tuyến khi có policy access và đủ bằng chứng phù hợp. |

Nguồn hiệu chỉnh là thời gian đi đo trên đoạn đường có ID và chiều đi rõ ràng,
từ GPS khảo sát hoặc bộ dữ liệu hành trình được phép dùng. Tách đoạn hoặc
chuyến dùng để hiệu chỉnh khỏi tập kiểm chứng. Lưu cỡ mẫu, kỳ đo và sai số ETA
theo lớp. Khi chưa đủ mẫu một lớp, có thể cấu hình giá trị ước lượng có nguồn
và gắn nhãn trên giao diện. `maxspeed` cho biết giới hạn được ghi nhận, còn
tốc độ dùng để tính ETA là tốc độ di chuyển cơ sở ước tính.

**Gate bàn giao.** Có bảng coverage theo km và theo cạnh, sai số ETA trên tuyến
đối chiếu và bằng chứng rằng đổi bảng tốc độ tạo profile mới, dùng lại dữ liệu
địa hình và graph hiện có.

## 5. Task 3 — Nối khu dân cư và các đích tiếp cận

Tạo package `pipelines/silver_road_access_points/` và DAG
`airflow/dags/silver_road_access_points.py`.

- [ ] **`reader.py`** đọc OSM place đã parse, các facility Silver đúng
  phiên bản và các nút ra khỏi phạm vi. Giữ phân biệt cơ sở được gắn tag
  `shelter` với điểm sơ tán được xác minh trong danh mục vận hành. Điểm dân cư
  giữ provenance từ điểm nguồn hoặc điểm đại diện của polygon.
- [ ] **`snap.py`** chọn cạnh phù hợp với phương tiện, khoảng cách và bằng
  chứng lối vào. Lưu vị trí dọc edge để kernel tách cung ảo theo đúng chiều
  và tỷ lệ chiều dài khi định tuyến. Điểm xa mạng hoặc có ứng viên mơ hồ nhận
  trạng thái thiếu bằng chứng nối. Kiểm thử đường một chiều, hai điểm trên
  cùng một cạnh và công trình gần đường nhưng khác mức hoặc khác lối vào.
- [ ] **`runtime.py` và `airflow.py`** điều phối
  `plan_access_points → snap_to_graph → publish_access_points`. Báo tỷ lệ
  điểm được nối theo loại đích và danh sách điểm chưa nối để đối chiếu.

**Gate bàn giao.** Một khu dân cư có thể nối tới nhiều đích hợp lệ. Điểm thiếu
lối nối hoặc phụ thuộc lối thoát chưa khảo sát có trạng thái QA riêng.

## 6. Task 4 — Thu nhận bằng chứng trạng thái đường

Tạo `pipelines/road_status_ingest/` và entrypoint
`airflow/dags/road_status_ingest.py`.

- [ ] **`source.py` và `parser.py`** nhận batch CSV/GeoJSON có nguồn, đoạn
  đường/công trình, trạng thái, thời hiệu và mốc hệ thống nhận được. Lưu file
  bất biến, tách bản ghi nguồn sang Bronze. Hỗ trợ thêm adapter véc-tơ/API
  bằng cùng contract khi có nguồn phù hợp.
- [ ] **`match.py`** định vị báo cáo theo road ref, crossing ID hoặc hình
  học và ghép với graph version. Ghép mơ hồ đi vào danh sách review. Khi graph
  đổi, tạo liên kết phiên bản mới từ bằng chứng gốc đã lưu.
- [ ] **`quality.py` và `airflow.py`** kiểm hợp lệ trạng thái, hướng, vehicle,
  thời hiệu và nguồn. Publish Silver evidence sau validation rồi phát
  `road.status.updated`. Test cùng báo cáo được nạp lại, biên thời gian,
  báo đóng một chiều và bản mở đường đến sau.

**Gate bàn giao.** Một bằng chứng đóng/mở truy lại được file gốc và mốc
`available_at`. Khi Replay ở thời điểm trước khi nhận bản tin, bản tin
đó chỉ xuất hiện ở chế độ phân tích hồi cứu.

## 7. Task 5 — Kịch bản gián đoạn và phân tích cô lập ở Gold

Tạo `pipelines/gold_road_accessibility/` và DAG
`airflow/dags/gold_road_accessibility.py`. Dùng
`gold.basin_flood_assessment` hoặc assessment set đủ điều kiện mà Gold
phát hành. Có thể phát triển kernel và kiểm thử scenario bằng fixture song
song với Gold Flood Assessment.

- [ ] **`scenario.py`** dựng graph theo `as_of_time`, `target_time`, loại xe,
  phạm vi và assessment set. Lấy penalty lũ qua `road_basin`. Với Live,
  chỉ áp trạng thái hạn chế/đóng mang tính xác nhận khi bằng chứng đường phủ
  đúng thời hiệu và hướng. Với mô phỏng, chọn riêng các kịch bản đóng một cầu,
  một ngầm hoặc nhóm cạnh có lý do rõ ràng; lưu cờ giả định cùng ID cạnh.
  Thiếu đánh giá hoặc bằng chứng hết hạn được giữ là unknown.
- [ ] **`accessibility.py`** dùng graph có hướng và chạy tìm đường ngược từ
  tập đích phù hợp, một lượt cho mỗi nhóm đích. So trạng thái trước và sau
  thay đổi. **Có thể cô lập** khi baseline tiếp cận được nhưng mất đường tới
  tất cả đích trong kịch bản. **Còn đường vòng** khi vẫn tiếp cận được và có
  thể tính độ tăng khoảng cách/thời gian. **Chưa xác định** khi dữ liệu nối,
  phạm vi graph hoặc bằng chứng không đủ. Phân biệt nút vốn đã mất kết nối.
- [ ] **`runtime.py` và `airflow.py`** lập plan theo snapshot, commit
  `gold.road_disruption_scenario` và `gold.settlement_accessibility` rồi
  publish một receipt chung. Lượt live chỉ đánh giá phạm vi hoặc slot có
  thay đổi; replay đọc bộ input đã pin. Khi nhiều settlement cùng dùng một
  tập đích, tái sử dụng lượt tìm đường. Kiểm thử graph có cầu A và ngầm B.
  Đóng riêng A còn đường B; đóng cả hai chỉ gắn cô lập nếu baseline có đường.
  Thêm fixture graph thiếu cạnh ở biên và trạng thái mở lại.

**Gate bàn giao.** Mỗi kết quả giải thích được đích nào còn tiếp cận được,
cạnh nào làm đổi kết quả và đó là bằng chứng thực tế hay giả định. Kịch bản
giữ nguyên khi gọi lại với cùng input và policy.

## 8. Task 6 — Routing API, dashboard và kiểm chứng

- [ ] Tạo lớp graph dùng chung dưới `src/flashflood_data/serving/routing/`.
  Tách việc nạp graph có phiên bản khỏi thuật toán tìm đường. Tái sử dụng
  Dijkstra đã có trong [router demo](../../../tools/replay_demo/routing.py)
  sau khi hỗ trợ cung theo chiều và profile phương tiện. Gold và API dùng
  chung chức năng áp kịch bản và xử lý điểm snap.
- [ ] Endpoint `POST /api/v1/routing/compare` nhận điểm đi, đích, mode, giờ
  hiệu lực và profile phương tiện. Trả tuyến ngắn nhất, tuyến nhanh nhất và
  tuyến có phạt nguy cơ theo cùng graph snapshot. Với tuyến có phạt, chi phí
  dùng thời gian theo profile nhân với hệ số nguy cơ được cấu hình. Hiển thị
  mặt cắt cao độ, tỷ lệ địa hình núi, đoạn có rủi ro, chất lượng dữ liệu, ETA
  và các thay đổi khả năng tiếp cận. Khi coverage tốc độ không đủ, tuyến
  theo khoảng cách vẫn có thể hiển thị và ETA được ghi là chưa đủ dữ liệu.
- [ ] Kiểm chứng với các sự kiện có hồ sơ đường bị chia cắt và thời gian/địa
  điểm đủ rõ. Giữ riêng bộ sự kiện dùng chọn hệ số phạt và bộ dùng đánh giá.
  Báo tỷ lệ ghép cạnh, coverage DEM và tốc độ, sai số thời gian, độ đúng của
  kết quả mất kết nối trên trường hợp xác minh được, và độ trễ từ bằng chứng
  đóng đường tới kết quả. Không có ghi nhận đóng đường thì giữ trạng thái
  thiếu nhãn trong đánh giá.

## 9. Thứ tự triển khai và chạy DAG

1. **Mở rộng dữ liệu nguồn và graph.** Dựng AOI routing, chạy Static Landing
   cho lớp núi mới, Static Bronze cho lớp núi và OSM, rồi chạy lại
   `silver_road_network`.
   Dùng `road_version` vừa publish để chạy `silver_river_crossings`.
2. **Bổ sung hai sản phẩm Silver song song.** Chạy
   `silver_road_routing_profile` theo graph và các raster đã audit, và
   `silver_road_access_points` theo graph, điểm dân cư và cơ sở đã audit.
3. **Bổ sung trạng thái đường và Gold.** Chạy `road_status_ingest` khi có
   bằng chứng. Chạy `gold_road_accessibility` khi đủ graph/profile/access và
   context đánh giá. Kịch bản tĩnh có thể chạy trước trên cùng contract.
4. **Nối API với Live và Replay.** Bật trigger từ cập nhật assessment và trạng
   thái đường sau khi kiểm thử replay, retry và cập nhật lệch thứ tự.

| Thay đổi sau triển khai | DAG cần chạy lại |
| --- | --- |
| Chỉ đổi bảng tốc độ hoặc profile phương tiện | `silver_road_routing_profile` dùng lại địa hình. Gold cập nhật các scenario cần dùng profile mới. |
| DEM hoặc lớp phân loại núi có phiên bản mới | Landing/Bronze cho đúng nguồn mới, rồi `silver_road_routing_profile`. |
| PBF, parser đường hoặc phạm vi routing thay đổi | Bronze OSM nếu cần parse lại, Road Network, River Crossings, hai DAG Silver mới và rematch các bằng chứng đường còn hiệu lực. |
| Chỉ thêm nơi trú ẩn hoặc cập nhật điểm dân cư | Chạy đầu vào tương ứng rồi `silver_road_access_points`, sau đó cập nhật kết quả Gold cho phạm vi bị ảnh hưởng. |
| Có đánh giá lũ mới hoặc báo đóng/mở đường | Lượt trạng thái đường nếu có báo mới, rồi `gold_road_accessibility`. API dùng phiên bản Gold đã công bố. |
