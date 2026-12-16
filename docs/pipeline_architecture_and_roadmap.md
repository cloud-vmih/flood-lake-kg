# Kiến trúc pipeline dữ liệu và kế hoạch triển khai

**Cập nhật:** 08/11/2026
**Phạm vi:** pipeline Raw/Landing, Meta và Bronze hiện có cho static/weather; Silver basin topology đã triển khai; kế hoạch flood event và Silver/Gold còn lại.

Tài liệu này phân biệt rõ:

- **Hiện có:** code, DAG và bảng đã chạy trong repository.
- **Mục tiêu:** thiết kế đã chốt nhưng chưa được triển khai.
- **Kế hoạch:** thứ tự thay đổi code, migration và tiêu chí nghiệm thu.

Schema chi tiết của từng bảng nằm tại [schema_contract/data.md](schema_contract/data.md). README vẫn là tài liệu cài đặt và vận hành nhanh; file này tập trung vào cách pipeline hoạt động và thứ tự đọc code.

**Repair AOI 08/11/2026:** đã dựng bundle national chứa đủ local selection (179
basin; gap 0 m²), giữ nguyên core. HydroRIVERS revision mới đã vào Raw/Bronze
với 43.512 reach. Weather có mode `coverage_repair` với immutable plan, bounded
actions và kiểm actual cell/time/variable; ERA5 khai báo predecessor dependency
riêng. Chưa chứng nhận repair toàn lịch sử hoặc production Silver. Xem
[runbook repair](runbooks/aoi_coverage_repair.md) và
[plan/checkpoint](superpowers/plans/2026-11-08-aoi-coverage-repair.vi.md).

Runtime Bronze → Silver đã chốt tại
[spark_bronze_to_silver_architecture.md](spark_bronze_to_silver_architecture.md); implementation plan
nền tảng nằm tại
[2026-10-10-spark-silver-foundation.vi.md](superpowers/plans/2026-10-10-spark-silver-foundation.vi.md).

## 1. Khái niệm chung

| Khái niệm | Ý nghĩa trong project |
| --- | --- |
| Source | Nhà cung cấp hoặc tập dữ liệu logic, ví dụ HydroBASINS, GSMaP hay IFS. |
| Asset | File hoặc tài nguyên logic được adapter phát hiện/tải về ở catalog local. |
| Landing | Quá trình lấy hoặc chọn asset, kiểm tra, đưa payload bất biến vào MinIO và đăng ký Meta. |
| Raw | Payload gần nguyên trạng do provider trả về, được lưu bất biến trong MinIO. |
| Meta | Registry, run, quality, snapshot và lineage của tất cả pipeline. |
| Bronze | Dữ liệu đã parse theo cấu trúc nguồn nhưng chưa harmonize về mô hình nghiệp vụ chung. |
| Silver | Dữ liệu đã chuẩn hóa CRS, unit, thời gian, ID và quan hệ không gian; Spark/Sedona là compute engine mặc định. |
| Gold | Dữ liệu tổng hợp theo basin, chỉ báo, trạng thái và sản phẩm phân tích. |

Landing là **quá trình**, Raw là **tầng lưu trữ**. Một luồng chuẩn luôn có dạng:

```mermaid
flowchart LR
  P["Provider / file có sẵn"] --> L["Landing service"]
  L --> R["MinIO Raw<br/>payload + manifest"]
  L --> M["Iceberg Meta<br/>source_objects"]
  R --> B["Bronze parser"]
  M --> B
  B --> BT["Iceberg Bronze"]
  B --> Q["Meta run + quality<br/>snapshot + lineage"]
  BT --> S["Spark/Sedona Silver harmonization"]
  S --> G["Gold / serving"]
```

Không truyền file lớn qua Airflow XCom. Task chỉ truyền `source_id`, `object_id`, trạng thái và ID snapshot; bytes nằm trong MinIO.

## 2. Trạng thái pipeline hiện tại

### 2.1. Các pipeline đã có

| DAG | Trạng thái | Nhiệm vụ |
| --- | --- | --- |
| `static_source_landing` | Đã triển khai và đã chạy | Chọn/tải dữ liệu tĩnh, publish payload + manifest vào MinIO, đăng ký `meta.source_objects`, audit Meta. |
| `static_source_to_bronze` | Đã triển khai và đã chạy | Discover raw object chưa có kết quả hợp lệ, parse theo nguồn, chạy QA, ghi bảng Bronze và lineage. |
| `gsmap_now_ingest` | Đã triển khai | Gauge NOW: fetch vào staging, cắt AOI, commit scoped Raw/Meta, parse raster slice và cleanup Raw transient sau 7 ngày. |
| `gsmap_standard_ingest` | Đã triển khai và tối ưu backfill | Gauge Standard: 90 ngày/run, resume theo object thiếu, một FTP session/ngày, scoped Raw durable → Bronze. |
| `era5_land_ingest` | Đã chạy provider thật | ERA5-Land tối đa 12 file tháng lịch sử và 12 file ngày gần hiện tại/run, bbox phủ đủ cell biên AOI, scoped Raw durable và accumulation gốc trong Bronze. |
| `ifs_ingest` | Đã kiểm tra mẫu API, chờ kiểm chứng toàn tuyến với mốc mới | IFS HRES Single Runs theo cycle 6 giờ, từ 01/01/2026 00 UTC. Tải Open-Meteo, commit Raw/Meta và parse forecast grid vào Bronze. |
| `silver_basin_topology` | Đã ghi 179 basin Sơn La vào hai bảng Silver | Pin Bronze snapshot, chọn revision HydroBASINS/BasinATLAS, lọc ID theo `hydrological_aoi.geoparquet`, normalize L12, dựng topology, DQ/quarantine, MERGE và audit Meta. |
| `silver_weather_aggregation` | Đã triển khai; người dùng xác nhận hoàn tất implementation | Pin snapshot, weight grid–basin, normalize/aggregate/DQ theo tháng, ưu tiên GSMaP, MERGE giới hạn tháng, manifest và Meta audit. Backfill/nghiệm thu từng run xem log và Meta. |
| `silver_road_network` | Đã triển khai và smoke test | Pin OSM/basin, chuẩn hóa way, dựng graph, tính road–basin, DQ/quarantine và công bố ba snapshot đã audit. |
| `silver_river_crossings` | V2 đã publish 8.410 dòng ở Sơn La | Pin Road/River/Basin và Bronze OSM đã audit, tìm điểm trong AOI bằng Sedona, phân loại theo tag OSM, DQ/quarantine và publish idempotent. [Luồng chạy](../src/flashflood_data/pipelines/silver_crossings/README.md). |

Hai DAG static đều `schedule=None`, `catchup=False` và mặc định pause khi tạo. Bốn DAG weather có
schedule riêng, `catchup=False`, `max_active_runs=1` và cũng pause khi tạo. Việc chạy lại là
idempotent theo object và kết quả đã publish, không dựa vào DAG run ID. DAG Silver basin là manual,
pause mặc định và dùng build signature để `build/repair/skip`. Runtime Airflow đã import các DAG.
Lakehouse local phải reset một lần trước khi chạy contract raster slice;
credential, quota, latency và payload thật của từng provider vẫn phải được xác minh riêng.

### 2.2. Silver basin topology hiện có

`silver_basin_topology` là vertical slice Bronze → Silver đầu tiên. Airflow chỉ lập plan và gọi
gateway nội bộ; Spark driver chạy ngoài scheduler. Application đọc đúng snapshot
`bronze.basin_polygon_raw` đã pin, lọc hai source object hiện hành, rồi chạy:

```text
revision selection → normalize Spark/Sedona → DQ → topology → DQ
→ MERGE dim_basin/basin_edge → quarantine → result manifest → Meta audit/lineage
```

Success chỉ được ghi sau khi Airflow đối chiếu application ID, pipeline run ID, build signature và
toàn bộ output snapshot trong manifest. Lineage giữ cả Bronze snapshot và hai Raw object nguồn.
Smoke integration đã ghi/đọc/xóa hai bảng Silver tạm qua Polaris/MinIO; lần publish production đầu
tiên vẫn do người vận hành trigger sau khi bật Spark profile.

### 2.3. Dữ liệu đã có

Snapshot kiểm tra gần nhất của static pipeline có sáu bảng Bronze:

| Bảng | Số dòng | Nội dung |
| --- | ---: | --- |
| `bronze.basin_polygon_raw` | 1.194.591 | HydroBASINS và BasinATLAS level 12. |
| `bronze.river_reach_raw` | 1.428.959 | HydroRIVERS Asia. |
| `bronze.admin_boundary_raw` | 12.012 | Địa giới Sơn La và GADM. |
| `bronze.raster_coverage` | 111 | Chỉ mục band/tile của DEM, SoilGrids, WorldCover, WorldPop. |
| `bronze.historical_event_raw` | 32 | Dòng bằng chứng sự kiện lũ giữ theo nguồn. |
| `bronze.osm_feature_raw` | 763.704 | OSM thuộc các nhóm phục vụ lũ. |

Raw payload tương ứng nằm trong MinIO. `raster_coverage` chỉ lưu metadata band/tile; pixel vẫn nằm trong file Raw.
Weather cũ theo từng ô là dữ liệu thử nghiệm không tương thích contract mới. Sau reset và trigger,
pipeline tạo `silver.source_grid`, `bronze.weather_raster_slice` và `meta.object_lifecycle`.

### 2.4. Nguồn hiện nằm trong static pipeline

| Source ID | Đích Bronze |
| --- | --- |
| `sonla_admin_2025` | `admin_boundary_raw` |
| `gadm_vnm_4_1` | `admin_boundary_raw` |
| `hydrobasins_v1c` | `basin_polygon_raw` |
| `basinatlas_v10` | `basin_polygon_raw` |
| `hydrorivers_v10` | `river_reach_raw` |
| `worldpop_vnm_2025` | `raster_coverage` |
| `geofabrik_vietnam_snapshot` | `osm_feature_raw` |
| `cop_dem_glo30_2024_1` | `raster_coverage` |
| `soilgrids_2_0` | `raster_coverage` |
| `esa_worldcover_2021_v200` | `raster_coverage` |

`historical_flood_evidence_2020_2026` đã được gỡ khỏi cấu hình của cả hai static DAG. Raw object, Meta audit/lineage và 32 dòng `bronze.historical_event_raw` từ các lần chạy trước vẫn được giữ để pipeline flood-event riêng tiếp quản mà không ingest lại.

### River Network — triển khai code 15/11/2026

DAG manual `silver_river_network` có bốn task. `plan_river_network` pin các snapshot
đầu vào và chọn mạng HydroRIVERS cùng basin version. `build_river_network` dùng
Spark/Sedona để chuẩn hóa reach, dựng graph theo NEXT_DOWN, kiểm tra cycle và đo
phần giao với basin Sơn La. Core ghi `silver.dim_river_reach`,
`silver.river_reach_edge` và `silver.river_basin`.

Sau core, `enrich_river_osm` cập nhật tên và OSM way ID, còn
`refresh_river_hydraulics` cập nhật chênh cao, slope và QA thủy lực. Hai task có
snapshot đầu vào, build signature và audit riêng. Ba task ghi chạy qua pool
`silver_writer`. Đổi riêng snapshot OSM hoặc DEM chỉ làm mới nhánh liên quan.

Có kiểm thử config/planner/runtime, fixture Spark/Sedona và publish ba bảng Iceberg tạm;
retry giữ snapshot nếu dữ liệu không đổi. Preview chỉ đọc dữ liệu thật đã qua DQ: 43.512 reach,
43.512 edge, 2.208 quan hệ với 179 basin, 0 reject. Chưa publish River production. Meta audit bị gián đoạn có thể hoàn tất từ manifest;
manifest có snapshot đã mất sẽ chạy lại application idempotent. Mọi fatal gate chạy trước
business commit; row rejects vẫn được quarantine độc lập. Chưa tự trigger production hoặc
restart Airflow đang phục vụ các run repair.

Đọc từng file và lệnh triển khai tại [README của River](../src/flashflood_data/pipelines/silver_river/README.md).

### 2.5. Kế hoạch Silver còn lại — 08/11/2026

**Gate dữ liệu mới phát hiện:** national hydro AOI chưa chứa đủ local Sơn La,
gây thiếu 16 HydroRIVERS reach và một số cell GSMaP/ERA5. Hai basin liên quan đã
có trong Bronze/Silver basin. [Plan AOI/coverage repair](superpowers/plans/2026-11-08-aoi-coverage-repair.vi.md)
đã apply AOI và bổ sung 16 reach HydroRIVERS vào Raw/Bronze; Weather repair theo campaign còn cần theo dõi toàn lịch sử. River triển khai code ngày 15/11, chưa nghiệm thu production.

Ngoài Static Feature teammate đang triển khai, còn **6 nhóm domain / 7 DAG**.
Không triển khai DAG Exposure gom chung. Chi tiết từng file, thứ tự triển khai và
phân công đề xuất ở [master plan Silver](superpowers/plans/2026-11-08-silver-remaining-pipelines.vi.md).

| Pipeline | Input chính | Đầu ra | Dependency cần chờ |
| --- | --- | --- | --- |
| River Network — code 15/11 | HydroRIVERS Bronze + Meta object revision + basin | Reach, river edge, river–basin | Đã có DAG và fixture; chờ triển khai image/chạy production |
| Flood Event Mentions → Silver Flood Events (hai DAG) | News/historical Bronze + basin | Document version, mention, event/evidence, event–basin | Bronze evidence đủ trước production |
| Facilities | OSM Bronze + basin | Facility, facility–basin | Không cần River |
| Population | WorldPop Bronze/Meta + exposure AOI | Population cell có revision, cell registry | Không cần River/Static Feature |
| Road Network | OSM Bronze + basin | Road node/edge, road–basin | Đã có DAG và schema, chạy production sau review preview |
| River Crossings | Road + River Silver, Bronze OSM | `silver.river_crossing` có tag OSM, snapshot refs và DQ | Đã publish v2 từ các snapshot đã audit |

Các domain dùng chung Spark/DQ/publisher/audit, có package/config/DAG riêng.
Population serialize writer `source_grid` với weather; không tạo registrar khác.
Facilities/Population/Road có thể phát triển độc lập; chỉ Crossing cần chờ hai network.
Road Network đã có ba schema trong registry Iceberg. Xem [README của Road](../src/flashflood_data/pipelines/silver_road/README.md) để đọc theo từng task.

### 2.6. Danh mục dân cư và công trình dùng chung cho KG và định tuyến

Luồng đã có code ngày 16/12/2026. Dashboard dùng file ghim mô phỏng cho các release cũ. Thực hiện [trình tự trigger trong README pipeline](../src/flashflood_data/pipelines/silver_settlements/README.md#chạy-lần-đầu) để một release mới đọc danh mục đã công bố. [Schema theo tầng](schema_contract/data.md#silverdim_settlement--settlement_id-settlement_version-đã-có-code) · [Phép đo mô phỏng đã thực hiện](runbooks/road_access_study/README.md)

```mermaid
flowchart LR
  GN["GeoNames VN.zip trong Raw"] --> GNB["bronze.geonames_place_raw"]
  OR["OSM PBF đã có trong Raw"] --> OB["bronze.osm_feature_raw"]
  GNB --> DS["silver.dim_settlement"]
  OB --> DS
  OB --> F["silver.dim_facility + facility_basin"]
  OB --> RN["Mạng đường Silver đã audit"]
  DS --> AP["silver.road_access_point"]
  F --> AP
  RN --> AP
  RN --> RP["Hồ sơ thời gian di chuyển"]
  DS --> KG["KG Graph Sync"]
  F --> KG
  AP --> KG
  RP --> KG
  KG --> GI["Gold Impact + release dashboard"]
  WP["WorldPop Silver theo basin"] --> GI
```

#### Ownership và thứ tự triển khai

| Bước | Pipeline và file liên quan | Đầu ra và điều kiện bàn giao |
| --- | --- | --- |
| 1 | Thêm `geonames_vnm` vào `config/sources/`, adapter Landing và `config/pipelines/static_landing.yaml`. Đăng ký parser trong `config/pipelines/static_bronze.yaml`, triển khai trong `pipelines/static_bronze` và schema Iceberg. | Hai DAG static hiện có xử lý riêng nguồn GeoNames. Tái sử dụng `VN.zip` local nếu khớp checksum. Đối soát Raw/Meta, khóa hàng Bronze, quarantine và skip khi chạy lại cùng payload. |
| 2a | DAG `silver_settlements` đọc snapshot bằng PyArrow và dùng chỉ mục Shapely cho tập điểm cấp tỉnh. Facilities tiếp tục dùng Spark/Sedona. | Ghim revision GeoNames, OSM và ranh tỉnh/xã cùng `basin_version`. Công bố `dim_settlement` sau khi kiểm khóa nguồn, kết quả hợp nhất, hình học và FK. Giữ lineage tới tất cả đối tượng nguồn của lần build. |
| 2b | Mở rộng quy tắc facility trong `config/pipelines/static_bronze_osm.yaml` và `config/pipelines/silver/facilities.yaml`. Tái dùng pipeline `silver_facilities`. | Kiểm kê ứng viên từ OSM theo khóa `osm_type + osm_id`. Nếu thiếu feature hoặc tag trong Bronze, parse lại đúng object PBF đã có trong Raw với phiên bản chính sách mới. Dùng tag chức năng xác định loại, giữ ID facility, ghi `dim_facility` và `facility_basin` vào cùng bundle đã audit. |
| 3 | Chuyển input trong `pipelines/silver_road_access_points/reader.py`, `runtime.py`, `schemas.py`. | Đọc hai danh mục đã audit và đúng phiên bản Road. Giữ trạng thái `too_far`/`ambiguous`, ghi cặp khóa danh mục cho mỗi điểm. Build signature chứa các snapshot danh mục, graph, AOI và cấu hình ghép. |
| 4 | Chỉnh `pipelines/knowledge_graph/runtime.py` và `projection.py`, tăng phiên bản mapping. Chạy `kg_graph_sync`, rồi `gold_impact_and_publish`. | Graph mới ghim đúng snapshot danh mục mà Access Points đã dùng. `SettlementNode` và `FacilityNode` tồn tại dù chưa có `SNAPPED_TO`. Impact đọc graph `READY` và giữ release cũ theo snapshot của nó. |
| 5 | Chuyển dashboard sang danh mục chính thức theo release. | So sánh theo khóa nguồn các điểm giữa preview và Silver. Giữ lựa chọn A/B và ghim thủ công. Khi release mới đã có danh mục chính thức, dùng dữ liệu theo release để tránh trùng với file preview. |

Bước 2a và 2b có thể thực hiện song song sau khi đã có các đầu vào tương ứng. Nếu chỉ mở rộng policy để giữ địa điểm/công trình trong OSM Bronze, kiểm tra fingerprint của các đầu vào thuộc mạng đường. Có thể dùng lại phiên bản Road và Crossing đã audit khi hình học, tag định tuyến, topology, AOI và basin version vẫn tương thích. `silver_road_routing_profile` chạy cho cấu hình ETA mới khi chưa có hồ sơ phù hợp. `silver_population` chạy khi thay WorldPop, địa giới dùng để tổng hợp hoặc basin version. Các địa danh mới cung cấp vị trí xuất phát cho kiểm tra tiếp cận, còn số dân tiếp tục lấy từ WorldPop.

#### Kiểm tra trước khi đổi luồng đọc

1. Chạy lặp lại cùng bộ snapshot và cấu hình phải skip hoặc giữ đúng khóa và số hàng. Khi nguồn thay đổi, bản công bố mới phải truy vết được tới đúng Raw objects. Địa danh hoặc công trình biến mất ở revision mới vẫn tra được trong snapshot đã ghim của các release cũ.
2. Kiểm một địa danh có trong cả hai nguồn, một địa danh có nhiều ứng viên trùng tên và một điểm quá xa đường. Xác nhận trường hợp thứ nhất giữ hai bằng chứng nguồn dưới một ID, trường hợp thứ hai có cảnh báo, trường hợp thứ ba vẫn có node dân cư trong KG.
3. Chọn một trường học bổ sung có tag chức năng đủ căn cứ. Theo dõi cùng `facility_id` từ danh mục qua bản ghép đường đến `FacilityNode` và quan hệ với basin tương ứng. Các điểm sơ tán xác minh vẫn dùng bằng chứng riêng.
4. Chỉ công bố graph sau khi đối soát FK và snapshot tương thích. Nếu đầu ra Silver chưa hoàn chỉnh, dashboard tiếp tục phục vụ release đã công bố. Kiểm lại một release cũ và một release mới để bảo đảm truy vết được cả hai cách định danh.

## 3. Pipeline `static_source_landing` hiện có

### 3.1. Nhiệm vụ

DAG thực hiện bốn ranh giới chính:

1. Đăng ký source và dataset registry trong Meta.
2. Chuẩn bị, kiểm tra và publish raw payload + manifest vào MinIO.
3. Commit inventory object vào `meta.source_objects`.
4. Audit object đã đăng ký và chỉ dọn staging sau khi commit thành công.

DAG hỗ trợ cả hai loại nguồn:

- Adapter remote có thể resolve và tải từ provider.
- Adapter `existing` chọn file đã có trong dataset/catalog rồi publish vào MinIO.

Vì vậy DAG không chỉ kiểm tra file rồi ghi metadata. Đối với source có adapter tải dữ liệu, Landing gọi resolve/fetch; đối với source `existing`, Landing tái sử dụng file đã có.

### 3.2. Luồng task trong Airflow

```mermaid
flowchart TD
  A["register_meta_registry"] --> P1
  subgraph SG["Mỗi source_id"]
    P1["publish_source"] --> R1["register_batch"]
    R1 --> C1["cleanup_batch"]
    C1 --> AU["audit_registered_meta"]
  end
  AU --> N["source kế tiếp"]
  N --> SUM["publish_run_summary"]
```

Các source group hiện được nối tuần tự. Các thao tác publish/register dùng Airflow pool `source_landing_writer` để tránh nhiều writer cùng sửa inventory.

### 3.3. Luồng code theo thứ tự chạy

| Thứ tự | Hàm/lớp | File | Vai trò |
| ---: | --- | --- | --- |
| 1 | `static_source_landing_dag()` | [`pipelines/static_landing/airflow.py`](../src/flashflood_data/pipelines/static_landing/airflow.py) | Khai báo DAG, source group và dependency; file dưới `airflow/dags` chỉ import DAG này. |
| 2 | `register_meta_registry()` | cùng `airflow.py` | Đọc registry source/dataset rồi seed Meta. |
| 3 | `build_static_landing_service()` | [`pipelines/static_landing/runtime.py`](../src/flashflood_data/pipelines/static_landing/runtime.py) | Ghép config, catalog, MinIO, Iceberg, fetcher và service. |
| 4 | `StaticSourceLandingService.prepare_run()` | [`src/flashflood_data/pipelines/static_landing/pipeline.py`](../src/flashflood_data/pipelines/static_landing/pipeline.py) | Tạo staging và inventory các source local đúng một lần trong service instance. |
| 5 | `acquire_validated_assets()` | [`src/flashflood_data/pipelines/static_landing/acquisition.py`](../src/flashflood_data/pipelines/static_landing/acquisition.py) | Resolve, fetch/reuse và validate asset; không harmonize. |
| 6 | `prepare_source_objects()` | cùng file | Chọn object chính xác; đóng gói shapefile sidecar thành ZIP xác định. |
| 7 | `StaticSourceLandingService.publish_source()` | `pipelines/static_landing/pipeline.py` | Tính checksum/object ID, publish payload + manifest bất biến. |
| 8 | `ObjectPublisher` | [`src/flashflood_data/storage/object_store.py`](../src/flashflood_data/storage/object_store.py) | Ghi object vào MinIO và phát hiện conflict. |
| 9 | `SourceObjectInventory.register_many()` | [`src/flashflood_data/storage/iceberg.py`](../src/flashflood_data/storage/iceberg.py) | Commit các hàng `meta.source_objects` trong một snapshot. |
| 10 | `audit_registered_batch()` | [`src/flashflood_data/pipelines/static_landing/audit.py`](../src/flashflood_data/pipelines/static_landing/audit.py) | Đối soát batch đăng ký, ghi run/quality/snapshot. |
| 11 | `cleanup_batch()` | `airflow.py` và `pipeline.py` | Dọn staging/local copy sau khi MinIO và Iceberg đã được xác minh. |
| 12 | `publish_run_summary()` | file DAG | Tổng hợp completed/failed source; làm run fail nếu thiếu source. |

### 3.4. Cấu hình liên quan

| File | Chức năng |
| --- | --- |
| [`config/pipelines/static_landing.yaml`](../config/pipelines/static_landing.yaml) | Source nào được land, mode individual/bundle, selection và basin level 12. |
| [`config/shared/metadata.yaml`](../config/shared/metadata.yaml) | Provider/source registry và dataset registry của static pipeline. |
| [`config/sources/`](../config/sources/) | Source spec, adapter, version, license và setting truy cập. |
| [`config/study_area.yaml`](../config/study_area.yaml) | AOI và threshold QA dùng bởi source adapter. |
| [`.env.example`](../.env.example) | Tên biến môi trường; secrets thật chỉ nằm trong `.env` hoặc Airflow Connection. |

### 3.5. Object identity và tính bất biến

`object_id` được tạo xác định từ:

```text
source_id
 source_version
 asset_id
 selection đã canonicalize
 checksum payload
 manifest_schema_version
```

Cùng identity và bytes sẽ được tái sử dụng. Cùng identity nhưng bytes/manifest khác sẽ báo conflict. Manifest không chứa credentials. Staging có thể bị dọn, nhưng payload đã commit trong MinIO không bị xóa.

## 4. Pipeline `static_source_to_bronze` hiện có

### 4.1. Nhiệm vụ

DAG đọc inventory Raw, chỉ chọn object cần xử lý và chia thành work batch theo source. Sơn La
admin dùng 25 object/batch, SoilGrids dùng 16 object/batch; source khác mặc định một object.
Task tải object từ MinIO vào temporary directory, parse, chạy quality gate rồi thay thế atomically
toàn bộ lát Bronze của batch trong một snapshot. Quality và lineage vẫn có scope theo từng object.
Checksum/container/CRS lỗi chặn object; feature lỗi được tách sang quarantine; feature sửa được
vẫn publish với warning. Một object fatal không còn làm mất các object tốt trong cùng batch.

### 4.2. Luồng task

```mermaid
flowchart LR
  C["config/pipelines/static_bronze.yaml"] --> D["discover_batches(source_id)"]
  SO["meta.source_objects"] --> D
  D -->|"danh sách batch object_id"| M["dynamic mapped process_batch"]
  M --> DL["download + verify checksum"]
  DL --> P["parser theo source"]
  P --> QA["DQ theo object + feature"]
  QA --> Q["quarantine rejected object/row"]
  QA --> W["replace object tốt + xóa slice object blocked"]
  Q --> W
  W --> PM["snapshot + quality + lineage + succeeded run"]
```

Mỗi `source_id` luôn có task discover. Chỉ object chưa có kết quả publish hợp lệ mới được đưa
vào batch. Batch size không đổi grain của dữ liệu và không làm mất khả năng retry theo object ở
lần discover tiếp theo.

### 4.3. Điều kiện để một object được skip

Object chỉ được coi là đã xử lý khi đồng thời có:

1. Lineage khớp `object_id`, bảng đích và `mapping_version`.
2. `meta.pipeline_runs` có trạng thái `succeeded` hoặc `succeeded_with_warning` và
   `published_at` khác null.
3. Lát dữ liệu của `object_id` vẫn tồn tại trong bảng Bronze.

Thay parser version, thay OSM policy hoặc dùng `force_reprocess=true` sẽ xử lý lại object. Việc ghi dùng replace-by-object nên retry không append thêm cùng một lát dữ liệu.

### 4.4. Luồng code theo thứ tự chạy

| Thứ tự | Hàm/lớp | File | Vai trò |
| ---: | --- | --- | --- |
| 1 | `static_source_to_bronze_dag()` | [`pipelines/static_bronze/airflow.py`](../src/flashflood_data/pipelines/static_bronze/airflow.py) | Tạo discover task và mapped parse; file dưới `airflow/dags` chỉ import DAG này. |
| 2 | `load_bronze_config()` | [`src/flashflood_data/pipelines/static_bronze/config.py`](../src/flashflood_data/pipelines/static_bronze/config.py) | Validate target table, parser version, batch size và source status. |
| 3 | `build_bronze_service()` | [`src/flashflood_data/pipelines/static_bronze/runtime.py`](../src/flashflood_data/pipelines/static_bronze/runtime.py) | Ghép inventory, MinIO, Iceberg writer, Meta recorder và OSM policy. |
| 4 | `BronzeService.discover()` | [`src/flashflood_data/pipelines/static_bronze/pipeline.py`](../src/flashflood_data/pipelines/static_bronze/pipeline.py) | Đối chiếu raw object, run, lineage và lát Bronze. |
| 5 | `BronzeService.process_batch()` / `process_object()` | cùng file | Batch Admin/SoilGrids hoặc xử lý một object; download, verify, parse, QA, commit và publish Meta. |
| 6 | parser vector/raster | [`src/flashflood_data/pipelines/static_bronze/parsers.py`](../src/flashflood_data/pipelines/static_bronze/parsers.py) | Chuyển raw payload static thành row source-faithful. Parser event thuộc pipeline `flood_events`. |
| 7 | parser OSM | [`src/flashflood_data/pipelines/static_bronze/osm.py`](../src/flashflood_data/pipelines/static_bronze/osm.py) | Stream PBF theo batch và lọc nhóm phục vụ lũ. |
| 8 | `check_parsed_rows()` | [`src/flashflood_data/pipelines/static_bronze/quality.py`](../src/flashflood_data/pipelines/static_bronze/quality.py) | Kiểm tra nonempty, key, geometry, bbox và raster metadata. |
| 9 | `IcebergTableStore` | [`src/flashflood_data/storage/iceberg_tables.py`](../src/flashflood_data/storage/iceberg_tables.py) | Ensure table và replace atomically một hoặc nhiều object trong một snapshot. |
| 10 | `MetaRecorder` | [`src/flashflood_data/shared/metadata/service.py`](../src/flashflood_data/shared/metadata/service.py) | Ghi pipeline run, quality, snapshot reference và lineage edge. |

### 4.5. Cấu hình và schema

| File | Chức năng |
| --- | --- |
| [`config/pipelines/static_bronze.yaml`](../config/pipelines/static_bronze.yaml) | `source_id → target_table`, parser version, batch size và QA rules. |
| [`config/pipelines/static_bronze_osm.yaml`](../config/pipelines/static_bronze_osm.yaml) | Các tag hydrology, hydraulic structure, transport và critical facility được giữ. |
| [`src/flashflood_data/storage/iceberg_schemas.py`](../src/flashflood_data/storage/iceberg_schemas.py) | Arrow schema và business key của Meta/Bronze. |
| [`src/flashflood_data/storage/iceberg_tables.py`](../src/flashflood_data/storage/iceberg_tables.py) | Tạo/ghi bảng Iceberg qua Polaris. |

## 5. Dữ liệu đi qua hệ thống hiện tại như thế nào

Ví dụ một file HydroBASINS:

```text
Provider/archive hoặc file local
  → adapter resolve/fetch/validate
  → chọn basin L12 giao Việt Nam + một hop thượng nguồn
  → giữ nguyên polygon được chọn và lọc BasinATLAS theo allowlist
  → chọn HydroRIVERS giao AOI nhưng giữ nguyên toàn bộ reach
  → ghi Shapefile subset + đóng ZIP xác định trong staging
  → raw/static/hydrobasins_v1c/.../hydrobasins_l12_vietnam_h1.zip trên MinIO
  → manifest.json trên MinIO
  → meta.source_objects(object_id, URI, checksum, selection, ...)
  → BronzeService tải ZIP từ MinIO
  → parse từng polygon
  → bronze.basin_polygon_raw
  → meta.pipeline_runs
  → meta.quality_results
  → meta.table_snapshot_ref
  → meta.lineage_edges
```

AOI `vietnam_hydrological_aoi.geoparquet` và checksum của nó nằm trong selection/manifest.
Provider archive đầy đủ ở local `dataset/` không được copy vào MinIO cho ba nguồn hydro này.

Ví dụ raster DEM/SoilGrids:

```text
GeoTIFF Raw trên MinIO
  → meta.source_objects
  → parser đọc header/band
  → bronze.raster_coverage
```

Pixel không bị nhân thành hàng trong `raster_coverage`.

Flood event legacy đã lưu:

```text
Lu_Son_La_2020_2026.xlsx
  → source existing
  → MinIO Raw + meta.source_objects
  → parse row theo STT/vị trí dòng
  → bronze.historical_event_raw
```

Luồng trên mô tả dữ liệu đã có; hai static DAG không còn tạo hoặc parse object flood-event mới. Pipeline riêng ở mục 8 sẽ tiếp quản source và dữ liệu legacy này.

## 6. Cách đọc code hiện tại

Thứ tự dưới đây giúp người mới hiểu pipeline mà không phải đọc toàn repository:

1. [`compose.yaml`](../compose.yaml): service, volume và environment của MinIO, Polaris, Airflow.
2. [`config/pipelines/static_landing.yaml`](../config/pipelines/static_landing.yaml): danh sách và cách đóng gói source.
3. [`pipelines/static_landing/README.md`](../src/flashflood_data/pipelines/static_landing/README.md): nhiệm vụ và thứ tự đọc.
4. [`pipelines/static_landing/airflow.py`](../src/flashflood_data/pipelines/static_landing/airflow.py): graph Airflow của Landing.
5. [`pipelines/static_landing/runtime.py`](../src/flashflood_data/pipelines/static_landing/runtime.py): composition root.
6. [`pipelines/static_landing/models.py`](../src/flashflood_data/pipelines/static_landing/models.py): contract truyền giữa task.
7. [`pipelines/static_landing/acquisition.py`](../src/flashflood_data/pipelines/static_landing/acquisition.py): resolve/fetch/reuse/select asset.
8. [`pipelines/static_landing/pipeline.py`](../src/flashflood_data/pipelines/static_landing/pipeline.py): transaction publish → register → cleanup.
9. [`storage/object_store.py`](../src/flashflood_data/storage/object_store.py): cách ghi/đọc MinIO.
10. [`storage/iceberg.py`](../src/flashflood_data/storage/iceberg.py): inventory `source_objects`.
11. [`pipelines/static_bronze/README.md`](../src/flashflood_data/pipelines/static_bronze/README.md): ranh giới Raw → Bronze.
12. [`pipelines/static_bronze/airflow.py`](../src/flashflood_data/pipelines/static_bronze/airflow.py): discover và dynamic mapping.
13. [`pipelines/static_bronze/pipeline.py`](../src/flashflood_data/pipelines/static_bronze/pipeline.py): transaction parse và publish.
14. [`pipelines/static_bronze/parsers.py`](../src/flashflood_data/pipelines/static_bronze/parsers.py): row được tạo như thế nào.
15. [`shared/metadata/service.py`](../src/flashflood_data/shared/metadata/service.py): run, DQ, snapshot và lineage.
16. [`docs/schema_contract/data.md`](schema_contract/data.md): ý nghĩa và grain của các bảng.

## 7. Kiến trúc pipeline mục tiêu

Từ ngày 10/10/2026, toàn bộ Bronze → Silver dùng kiến trúc trong
[spark_bronze_to_silver_architecture.md](spark_bronze_to_silver_architecture.md). Airflow điều phối,
Spark/Sedona xử lý ETL và commit Iceberg; Python job chỉ giữ các thuật toán hydrology raster, graph
hoặc NLP không phù hợp với Spark SQL. Các mô tả “Python/PyIceberg writer” trong plan Silver cũ đã bị
thay thế bởi execution contract này.

Static, flood event và weather dùng chung MinIO, Iceberg Meta, DQ và lineage, nhưng mỗi domain có DAG và nhịp cập nhật riêng.

```mermaid
flowchart TD
  subgraph Static["Static domain — hiện có"]
    SL["static_source_landing"] --> SB["static_source_to_bronze"]
  end

  subgraph Event["Flood evidence domain — mục tiêu"]
    FL["flood_evidence_landing"] --> FB["flood_evidence_to_bronze"]
    FB --> FH["flood_event_harmonize"]
  end

  subgraph Weather["Weather ingest — đã có; basin Silver/Gold — mục tiêu"]
    GN["gsmap_now_ingest<br/>scoped Raw → raster slice"]
    GS["gsmap_standard_ingest<br/>scoped Raw → raster slice"]
    EI["era5_land_ingest<br/>Landing → Raw/Meta → Bronze"]
    II["ifs_ingest<br/>Landing → Raw/Meta → Bronze"]
    GN --> ASSET["weather_bronze_updated"]
    GS --> ASSET
    EI --> ASSET
    II --> ASSET
    ASSET --> WS["silver_weather_aggregation<br/>Spark/Sedona"]
    WS --> WG["weather_silver_to_gold"]
    WG --> TH["threat_b0_b3"]
  end

  SL --> RAW["MinIO Raw + Iceberg Meta"]
  FL --> RAW
  GI --> RAW
  EI --> RAW
  II --> RAW

  SB --> BR["Iceberg Bronze"]
  FB --> BR
  GI --> BR
  EI --> BR
  II --> BR
  FH --> SI["Iceberg Silver"]
  WS --> SI
  WG --> GO["Iceberg Gold"]
```

Weather có **một ingest DAG cho mỗi source**. Trong mỗi DAG, Landing và Bronze là hai TaskGroup nối tiếp nhau:

```text
plan/fetch
  → commit Raw + Meta
  → verify Raw coverage + advance acquisition watermark
  → discover mọi Raw object chưa có Bronze hợp lệ
  → parse/QA/commit Bronze
  → phát asset event
```

Cách tổ chức này giảm độ trễ và giúp vận hành theo source, nhưng vẫn giữ ranh giới commit rõ ràng:

- Raw đã commit không bị rollback nếu Bronze lỗi.
- Lần chạy sau discover lại Raw chưa parse và tiếp tục Bronze.
- Asset event chỉ là tín hiệu đánh thức downstream; Meta và snapshot đã publish mới là nguồn sự thật.
- Silver và Gold là DAG dùng chung, không nằm trong ingest DAG của provider; Silver gọi Spark application độc lập.
- DAG chỉ orchestration; planner, provider adapter, parser, QA và storage transaction nằm trong package Python.
- Backfill, catch-up và polling dùng chung service; chúng chỉ khác khoảng thời gian cần lập kế hoạch.
- Không xóa raw object hoặc snapshot cũ khi provider phát hành revision mới.

Không gom Raw → Gold vào một DAG lớn vì retry một provider không nên chạy lại toàn bộ Silver/Gold. Cũng không tách Landing và Bronze thành sáu DAG nhỏ vì sẽ tăng số DAG, cấu hình trigger và điểm cần theo dõi mà không tạo thêm ranh giới dữ liệu cần thiết.

## 8. Pipeline flood event riêng

### 8.1. Lý do tách

Flood event có vòng đời khác dữ liệu static:

- Bằng chứng được bổ sung theo đợt và từ nhiều tài liệu.
- Một tài liệu có thể nhắc nhiều event; một event có thể có nhiều tài liệu.
- Thông tin ngày, địa danh, severity và footprint có thể được hiệu chỉnh.
- Cần revision, confidence, evidence role và quan hệ nhiều-nhiều với basin.

### 8.2. Ba DAG mục tiêu

#### `flood_evidence_landing`

Nhận XLSX, CSV, PDF, DOCX, HTML hoặc output crawler; lưu từng tài liệu/file bất biến; đăng ký `meta.source_objects`. File trùng checksum được tái sử dụng.

#### `flood_evidence_to_bronze`

Parse raw object thành `bronze.historical_event_raw`. Bronze giữ văn bản và field theo nguồn; không quyết định hai dòng có phải cùng một event hay không.

#### `flood_event_harmonize`

Chuẩn hóa vào:

- `silver.source_document`
- `silver.document_chunk`
- `silver.observed_flood_event`
- `silver.event_evidence`
- `silver.event_basin`

### 8.3. Quy tắc ID và revision

Không dùng số thứ tự dòng làm ID dài hạn.

| ID | Quy tắc |
| --- | --- |
| `source_record_id` | ID ổn định do collection cấp; không đổi khi sắp xếp file. |
| `source_document_id` | ID xác định từ định danh nguồn/URL và checksum tài liệu. |
| `flood_event_id` | ID nghiệp vụ ổn định của event đã resolve. |
| `event_revision` | Tăng khi diễn giải chuẩn hóa của event thay đổi. |
| `evidence_id` | ID của bằng chứng cụ thể liên kết event–document chunk. |

Quy tắc chạy lại:

- Cùng raw checksum: skip.
- Tài liệu mới cho event cũ: thêm evidence, giữ `flood_event_id`.
- Thuộc tính event thay đổi: tạo `event_revision` mới.
- Event mới: tạo `flood_event_id` mới.
- Chỉ có điểm/địa danh thì `affected_area_km2` để null; chỉ footprint đủ tin cậy mới tính diện tích giao basin.

### 8.4. Tổ chức file mục tiêu

```text
airflow/dags/
├── flood_news_landing.py
├── flood_news_to_bronze.py
├── flood_event_mentions.py
└── silver_flood_events.py

config/pipelines/
├── flood_news/
│   ├── landing.yaml
│   └── bronze.yaml
└── flood_events/
    ├── mentions.yaml
    └── events.yaml

src/flashflood_data/pipelines/
├── flood_news/              # URL → Raw → bài báo Bronze
└── flood_events/            # tài liệu/mention → event → basin Silver
```

Mỗi thư mục pipeline có `README.md`, `airflow.py`, `runtime.py` và các file nghiệp vụ đặt cạnh
nhau. File dưới `airflow/dags/` chỉ import DAG; không tạo lại tầng `orchestration` hoặc chia
thành nhiều package kỹ thuật lồng nhau.

### 8.5. Migration khỏi static pipeline

Trạng thái migration:

1. Đã gỡ source khỏi `EXPECTED_SOURCE_IDS`, danh sách CLI mặc định, `config/pipelines/static_landing.yaml` và `config/pipelines/static_bronze.yaml`; hai static DAG không còn tạo task cho flood event.
2. Giữ tạm source/dataset declaration trong `config/shared/metadata.yaml` cùng adapter/parser/schema để dữ liệu legacy vẫn có contract trong lúc chưa có pipeline mới.
3. Tạo event configs, service và DAG mới.
4. Cho event Bronze service nhận cả source legacy `historical_flood_evidence_2020_2026` và source dài hạn `son_la_flood_evidence_compilation`.
5. Kiểm tra pipeline mới nhận ra object/snapshot đã publish và không tạo trùng.
6. Chuyển source/dataset declaration sang Meta config của event pipeline; sau đó mới bỏ declaration tương ứng khỏi `config/shared/metadata.yaml`.
7. Giữ nguyên raw object, Meta lineage và dữ liệu `bronze.historical_event_raw` hiện có.

Không cần ingest lại Raw chỉ vì thay owner DAG.

## 9. Pipeline weather động

### 9.1. Vai trò của ba nguồn

| Nguồn/product | Vai trò chính | Biến dự kiến |
| --- | --- | --- |
| GSMaP Gauge Standard | Mưa lịch sử đã hiệu chỉnh gauge | precipitation/rain rate và quality flags. |
| GSMaP Gauge NOW | Mưa gần hiện tại có độ trễ thấp | precipitation/rain rate và quality/reliability flags. |
| ERA5-Land | Reanalysis/backfill và baseline | total precipitation, soil moisture, surface runoff, subsurface runoff. |
| IFS qua Open-Meteo | Forecast tương lai và lấp khoảng trễ ERA5 dưới trạng thái provisional | precipitation, runoff và các tầng soil moisture. |

Chính sách chọn dữ liệu:

| Khoảng thời gian | Mưa | Soil moisture | Runoff | Trạng thái |
| --- | --- | --- | --- | --- |
| Quá khứ đã ổn định | GSMaP Standard; ERA5-Land dùng baseline/QA | ERA5-Land | ERA5-Land | `FINAL`/`REANALYSIS` |
| Khoảng trễ của nguồn final | GSMaP Gauge NOW | IFS | IFS | `PROVISIONAL` |
| Tương lai | IFS | IFS | IFS | `FORECAST` |

GSMaP NOW và IFS provisional không bị xóa chỉ vì dữ liệu final xuất hiện. Bronze và metadata audit
được giữ; scoped Raw của hai nguồn transient hết hạn sau 7 ngày nhưng chỉ được xóa khi đã có
Bronze snapshot, DQ `passed|warning` và lineage. Object có slice reject mang lifecycle `failed`
và giữ Raw để review; object chỉ warning vẫn có thể hết hạn. GSMaP Standard và ERA5-Land Raw là durable.

### 9.2. Một ingest DAG cho mỗi source

| DAG đã triển khai | Wake-up schedule | Safe end hiện dùng | Công việc |
| --- | --- | --- | --- |
| `gsmap_now_ingest` | Phút 07 và 37 mỗi giờ | Đồng hồ UTC trừ lag NOW; file thiếu làm run fail và giữ cursor | NOW gần hiện tại; scoped Raw transient 7 ngày → Bronze raster slice. |
| `gsmap_standard_ingest` | Phút 27 mỗi 6 giờ | Đồng hồ UTC trừ lag Standard; file thiếu làm run fail và giữ cursor | Standard lịch sử ổn định; scoped Raw durable → Bronze raster slice. |
| `ifs_ingest` | Phút 12 mỗi 6 giờ | UTC trừ 7 giờ, làm tròn theo cycle 6 giờ | Open-Meteo Single Runs từ 01/01/2026 00 UTC, Landing → Bronze. |
| `era5_land_ingest` | 02:43 hằng ngày | UTC trừ khoảng 5 ngày; stream tháng dừng ở 01/10/2026, stream ngày lùi về đầu ngày khả dụng | Backfill/correction theo stream; Landing → Bronze. |

Cả bốn DAG đặt:

```python
catchup=False
max_active_runs=1
```

Airflow schedule chỉ dùng để **đánh thức** DAG. Airflow không cần tạo lại từng cron run đã bỏ lỡ khi Docker tắt. Mỗi lần DAG chạy, application planner tự tính khoảng thiếu từ trạng thái bền vững tới safe end hiện tại của provider.

Do đó:

- Nếu Docker chạy liên tục, DAG hoạt động như polling.
- Nếu Docker tắt vài ngày, các lần chạy sau khi bật lại tự tiếp tục từ cursor. Mỗi run bị giới hạn
  số object để không làm phình XCom; schedule hoặc manual trigger tiếp theo xử lý phần còn lại.
- Operator cũng có thể trigger thủ công bất cứ lúc nào; thuật toán catch-up không thay đổi.
- `docker compose down` không làm mất tiến độ nếu volume/catalog trong `dataset/lakehouse/` vẫn được giữ.
- Catch-up chỉ tự động được trong khoảng provider còn lưu archive; nếu downtime vượt retention, pipeline phải ghi gap và dùng nguồn/backfill archive thay thế.

### 9.3. Luồng task chuẩn của một ingest DAG

```mermaid
flowchart TD
  R["register_dynamic_registry"] --> SG["ensure_source_grid"]
  SG --> A["load_cursor theo spatial_scope_id"]
  A --> B["determine_available_end"]
  B --> C["plan_expected_windows<br/>đối chiếu source_objects"]
  C --> D["extract_missing_batches"]
  D --> E["fetch batch song song<br/>ghi audit spool riêng"]
  E --> EA["commit_fetch_attempts<br/>một Iceberg writer"]
  EA --> S["scope_fetched_payload<br/>cắt theo AOI"]
  S --> F["register scoped Raw + Meta"]
  F --> G["verify_contiguous_coverage"]
  G --> H["advance_cursor"]
  H --> I["discover_unparsed_objects"]
  I --> J["parse_bronze<br/>QA + commit + lineage"]
  J --> K["publish_bronze_update"]
  K --> X["cleanup transient Raw<br/>sau 7 ngày + đủ evidence"]
```

Các task được nhóm thành hai TaskGroup:

1. `landing_raw`: từ `load_cursor` tới `advance_cursor`.
2. `bronze`: từ `discover_unparsed_objects` tới phát asset event.

Ranh giới lỗi:

- Fetch lỗi: không đăng ký object hoàn tất và không tiến watermark.
- GSMaP Standard gom 24 object giờ/task và NOW gom 48 object nửa giờ/task. Fetch không ghi
  Iceberg trực tiếp; `commit_fetch_attempts` gom spool của mọi mapped task vào một commit để tránh
  optimistic commit conflict.
- Staging dùng namespace riêng theo pipeline và run. Provider payload cùng bản scoped được giữ
  xuyên suốt các lần retry của batch. `cleanup_weather_staging` đợi toàn bộ mapped task
  `register_raw_and_meta` và Bronze kết thúc rồi mới dọn; run cũ đã dọn staging sớm cần được
  kết thúc và trigger run mới sau khi build lại image Airflow.
- Bronze gom Standard 96 object/task và NOW 48 object/task, parse toàn bộ batch trước khi tạo một
  snapshot. DQ, lineage và lifecycle vẫn giữ scope từng object; lỗi nêu rõ object làm batch fail.
- Raw commit thành công nhưng advance cursor lỗi: lần sau planner nhìn lại `meta.source_objects`, bỏ qua object đã có và hoàn tất cursor.
- Raw hoàn tất nhưng Bronze lỗi: Raw vẫn hợp lệ; `discover_unparsed_batches` của lần sau nhận lại object đó.
- Một object Bronze đã có lineage, run publish thành công và lát dữ liệu còn tồn tại sẽ được skip.
- Reconciliation luôn quét mọi Raw weather object chưa có Bronze hợp lệ. Vì vậy event bị gộp, scheduler nghỉ hoặc task trigger lỗi không làm thất lạc dữ liệu.
- Bản hiện tại vẫn chạy `publish_bronze_update` khi danh sách object cần parse rỗng. Downstream phải
  kiểm tra snapshot/lineage hoặc reconciliation; việc không phát asset rỗng là cải tiến còn lại.

### 9.4. Catch-up bằng expected windows, không dùng `max(timestamp)`

Chỉ lấy `timestamp > max(existing)` là không đủ. Ví dụ hệ thống đã có 10:00 và 12:00 nhưng thiếu 11:00 thì max là 12:00 và khoảng hổng sẽ bị bỏ qua.

Planner phải làm theo tập identity mong đợi:

```text
expected identities trong [cursor - overlap, provider_safe_end]
  - identities đã tồn tại và hợp lệ trong meta.source_objects
  = identities cần tải hoặc cần lấy revision mới
```

Mỗi identity phụ thuộc source:

| Source | Identity tối thiểu |
| --- | --- |
| GSMaP | `source/version + product/stream + valid window + request options/AOI + checksum revision` |
| ERA5-Land | `source/version + product/stream + calendar-month hoặc calendar-day window + variables + AOI/request fingerprint + checksum revision` |
| IFS | `source/version + model/product + cycle window + variables + AOI/request fingerprint + checksum revision`; lead/valid time nằm ở các row Bronze trong payload cycle |

Planner luôn đọc một khoảng overlap trước watermark để bắt dữ liệu đến muộn hoặc revision. Object mới có identity/revision mới; object cũ không bị ghi đè.

Watermark chỉ được tăng tới **mốc liên tục cuối cùng** sau khi:

1. Mọi expected identity trước mốc đó đã có Raw object hợp lệ; hoặc
2. Provider xác nhận time slot không tồn tại và pipeline ghi kết quả `NO_DATA`/gap có lý do.

Khoảng hổng chưa giải quyết được ghi vào quality result của run và giữ nguyên watermark. Nhờ vậy lần chạy sau vẫn thử lại.

### 9.5. Bảng Meta điều khiển tiến độ

Các weather DAG đã dùng bảng `meta.ingest_watermarks`:

| Field | Ý nghĩa |
| --- | --- |
| `source_id` | Source/provider sở hữu stream. |
| `product` | Product cụ thể, ví dụ GSMaP Standard và Gauge NOW không dùng chung cursor. |
| `stream_id` | Phân biệt request/cycle family khi một product có nhiều stream. |
| `spatial_scope_id` | Hash/version AOI subset; mỗi lần mở rộng scope có cursor riêng. |
| `cursor_time` | Mốc cuối liên tục đã có Raw hoặc đã ghi nhận NO_DATA hợp lệ. |
| `last_safe_end` | Safe end quan sát ở lần lập kế hoạch gần nhất. |
| `last_run_id` | Run đã cập nhật cursor gần nhất. |
| `status` | `ready`, `gap` hoặc `failed`. |
| `updated_at` | Thời điểm cập nhật UTC. |
| `detail_json` | Chi tiết gap/NO_DATA có schema version. |

Khóa logic là:

```text
(source_id, product, stream_id, spatial_scope_id)
```

Vai trò các bảng không trùng nhau:

- `meta.source_objects` là inventory authoritative của Raw object đã commit.
- `meta.ingest_watermarks` là con trỏ acquisition để giới hạn khoảng lập kế hoạch.
- `meta.object_lifecycle` giữ retention và bằng chứng cleanup của Raw động.
- `meta.pipeline_runs`, `meta.quality_results` và `meta.lineage_edges` ghi kết quả chạy, gap/DQ và quan hệ Raw → Bronze.
- Bronze tiến tới đâu được xác định từ lineage + published run + lát bảng, không suy ra từ acquisition watermark.
- Silver và Gold dùng snapshot/lineage của chính chúng, không tái sử dụng Raw watermark.

Bảng này đã được cập nhật đồng bộ trong `docs/schema_contract/data.md`, draw.io, Iceberg schema,
Meta repository và contract test.

### 9.6. Quy tắc tìm safe end theo provider

#### GSMaP

- Backfill project từ năm 2020 bằng Gauge Standard ở đoạn archive đã ổn định.
- Dùng Gauge NOW cho đoạn gần hiện tại chưa có Standard.
- Bản hiện tại dùng lag bảo thủ riêng cho Standard/NOW; file chưa tồn tại làm task fail và giữ watermark. Đọc listing thực tế là cải tiến tiếp theo.
- Gauge NOW biểu diễn cửa sổ mưa một giờ nhưng có request cadence 30 phút; expected assets gồm cả `HH:00` và `HH:30`.
- Binary Standard/NOW dùng float32 little-endian; `-4`, `-8`, `-99` được giữ là missing/null, không đổi thành mưa âm.
- Khi Standard xuất hiện cho time slot từng có NOW, ingest revision Standard mới và để Silver selector chuyển ưu tiên.
- Giữ product, version và revision trong object identity; không trộn Standard và NOW thành một chuỗi không phân biệt nguồn.

#### ERA5-Land

- Bản hiện tại lấy UTC trừ 10 ngày rồi lùi về đầu tháng hoàn chỉnh gần nhất; probe availability thực tế của CDS là cải tiến tiếp theo.
- Chia catch-up lớn theo tháng hoàn chỉnh để request identity ổn định; explicit backfill vẫn dùng khoảng operator cung cấp.
- Operational run nhìn lùi một khoảng overlap để nhận correction.
- Bronze giữ accumulation gốc từ 00 UTC; mốc 00 UTC đại diện 24 giờ trước. De-accumulation và đổi m → mm thực hiện ở Silver.
- Nếu ERA5 chưa tới hiện tại, Silver có thể dùng IFS provisional cho đoạn trễ.

#### IFS

- Bản hiện tại lập cycle 6 giờ từ UTC trừ lag bảo thủ; cycle chưa có làm task fail và giữ watermark. Enumerate availability thực tế là cải tiến tiếp theo.
- Lập expected identities theo `cycle + lead_time + valid_time + revision`.
- Chỉ tải model/product đã chốt; không dùng cơ chế “best match” có thể đổi model giữa các lần chạy.
- Open-Meteo request chốt `models=ecmwf_ifs` và `run=<cycle UTC>`.
- Schedule 6 giờ phát hiện cycle mới. Nếu Docker tắt, lần sau planner lập lại các cycle còn nằm trong archive và tải phần thiếu.

### 9.7. Backfill và operational dùng cùng code

DAG conf đã triển khai:

```json
{
  "mode": "backfill",
  "start": "2020-01-01T00:00:00Z",
  "end": "2021-01-01T00:00:00Z"
}
```

Quy tắc:

- `mode=backfill` dùng khoảng operator cung cấp và chunk theo ngày/tháng tùy provider.
- `mode=catchup` hoặc không truyền conf dùng watermark → provider safe end.
- Cả hai mode gọi cùng planner, adapter, publisher, parser và QA.
- Backfill không tự đẩy watermark operational vượt qua gap chưa đầy.
- Overlap revision chỉ áp dụng cho catch-up operational. Backfill lịch sử không replay 72 giờ
  GSMaP Standard ở mỗi run.
- Planner backfill phải lập toàn bộ identity trong khoảng yêu cầu, loại object immutable đã có,
  rồi mới áp `max_objects`. Nhờ đó trigger lại cùng khoảng luôn tiến tới object còn thiếu tiếp theo.
- GSMaP Standard backfill dùng chunk mặc định 90 ngày (`2160` object giờ), sau đó chia thành
  mapped task 24 object/ngày. Không tạo một task tải cả năm.
- Retry luôn đối chiếu `meta.source_objects` trước khi gọi provider để tránh tải lại bytes đã commit.
- ERA5-Land xử lý tối đa 12 file mỗi stream/run: tháng lịch sử đến 09/2026, ngày từ 01/10/2026
  đến mốc nguồn trễ 5 ngày. Request mở rộng nửa cell quanh bbox AOI để giữ các cell biên đã đăng
  ký trong `silver.source_grid`.
- Bốn fetch task chạy đồng thời; Iceberg writer vẫn một slot để không đưa nhiều writer cùng commit
  một bảng.
- Mỗi mapped task GSMaP Standard giữ phạm vi một ngày và dùng một FTP session cho 24 file giờ.

### 9.8. Temporal contract bắt buộc

```text
source_cycle_id
model_run_time
lead_time
valid_time
window_start
window_end
provider_issued_at
available_at
retrieved_at
source_revision
ingest_mode       = backfill | catchup
source_mode       = near_realtime | forecast | reanalysis
quality_status    = PROVISIONAL | FINAL | STALE | NO_DATA
```

Quy tắc:

- Timestamp lưu UTC.
- Missing giữ null, không đổi thành 0.
- Không cộng các cửa sổ mưa chồng lấn.
- IFS precipitation/runoff là lượng của khoảng trước mốc timestamp; soil moisture là instantaneous.
- `model_run_time` null với ERA5-Land reanalysis.
- Không dùng `retrieved_at` thay `model_run_time`, `valid_time` hoặc `available_at`.
- Replay tại `as_of_time` chỉ dùng record có `available_at <= as_of_time`.
- IFS lấp gap chỉ được chọn từ run đã khả dụng tại thời điểm cần tái hiện để tránh leakage.

### 9.9. Raw, Bronze, Silver và Gold

Raw layout hiện có:

```text
raw/weather/<source_id>/<product>/<spatial_scope_id>/YYYY/MM/DD/<asset_id>/<checksum>/<filename>
raw/weather/<source_id>/<product>/<spatial_scope_id>/YYYY/MM/DD/<asset_id>/<checksum>/<filename>.manifest.json
```

Provider payload đi vào run staging, sau đó luôn được cắt theo AOI Sơn La trước khi publish Raw.
Manifest giữ provider checksum/size và scoped checksum/size để audit. Staging chỉ xóa sau khi
scoped payload qua validation và publish thành công.

Bronze dùng `bronze.weather_raster_slice`. Grain tối thiểu là:

```text
(source_product,
 source_grid_version,
 spatial_scope_id,
 variable,
 vertical_level,
 source_cycle_id,
 valid_time,
 window_start,
 window_end,
 source_revision)
```

Mỗi hàng chứa `cell_indices: list<long>` và `values: list<float?>` song song. Index trỏ tới
`silver.source_grid`, bảng tham chiếu lưới ổn định đã được triển khai. `grid_basin_weight` và
`basin_weather_value` đã smoke và publish tháng 01–02/2020 trên stack thật; toàn bộ
backfill chưa hoàn tất. Từ algorithm v3, Silver giữ mưa ERA5 như fallback: chỉ bỏ
khi có GSMaP hợp lệ cho cùng basin/version và window khớp hoàn toàn. Publish GSMaP
trước, dọn ERA5 dư trong tháng sau; manifest ghi sau cả hai bước. NOW/Standard vẫn
là quan sát riêng, và policy này không thay đổi Raw/Bronze hoặc các biến khác.

Sau Bronze:

1. `silver_weather_aggregation` chuẩn hóa variable, unit, interval, grid version và mapping cell → basin L12.
2. `weather_silver_to_gold` tạo `gold.basin_forcing`, selector final/provisional và các cửa sổ mưa.
3. `threat_b0_b3` dùng Gold forcing cùng static basin features để tính sản phẩm nghiệp vụ.

Mapping grid–basin được version riêng cho GSMaP, IFS và ERA5-Land. Weight giữ diện tích giao, mẫu số và valid coverage; Landing không làm spatial aggregation.

### 9.10. Tổ chức file hiện có và phần tiếp theo

```text
airflow/dags/
├── gsmap_now_ingest.py             # hiện có
├── gsmap_standard_ingest.py        # hiện có
├── era5_land_ingest.py             # hiện có
├── ifs_ingest.py                   # hiện có
├── silver_weather_aggregation.py   # đã smoke 01–02/2020; Spark xử lý từng tháng
├── weather_silver_to_gold.py       # kế hoạch
└── threat_b0_b3.py                 # kế hoạch

config/pipelines/weather/
├── gsmap_now.yaml
├── gsmap_standard.yaml
├── era5_land.yaml
└── ifs.yaml

src/flashflood_data/pipelines/weather_ingest/
├── README.md
├── models.py
├── config.py
├── planner.py
├── fetch_audit.py
├── watermarks.py
├── landing.py
├── bronze.py
├── parsers.py
├── grids.py
├── subset.py
├── lifecycle.py
├── runtime.py
├── airflow.py
└── providers/
│   ├── gsmap.py
│   ├── era5_land.py
│   └── ifs_openmeteo.py

config/pipelines/silver/weather_aggregation.yaml  # policy Silver Weather

src/flashflood_data/pipelines/silver_weather/
├── README.md
├── airflow.py
├── runtime.py
├── pipeline.py
├── spark_job.py
├── config.py
├── models.py
├── reader.py
├── weights.py
├── normalize.py
├── aggregate.py
├── revisions.py
└── quality.py

src/flashflood_data/pipelines/gold_weather/    # kế hoạch riêng
├── README.md
├── airflow.py
├── runtime.py
├── selector.py
├── windows.py
└── pipeline.py
```

Mỗi file trong `airflow/dags/` chỉ import object DAG từ vertical slice tương ứng. Task graph,
provider API, cursor, fetch, parse và commit nằm trong package pipeline; Silver và Gold không
được nhét ngược vào `weather_ingest`.

## 10. Kế hoạch triển khai theo thứ tự

Mỗi task phải tạo ra đầu ra chạy và kiểm thử độc lập. Không backfill lớn trước khi task 1–4 hoàn tất.

### Task 1 — Chốt source contract và fixture thật

- [x] Tải một sample GSMaP Standard và Gauge NOW; xác nhận v8, FTP auth, binary float32, missing flag, lag và license trong source contract.
- [ ] Lưu IFS probe có cycle, lead time, request parameters và response nguyên trạng.
- [ ] Tải một ERA5-Land sample qua CDS cho đúng AOI và biến đã chọn.
- [x] Chốt Bronze dạng raster slice sau khi loại phương án một hàng/pixel.
- [x] Chốt temporal/unit semantics và provider-specific object identity trong contract/config.

**Nghiệm thu:** fixture đọc được offline; expected time slot của từng source xác định được; không còn quyết định schema bắt buộc chưa chốt.

### Task 2 — Bổ sung Meta watermark và catch-up planner

- [x] Thêm `meta.ingest_watermarks` vào schema contract, draw.io, Iceberg schema và repository.
- [x] Tạo planner lập expected windows theo cursor, overlap và provider safe end.
- [x] Trừ object đã có bằng identity trong `meta.source_objects`.
- [x] Chỉ advance cursor sau contiguous coverage hoặc `NO_DATA` có lý do.
- [x] Kiểm thử khoảng 10:00 và 12:00 đã có nhưng 11:00 thiếu vẫn được phát hiện.

**Nghiệm thu:** restart service không mất cursor; gap giữa chuỗi không bị bỏ qua; retry sau Raw commit không tải lại object.

### Task 3 — Xây common weather ingest và Bronze framework

- [x] Tạo model request/raw object, provider protocol và config loader dùng chung.
- [x] Mở rộng manifest/`SourceObjectRow` cho product, cycle, valid/available time, revision và request fingerprint.
- [x] Tái sử dụng `ObjectPublisher`, `SourceObjectInventory` và `MetaRecorder`.
- [x] Tạo parser dispatch và Bronze raster-slice contract.
- [x] Discover quét mọi Raw weather object chưa có parser version hiện tại.
- [x] Thêm DQ theo raster slice: checksum/readable, non-empty, array alignment, source-grid,
  unit, temporal interval, flux âm, null-ratio warning và quarantine.
- [ ] Bổ sung DQ out-of-order và spatial/temporal coverage bằng thống kê payload thật ở Silver.

**Nghiệm thu:** fake provider chạy trọn Landing → Raw/Meta → Bronze; rerun không tạo lát trùng; Bronze lỗi có thể phục hồi từ Raw.

### Task 4 — Triển khai bốn weather ingest DAG

- [x] `gsmap_now_ingest`: NOW near-real-time, scoped Raw transient 7 ngày.
- [x] `gsmap_standard_ingest`: Standard backfill, scoped Raw durable.
- [x] `era5_land_ingest`: CDS request theo tháng lịch sử và ngày gần hiện tại, safe lag và correction overlap.
- [x] `ifs_ingest`: explicit archived cycle qua Single Runs API.
- [x] Mỗi DAG có TaskGroup `landing_raw` và `bronze`, `catchup=False`, `max_active_runs=1`.
- [x] Phát `weather_bronze_updated` sau khi nhóm Bronze thành công.
- [ ] Không phát `weather_bronze_updated` khi danh sách parse rỗng.
- [x] Giới hạn fetch bằng pool bốn slot, writer bằng pool một slot và retry exponential backoff.
- [x] Gom GSMaP theo batch ngày, resolve wildcard revision FTP và batch-commit audit/Raw Meta để
  giảm mapped task cùng số commit Iceberg.
- [x] Gom Raw GSMaP thành batch Bronze ngày, commit một snapshot/batch và giữ evidence theo object.
- [x] Xác minh GSMaP provider error sau sample thật; log không ghi credential và lỗi file thiếu đi qua retry/audit.
- [x] Áp giới hạn backfill sau bước loại object đã có để trigger lại cùng khoảng tự tiến tiếp.
- [x] Tắt revision overlap trong `mode=backfill`; chỉ giữ overlap cho catch-up operational.
- [x] Đặt chunk GSMaP Standard backfill 90 ngày và tăng Airflow global parallelism lên bốn để dùng
  đủ pool `weather_fetch`.
- [x] Đặt ERA5-Land tối đa 12 file mỗi stream/run và mở rộng request nửa cell để giữ cell biên AOI.
- [x] Tái sử dụng một FTP session cho 24 file giờ của mỗi mapped task GSMaP Standard.

**Nghiệm thu:** một provider lỗi không chặn provider khác; Docker tắt rồi bật lại tự lấp time slot thiếu; manual trigger và schedule dùng cùng code.

### Task 5 — Xây Weather Silver

**Cập nhật 08/11:** implementation đã hoàn tất theo xác nhận người dùng. Runtime
manual, từng tháng và resume bằng manifest; event trigger/reconciliation tự động
và dirty-window chi tiết là backlog nâng cao, không suy từ checklist thành đã có.

- [x] Tạo `silver.source_grid` với stable cell identity và membership scope cho từng provider.
- [x] Tạo `grid_basin_weight` cho basin L12.
- [x] Tạo `basin_weather_value`, chuẩn hóa variable/unit/interval/revision và aggregate theo basin.
- [x] Chạy weight, join và aggregate bằng Spark/Sedona; không kéo toàn bộ raster slice về process Airflow.
- [x] Dùng Spark publish/MERGE Iceberg và DQ/quarantine chung.
- [ ] Trigger bằng Bronze asset event và thêm reconciliation theo snapshot Meta.
- [ ] Kiểm thử area weight, valid coverage, missing và cửa sổ không chồng lấn.

**Nghiệm thu:** fixture tính tay cho cell/basin khớp kết quả; event bị lỡ vẫn được lần reconcile sau xử lý.

### Task 6 — Xây Weather Gold và threat trigger

- [ ] Aggregate `gold.basin_forcing` theo basin L12.
- [ ] Tạo selector ERA5/GSMaP final và IFS/NOW provisional.
- [ ] Tạo cửa sổ mưa 1h/3h/6h/24h/72h.
- [ ] Nối snapshot Gold đã publish sang `threat_b0_b3`.
- [ ] Hỗ trợ replay theo `as_of_time` mà không dùng dữ liệu tương lai.

**Nghiệm thu:** final thay quyền ưu tiên provisional mà không xóa lịch sử; replay không leakage; threat chỉ đọc snapshot hoàn tất.

### Task 7 — Tách flood event khỏi static pipeline

- [ ] Tạo config/model/service và ba DAG ở mục 8.
- [ ] Thay ID theo STT/vị trí dòng bằng stable source record ID.
- [ ] Cho pipeline mới tiếp quản object legacy và bảng `bronze.historical_event_raw`.
- [x] Gỡ event source, adapter và parser khỏi hai static pipeline; chuyển parser có thể tái sử dụng sang `pipelines/flood_events`.
- [ ] Giữ nguyên Raw, Meta lineage và snapshot cũ.

**Nghiệm thu:** static DAG không còn sở hữu flood event; rerun không tăng row ngoài ý muốn; evidence mới và revision event hoạt động đúng.

### Task 8 — Observability, recovery và runbook

- [ ] Theo dõi source lag, polling lag, processing lag, data age, gap count và watermark age.
- [ ] Cảnh báo stale/missing theo product; không tự đổi nguồn âm thầm.
- [ ] Thêm reconcile command cho weather và flood event.
- [x] Viết runbook DQ/quarantine, migration audit/apply và retry đúng loại lỗi.
- [x] Cập nhật README, schema contract và draw.io theo code đã triển khai.
- [ ] Kiểm thử Compose restart trên Linux và WSL2 với state được giữ.

**Nghiệm thu:** có thể replay một khoảng từ Raw; run lỗi không công bố snapshot hoàn tất; teammate dừng rồi bật Compose vẫn catch-up được.

### 10.1. Migration DQ cho Bronze cũ

`bronze_quality_backfill` là DAG manual, pause mặc định, chạy tuần tự qua pool `bronze_writer`.
Planner pin snapshot và tạo checkpoint theo `(dataset_id, snapshot_id, policy_id, object_id)`.
`mode=audit` không rewrite Bronze và không gọi provider; `mode=apply` mới chuẩn hóa row hoặc parse
lại từ Raw trong MinIO. Raw mất/hết hạn được ghi `mark_raw_unavailable`, không tự download lại.
Chi tiết vận hành nằm trong
[`docs/runbooks/data_quality_and_quarantine.md`](runbooks/data_quality_and_quarantine.md).

## 11. Quyết định đã chốt và điểm cần xác minh

### Đã chốt

- Basin level 12 là đơn vị phân tích mục tiêu.
- Flood event có pipeline riêng và tái sử dụng hạ tầng chung.
- Weather có bốn ingest DAG: `gsmap_now_ingest`, `gsmap_standard_ingest`, `era5_land_ingest` và `ifs_ingest`.
- Mỗi ingest DAG chứa Landing/Raw commit và Bronze parse/commit theo hai TaskGroup.
- Silver, Gold và threat là các DAG downstream dùng chung.
- `catchup=False`; schedule là wake-up, application planner catch-up từ watermark.
- Không dùng `max(existing timestamp)` làm checkpoint duy nhất.
- `meta.source_objects` là inventory Raw; `meta.ingest_watermarks` là acquisition cursor.
- Reconciliation Raw → Bronze là backstop bắt buộc, không chỉ dựa vào asset event.
- Backfill và catch-up dùng chung code.
- IFS và GSMaP NOW Bronze/metadata được giữ khi nguồn final xuất hiện; scoped Raw transient có thể hết hạn sau 7 ngày khi đủ evidence.
- Product/version/revision luôn được bảo toàn trong identity và lineage.

### Cần xác minh trước khi backfill lớn

- Quyền truy cập, quota, license, archive listing và revision behavior thực tế của từng GSMaP product.
- Safe-end API/listing và retention thực tế của IFS/Open-Meteo.
- Availability/correction lag và request limit hiện hành của CDS ERA5-Land.
- Kích thước thực tế và chi phí query của raster-slice Bronze sau backfill đại diện.
- Grid footprint/version và kích thước Raw thực tế.
- Overlap tối ưu cho từng source và retention đủ dài để catch-up sau downtime.
- Cụm basin/AOI đầu tiên dùng để kiểm thử end-to-end.

## 12. Lệnh vận hành

Pipeline hiện có:

```bash
# Static Landing
docker compose exec -T airflow-scheduler \
  airflow dags trigger static_source_landing

# Static Bronze cho riêng một source
docker compose exec -T airflow-scheduler \
  airflow dags trigger static_source_to_bronze \
  --conf '{"source_id":"geofabrik_vietnam_snapshot"}'

# Đối soát Raw, Meta và Bronze
.venv/bin/flashflood-data bronze reconcile

# Smoke test Meta/Bronze
make lakehouse-meta-bronze-smoke

# Khởi động Spark/Sedona và kiểm tra integration
make spark-smoke

# Bật và trigger Silver basin topology lần đầu
docker compose exec -T airflow-api-server \
  airflow dags unpause silver_basin_topology
docker compose exec -T airflow-api-server \
  airflow dags trigger silver_basin_topology
```

Giao diện weather đã triển khai:

```bash
# Catch-up tự động từ watermark tới safe end của provider
docker compose exec -T airflow-scheduler \
  airflow dags trigger gsmap_now_ingest

docker compose exec -T airflow-scheduler \
  airflow dags trigger gsmap_standard_ingest

# Backfill một khoảng rõ ràng
docker compose exec -T airflow-scheduler \
  airflow dags trigger gsmap_standard_ingest \
  --conf '{"mode":"backfill","start":"2020-01-01T00:00:00Z","end":"2021-01-01T00:00:00Z"}'

docker compose exec -T airflow-scheduler \
  airflow dags trigger era5_land_ingest \
  --conf '{"mode":"backfill","start":"2020-01-01T00:00:00Z","end":"2020-12-31T23:59:59Z"}'

# Trigger IFS thủ công; DAG tự enumerate cycle/lead còn thiếu
docker compose exec -T airflow-scheduler \
  airflow dags trigger ifs_ingest
```

Các lệnh weather cần credential provider tương ứng trong `.env`; backfill không đẩy cursor operational.
