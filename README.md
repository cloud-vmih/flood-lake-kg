# FloodLakeKG — Lakehouse địa không gian cho lũ quét Sơn La

FloodLakeKG tích hợp dữ liệu địa hình, thời tiết, hạ tầng và sự kiện lũ theo lưu vực
HydroBASINS L12. Airflow điều phối các pipeline, MinIO lưu file nguồn, Polaris quản lý
catalog Iceberg, Spark/Sedona xử lý lớp Silver và Trino phục vụ truy vấn.

```text
Nguồn → Raw (MinIO) → Bronze (Iceberg) → Silver (Iceberg) → Gold (Iceberg)
                                              Silver → Neo4j → Gold Impact
                                 Silver và Gold → Trino → API và dashboard
```

Pipeline đã triển khai từ Raw đến Gold, gồm đánh giá SCS–CN đa cửa sổ, đồng bộ
đồ thị Neo4j, đánh giá tác động và định tuyến mô phỏng. Dashboard đã có chế độ
Trực tiếp và Phát lại lịch sử. Ngưỡng Live theo nguồn đang được hiệu chỉnh.
Meta lưu audit và lineage. Quarantine lưu dữ liệu bị loại theo quy tắc chất lượng.
Xem [schema các tầng](docs/schema_contract/data.md) và
[kiến trúc pipeline](docs/pipeline_architecture_and_roadmap.md).

## 1. Cài đặt trên máy mới

Cần Linux x86_64 hoặc Windows + WSL2 x86_64, Docker Compose v2, Python 3.11,
Git, GNU Make và OpenSSL. Pipeline nguồn cần dung lượng để tải và staging dữ liệu.
Cấu hình hiện tại giữ ít nhất 10 GiB trống khi tải static data.

Trên WSL2, đặt workspace trong filesystem Linux, ví dụ `~/projects/FloodLakeKG`,
và không đặt repository dưới `/mnt/c/`. Với Docker Engine chạy trực tiếp trên
Linux, nếu tài khoản cần quyền truy cập Docker, chạy `sudo usermod -aG docker "$USER"`
rồi đăng nhập lại.

Chạy từ thư mục gốc project:

```bash
make bootstrap
.venv/bin/python -m pip install -e .
```

`make bootstrap` cài dependencies host, sinh cấu hình local, build stack cơ sở và
chạy smoke test. Editable install đưa lệnh `flashflood-data` vào `.venv` và dùng code
trong workspace. Nếu Python nằm ở vị trí khác, dùng
`make bootstrap PYTHON=/duong/dan/toi/python3.11` hoặc
`make setup PYTHON=/duong/dan/toi/python3.11` khi chỉ tạo môi trường host.

### Cấu hình nguồn

`make lakehouse-init` tạo hoặc bổ sung `.env` local. Điền credential của nguồn bạn
sẽ tải theo mẫu trong [`.env.example`](.env.example).

| Nguồn | Cấu hình trong `.env` |
| --- | --- |
| HYSOGs250m (khi cần tải từ ORNL) | `FLASHFLOOD_EARTHDATA_TOKEN` |
| Copernicus DEM | `FLASHFLOOD_CDSE_USERNAME`, `FLASHFLOOD_CDSE_PASSWORD` |
| GSMaP Standard và NOW | `GSMAP_USERNAME`, `GSMAP_PASSWORD`, `GSMAP_STANDARD_URL_TEMPLATE`, `GSMAP_NOW_URL_TEMPLATE`. Giữ các placeholder như `{year}` trong URL để DAG tự điền. |
| ERA5-Land | `CDSAPI_URL`, `CDSAPI_KEY`. Chấp nhận điều khoản của dataset ERA5-Land bằng tài khoản CDS trước lần tải đầu. |
| IFS/Open-Meteo | `OPEN_METEO_API_KEY` để trống khi dùng endpoint public. |

Giữ `.env` và dữ liệu lakehouse ở máy local.

### Bật và cập nhật stack

| Lệnh | Công dụng |
| --- | --- |
| `make lakehouse-up` | Build Airflow và MinIO rồi bật PostgreSQL, MinIO, Polaris và Airflow. |
| `make lakehouse-smoke` | Kiểm tra các service cơ sở, bucket, catalog và Airflow. |
| `make spark-up` | Bật stack cơ sở và Spark master, worker, submit gateway. |
| `make stack-up` | Bật stack local và các nhóm tùy theo cấu hình Live, Tomorrow.io và mô phỏng. |
| `make core-up` | Bật dịch vụ lưu trữ, catalog và Airflow. |
| `make lakehouse-all-up` | Bật stack cơ sở, Spark, Trino, CloudBeaver, Neo4j và worker Gold Impact. |
| `make dashboard-up` | Bật dashboard cùng Trino, Neo4j và Redis dùng để đọc dữ liệu Live. |
| `make live-up` | Bật Kafka, Redis và các worker thời tiết đã cấu hình. |
| `make simulation-up` | Bật dashboard cùng API, worker và dispatcher mô phỏng sau khi [cấu hình mô phỏng](docs/runbooks/live_simulation.vi.md). |
| `make ops-status` | Xem trạng thái nhóm dịch vụ, độ mới, audit pipeline và Kafka. |
| `make stack-down` | Dừng toàn bộ service của dự án, giữ container và volume. |
| `make lakehouse-kg-up` | Bật Neo4j cho `kg_graph_sync` và worker tính Gold Impact. [README KG](src/flashflood_data/pipelines/knowledge_graph/README.md) · [Runbook KG](docs/runbooks/kg_graph_sync.md) |
| `make lakehouse-all-down` | Dừng stack cơ sở và các profile `query`, `query-ui`, `spark`, `kg`. Giữ image và volume. |

Lần đầu dùng Spark, chạy `make spark-build` trước khi bật stack có Spark.

Xem lệnh dừng từng nhóm và cách chẩn đoán phụ thuộc trong [runbook vận hành](docs/runbooks/stack-operations.vi.md).

#### Bật toàn bộ stack local

Chạy từ thư mục gốc. Lệnh khởi tạo Polaris, bật toàn bộ dịch vụ thường trực
và đợi các dịch vụ có health check báo sẵn sàng. Các luồng tải dữ liệu vẫn
dùng cấu hình nguồn và lịch đã thiết lập.

```bash
make stack-up
```

`spark-submit` là lệnh chạy job theo yêu cầu. Xem cấu hình nguồn cho
[Tomorrow.io](docs/tomorrow_pilot_manual.vi.md) và
[GSMaP NOW, PDIR-Now, GFS](docs/runbooks/live_grid_weather.md).

Để hiện thêm tab [Mô phỏng](http://localhost:8097/?mode=simulation), sau khi
[cấu hình mô phỏng](docs/runbooks/live_simulation.vi.md), chạy thêm lệnh sau.
Sau `compose down`, có thể dùng riêng lệnh này nếu chỉ cần mô phỏng.

```bash
make simulation-up
```

Để mở dashboard với các dịch vụ đọc dữ liệu, dùng `make dashboard-up`.
Đặt `DASHBOARD_TOMORROW_ENABLED=false` trong `.env` và chạy lại lệnh này để
ẩn mục dự báo mưa theo phút khi tạm dừng các worker Tomorrow.io.

Kiểm tra trạng thái rồi mở [dashboard Live](http://localhost:8097/?mode=live).

```bash
docker compose --profile '*' ps
```

Để tắt tất cả dịch vụ và giữ lại các volume dữ liệu, chạy lệnh sau.

```bash
docker compose --profile '*' down
```

#### Cập nhật image

Sau khi pull hoặc merge bản có cập nhật image và dependencies, để các task đang
chạy hoàn tất rồi build image trước khi bật lại stack:

```bash
make lakehouse-build spark-build
make lakehouse-all-up
docker compose --profile query --profile query-ui --profile spark ps
```

Nếu chỉ cần cập nhật image Airflow:

```bash
make lakehouse-airflow-build
docker compose up -d --no-deps --force-recreate --wait \
  airflow-api-server airflow-scheduler airflow-dag-processor
```

`compose.yaml` bind mount DAG, config và source Python. Image Airflow vẫn chứa
dependencies và package đã cài, nên cần build lại khi các phần đó thay đổi.

## 2. Dựng AOI L12

Đặt bộ shapefile `hybas_as_lev12_v1c.*` vào `dataset/hybas_as_lev01-12_v1c/`.
Chạy bước này trước các DAG cần AOI, kể cả khi máy đã có AOI cũ từ nhánh khác.

```bash
make lakehouse-aoi
PYTHONPATH=src .venv/bin/flashflood-data audit-aoi-coverage --root .
```

Kiểm tra `bundle_status: "committed"` và `coverage_passed: true`. AOI được lưu
local dưới `dataset/harmonized/aoi/`. Git merge cập nhật code dựng AOI, còn lệnh
trên cập nhật các file trên máy đang chạy.

| File | Phạm vi và cách dùng |
| --- | --- |
| `core_aoi.geoparquet` | Ranh hành chính Sơn La dùng làm đầu vào dựng AOI. |
| `hydrological_aoi.geoparquet` | Lưu vực Sơn La L12 và một hop thượng nguồn, dùng cho topology và weather. |
| `environmental_aoi.geoparquet` | AOI thủy văn cộng buffer, dùng cho DEM, SoilGrids, WorldCover và HYSOGs250m. |
| `exposure_aoi.geoparquet` | Vùng Sơn La có buffer, giới hạn theo Việt Nam, dùng cho các pipeline exposure. |
| `vietnam_hydrological_aoi.geoparquet` | Phạm vi thủy văn Việt Nam và thượng nguồn liên quan, bao phủ các basin Sơn La đã chọn. Dùng để cắt vector hydro và đăng ký lưới weather toàn quốc. |

Khi chuyển từ AOI cũ, giữ dữ liệu hiện có và kiểm tra các nguồn chịu ảnh hưởng.
Nếu AOI quốc gia thay đổi, ưu tiên đối chiếu HydroRIVERS và cell weather đã ingest.
Nếu phạm vi basin Sơn La thay đổi, kiểm tra `basin_version` trước khi chạy tiếp
các DAG Silver. Trình tự kiểm tra và repair ở
[runbook AOI và coverage](docs/runbooks/aoi_coverage_repair.md).

Trước khi parse OSM cho mạng đường, dựng thêm AOI routing với
`make lakehouse-routing-aoi`. Máy đã có ranh hành chính chỉ cần chạy lệnh này
khi tạo hoặc đổi phạm vi routing.

## 3. Chạy DAG

Mở Airflow tại <http://127.0.0.1:8080/>, unpause DAG cần dùng và chọn
**Trigger DAG**. Chờ các đầu vào cần thiết có snapshot đã publish trước khi
trigger DAG phụ thuộc. Các DAG static, Silver và flood event chạy thủ công.

### Static Landing và Bronze

1. [`static_source_landing`](airflow/dags/static_source_landing.py) tìm file
   local hoặc tải từ provider, chuẩn bị payload theo phạm vi nguồn rồi lưu Raw
   và manifest vào MinIO. `meta.source_objects` lưu thông tin đăng ký object.
2. [`static_source_to_bronze`](airflow/dags/static_source_to_bronze.py) đọc các
   object đã đăng ký, kiểm tra dữ liệu và ghi các bảng Bronze. Raster được lập
   chỉ mục trong `bronze.raster_coverage`, còn pixel nằm ở Raw.

Landing có 12 nguồn mặc định gồm địa giới Sơn La và GADM, HydroBASINS, BasinATLAS,
HydroRIVERS, HydroSHEDS flow direction, Copernicus DEM, SoilGrids, WorldCover, HYSOGs250m,
Geofabrik OSM và WorldPop. Raw vector lớn có các subset
`hydrobasins_l12_vietnam_h1.zip`, `basinatlas_l12_vietnam_h1.zip` và
`hydrorivers_vietnam_h1.zip`.
Nguồn phân loại địa hình núi UNEP-WCMC chạy riêng khi đã chuẩn bị GeoTIFF và checksum.

Khi chạy lại, Landing tái sử dụng object phù hợp. Bronze kiểm tra `object_id`,
phiên bản parser và bằng chứng publish trước khi parse. Có thể chạy riêng một
nguồn trong Bronze bằng DAG conf, ví dụ `{"source_id":"soilgrids_2_0"}`. Dùng
`force_reprocess: true` khi chủ động thay thế slice đã publish của object.
Xem [cấu hình Landing](config/pipelines/static_landing.yaml) và
[luồng parse Raw → Bronze](docs/raw_to_bronze_workflow.md).

### Weather Raw → Bronze

| DAG | Sản phẩm | Lịch UTC |
| --- | --- | --- |
| [`gsmap_standard_ingest`](airflow/dags/gsmap_standard_ingest.py) | GSMaP Gauge Standard v8 theo giờ | Phút 27 mỗi 6 giờ |
| [`gsmap_now_ingest`](airflow/dags/gsmap_now_ingest.py) | GSMaP Gauge NOW v8, cửa sổ 1 giờ trượt 30 phút | Phút 07 và 37. Live kiểm tra từ phút 03 và 33. |
| [`pdir_now_ingest`](airflow/dags/pdir_now_ingest.py) | PDIR‑Now từ CHRS, mưa 1 giờ trên lưới 0,04° | Phút 20 và 50, kiểm các giờ gần nhất còn thiếu |
| [`gfs_surface_ingest`](airflow/dags/gfs_surface_ingest.py) | Runoff bề mặt NOAA GFS `SSRUN` trên lưới Gaussian | 04:20, 10:20, 16:20, 22:20 UTC. [Cách chạy](docs/runbooks/gfs_surface_runoff.md) |
| [`era5_land_ingest`](airflow/dags/era5_land_ingest.py) | ERA5-Land hourly, file tháng lịch sử và file ngày từ 01/10/2026 | 02:43 hằng ngày |
| [`ifs_ingest`](airflow/dags/ifs_ingest.py) | IFS HRES qua Open-Meteo Single Runs | Phút 12 mỗi 6 giờ. Live kiểm tra cycle mới mỗi 15 phút. |

Mỗi DAG đăng ký lưới tham chiếu trong `silver.source_grid`, tải payload, cắt theo
AOI Sơn La và ghi `bronze.weather_raster_slice`. Một slice giữ hai mảng song song
`cell_indices` và `values`. Chỉ số ô trỏ tới lưới nguồn. Standard và ERA5-Land giữ
Raw lâu dài. NOW, PDIR‑Now, IFS và GFS có thể dọn Raw sau **7 ngày** khi đã có bằng chứng
publish và lineage theo `meta.object_lifecycle`.

PDIR‑Now chạy độc lập và Silver giữ theo nguồn. Ở Live, Gold ưu tiên GSMaP NOW
và dùng PDIR‑Now dự phòng. Historical Replay dùng GSMaP Standard hoặc ERA5-Land.
Mỗi nguồn phải khớp cửa sổ giờ tròn. [Chạy thử PDIR](docs/runbooks/pdir_now_fallback.md)

DAG ingest tự lập cửa sổ cần bù theo watermark khi Docker bật lại. Ví dụ backfill
một tháng GSMaP Standard với mốc cuối loại trừ:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger gsmap_standard_ingest \
  --conf '{"mode":"backfill","start":"2020-01-01T00:00:00Z","end":"2020-02-01T00:00:00Z"}'
```

Backfill nạp cửa sổ thiếu. Coverage repair bổ sung các cell thiếu trên cửa sổ
đã ingest theo AOI cũ và dùng phạm vi thời gian riêng cho từng máy. Xem
[Weather ingest](src/flashflood_data/pipelines/weather_ingest/README.md) và
[runbook repair](docs/runbooks/aoi_coverage_repair.md).

Để chạy thử luồng live, bật Spark, unpause `silver_weather_incremental`, rồi
trigger NOW hoặc IFS với conf `{"mode":"live","object_limit":1}`. Sau khi kiểm
tra được Raw, Bronze và Silver của lượt thử, bật lịch bằng
`GSMAP_NOW_LIVE_ENABLED=true` hoặc `IFS_LIVE_ENABLED=true` trong `.env` và cập nhật
các container Airflow. [Cấu hình, log và cách chạy thử](docs/raw_to_bronze_workflow.md#weather-live).

### Backfill dữ liệu hiệu chỉnh Live

Nếu mục tiêu là hiệu chỉnh offline, job `tools.calibration.offline_weather`
tái sử dụng Silver và lấy cửa sổ thiếu từ nguồn để ghi Parquet cục bộ.
[Cách chạy và tiếp tục job](docs/calibration/live-source-readiness.md#chuẩn-bị-dữ-liệu-hiệu-chỉnh-ngoại-tuyến).

[Job trực tiếp](tools/calibration/direct_weather_backfill.py) nạp runoff GFS
và mưa PDIR‑Now từ Raw đến Silver, không cần trigger Airflow. Phạm vi mặc định
là tháng 6–9 của 2022 và 2023 theo giờ Sơn La, kèm 7 ngày mưa PDIR‑Now trước mùa.
Chạy từ thư mục gốc khi stack và Spark đã bật.

```bash
docker compose exec -d -w /opt/flashflood airflow-scheduler sh -c \
  'exec python -u -m tools.calibration.direct_weather_backfill >> dataset/qa/weather_calibration/direct_rainy_fit.log 2>&1'
tail -f dataset/qa/weather_calibration/direct_rainy_fit.log
```

Sau khi tắt stack, chạy lại cùng lệnh để tiếp tục từ checkpoint
`dataset/qa/weather_calibration/direct_rainy_fit.json`. Job đối chiếu dữ liệu
đã lưu để chỉ bổ sung phần còn thiếu. [Chi tiết phạm vi và kiểm tra](docs/calibration/live-source-readiness.md#backfill-tập-hiệu-chỉnh-gfs-và-pdir-now).

### Silver

Bật Spark trước khi chạy các DAG Silver. `silver_basin_topology` là đầu vào
chung cho các pipeline dùng basin. Các DAG đọc snapshot Iceberg đã chốt, kiểm
tra chất lượng và ghi lại snapshot đầu ra, audit và lineage.

| DAG | Đầu vào cần có | Đầu ra chính |
| --- | --- | --- |
| [`silver_basin_topology`](airflow/dags/silver_basin_topology.py) | HydroBASINS và BasinATLAS L12 trong Bronze | `dim_basin`, `basin_edge` |
| [`silver_basin_static_features`](airflow/dags/silver_basin_static_features.py) | Basin, DEM, SoilGrids, WorldCover, BasinATLAS | `basin_static_feature`, `basin_feature_lineage`. Build hiện tại gồm terrain, soil 0–30 cm, land cover và Atlas. |
| [`silver_basin_curve_number`](src/flashflood_data/pipelines/silver_curve_number/README.md) | Basin L12, HYSOGs250m và WorldCover | `basin_curve_number`. Tính CN theo tổ hợp đất và lớp phủ. |
| [`silver_weather_aggregation`](airflow/dags/silver_weather_aggregation.py) | Raster slice, source grid và basin | `grid_basin_weight`, `basin_weather_value`. Chạy theo tháng và ưu tiên GSMaP đạt QA trên cùng cửa sổ mưa. |
| [`silver_weather_incremental`](airflow/dags/silver_weather_incremental.py) | Manifest thay đổi và snapshot Bronze đã audit | Cập nhật `basin_weather_value` theo cửa sổ hoặc cycle bị ảnh hưởng. |
| [`silver_weather_backfill`](airflow/dags/silver_weather_backfill.py) | Snapshot thời tiết lịch sử, grid và basin | Cùng đầu ra Silver. Mỗi tháng là một task, nhường pool ghi giữa các tháng. |
| [`silver_river_network`](airflow/dags/silver_river_network.py) | HydroRIVERS Bronze, basin và dữ liệu tham chiếu theo config | `dim_river_reach`, `river_reach_edge`, `river_basin` |
| [`silver_road_network`](airflow/dags/silver_road_network.py) | OSM Bronze và basin | `dim_road_node`, `dim_road_edge`, `road_basin` |
| [`silver_river_crossings`](airflow/dags/silver_river_crossings.py) | Kết quả Road và River Silver, OSM waterway | `river_crossing` |
| [`silver_settlements`](src/flashflood_data/pipelines/silver_settlements/README.md) | OSM và GeoNames Bronze, ranh xã Sơn La và basin | `dim_settlement` |
| [`silver_facilities`](airflow/dags/silver_facilities.py) | OSM Bronze, Exposure AOI và basin | `dim_facility`, `facility_basin` |
| [`silver_population`](airflow/dags/silver_population.py) | WorldPop, basin và hai bộ ranh xã đã harmonize | `source_grid`, `population_grid`, `population_by_admin`, `population_by_basin` |
| [`silver_road_routing_profile`](src/flashflood_data/pipelines/silver_road_routing_profile/README.md) | Road đã audit, tile DEM và lớp phân loại núi | `road_edge_terrain`, `road_edge_travel_profile` |
| [`silver_road_access_points`](src/flashflood_data/pipelines/silver_road_access_points/README.md) | Road, OSM place và Facilities | `road_access_point` |

### Định tuyến và khả năng tiếp cận

[Thiết kế danh mục địa điểm dùng chung](docs/pipeline_architecture_and_roadmap.md#26-danh-mục-dân-cư-và-công-trình-dùng-chung-cho-kg-và-định-tuyến) mô tả luồng đưa GeoNames qua Raw và Bronze vào `silver.dim_settlement`. Các công trình bổ sung đi qua `silver_facilities` để cả KG và định tuyến đọc cùng danh mục. Các release mô phỏng cũ vẫn dùng được danh mục ghim. [Cách công bố danh mục mới](src/flashflood_data/pipelines/silver_settlements/README.md#chạy-lần-đầu).

[Runbook định tuyến](docs/runbooks/road_routing_accessibility.md) hướng dẫn chuẩn
bị AOI routing bằng `make lakehouse-routing-aoi`, chạy Road/Crossings và hai DAG
Silver, nạp báo cáo đường qua
[`road_status_ingest`](src/flashflood_data/pipelines/road_status_ingest/README.md),
mô phỏng cô lập bằng
[`gold_road_accessibility`](src/flashflood_data/pipelines/gold_road_accessibility/README.md)
và mở panel tại localhost.

### Gold đánh giá lưu vực

[`gold_basin_flood_assessment`](airflow/dags/gold_basin_flood_assessment.py)
đọc Weather và Curve Number Silver theo snapshot đã audit để tính mưa,
mưa dư SCS–CN và runoff theo cửa sổ 1, 3 và 6 giờ. DAG
[`gold_basin_scs_cn_reference`](src/flashflood_data/pipelines/gold_scs_cn_reference/README.md) tính
P99 mưa và Q33/Q67 độ ẩm cho bộ tham chiếu được ghim vào assessment. CURRENT
3 giờ dùng Policy A khi cấu hình bộ ngưỡng mưa dư và runoff đã hiệu chỉnh.
Xem cấu hình trigger,
cách đọc kết quả và thứ tự file trong [hướng dẫn DAG Gold](src/flashflood_data/pipelines/gold_basin_flood_assessment/README.md).

[`gold_impact_and_publish`](airflow/dags/gold_impact_and_publish.py) ghim
assessment 3 giờ đã audit và graph Neo4j `READY` cùng phạm vi. DAG tính phơi
nhiễm, trạng thái chiều đường và khả năng tiếp cận trên toàn AOI định tuyến.
Ba bảng kết quả được công bố cùng một `release_id`. Xem cấu hình chạy tay và
cách đọc kết quả trong [hướng dẫn Gold Impact](src/flashflood_data/pipelines/gold_impact/README.md).
API phục dựng trạng thái toàn mạng từ các ngoại lệ Gold và coverage của đúng
release. [Cách gọi API](docs/runbooks/road_routing_accessibility.md#4-đọc-trạng-thái-và-so-sánh-tuyến-theo-risk-release)

Chi tiết cách chạy và đọc code ở [các package pipeline](#7-cấu-trúc-repository)
và [kiến trúc Spark Silver](docs/spark_bronze_to_silver_architecture.md).

### Flood event

```text
Excel lịch sử → historical_flood_to_bronze ─┐
Tin báo → flood_news_collection → Bronze ───┴→ flood_event_mentions → silver_flood_events
```

| DAG | Công việc |
| --- | --- |
| [`historical_flood_to_bronze`](airflow/dags/historical_flood_to_bronze.py) | Lưu `dataset/Lu_Son_La_2020_2026.xlsx` vào Raw, kiểm checksum và parse từng dòng vào `bronze.historical_event_raw`. |
| [`flood_event_mentions`](airflow/dags/flood_event_mentions.py) | Đọc Excel Bronze hoặc `bronze.news_article_raw`, đối chiếu địa danh và trích bằng chứng bằng luật. Ghi `silver.source_document` và `silver.flood_event_mention`. |
| [`silver_flood_events`](airflow/dags/silver_flood_events.py) | Đọc cặp snapshot đã audit từ Mentions và `silver.dim_basin`. Hợp nhất sự kiện, giữ bằng chứng và gán basin vào `silver.observed_flood_event`, `silver.event_evidence` và `silver.event_basin`. |
| [`flood_news_collection`](airflow/dags/flood_news_collection.py) | 07:00 giờ Việt Nam. Quét báo, nạp tối đa 12 bài còn thiếu vào Raw và Bronze rồi chạy hai bước Silver. |
| [`gold_flood_replay_discovery`](airflow/dags/gold_flood_replay_discovery.py) | 09:35 giờ Việt Nam. Tạo Replay khi sự kiện đã duyệt có đủ release hồi cứu tương thích. |

Xem [hướng dẫn tải lịch sử, duyệt, cập nhật KG và Replay](docs/runbooks/flood_news_review.vi.md).
Trên [dashboard](http://127.0.0.1:8097/events), chọn **Duyệt bằng chứng**.
Sau khi duyệt một nhóm, bấm **Công bố các quyết định đã duyệt** để chạy riêng hai bước Silver
và theo dõi trạng thái Airflow trên dashboard.
Liên kết sự kiện
theo tên xã có loại `admin_reference`. Diện tích ngập chỉ được ghi khi có
footprint đã xác minh, nên cần lọc loại bằng chứng khi chọn nhãn cấp basin.

## 4. Dữ liệu đã có trên lakehouse local

Số liệu dưới đây được đọc qua Trino ngày **02/12/2026**. Các count tính toàn bảng
trên máy đã kiểm tra, có thể gồm nhiều revision hoặc phiên bản xử lý. Máy clone
mới tạo dữ liệu theo các DAG đã chạy trên máy đó.

Meta ghi nhận **205 object static**, **32.667 object GSMaP**, **167 object ERA5-Land**
và **1 workbook lịch sử** ở trạng thái `available`. Inventory có thể gồm cả
file phụ trợ như metadata lưới và checksum sidecar.

| Bảng | Số dòng |
| --- | ---: |
| `bronze.basin_polygon_raw` / `river_reach_raw` | 6.392 / 87.008 |
| `bronze.admin_boundary_raw` / `osm_feature_raw` | 12.012 / 70.096 |
| `bronze.raster_coverage` / `historical_event_raw` | 111 / 32 |
| `silver.dim_basin` / `basin_static_feature` | 179 / 179 |
| `silver.dim_river_reach` / `dim_road_edge` / `river_crossing` | 43.512 / 134.481 / 16.293 |
| `silver.dim_facility` / `facility_basin` | 136 / 128 |
| `silver.population_grid` / `population_by_admin` / `population_by_basin` | 2.461.357 / 293 / 166 |
| `silver.source_document` / `flood_event_mention` | 32 / 31 |
| `silver.observed_flood_event` / `event_evidence` / `event_basin` | 3 / 3 / 25 |

| Weather product | Raster slice Bronze | Dòng mưa có giá trị trong Silver |
| --- | ---: | ---: |
| GSMaP Standard | 32.667 | 3.870.432 |
| ERA5-Land | 759.864 | 3.213.483 |

Ở Silver, mưa GSMaP Standard có mốc cuối `window_end` ngày 25/06/2022 UTC và
mưa ERA5-Land tới 31/07/2024 UTC. Mốc cuối và số dòng là thông tin kiểm kê.
Kiểm tra coverage theo từng basin và khoảng thời gian trước khi dùng để đánh giá.

### Kết quả backfill và hiệu chỉnh Live

Đối soát Silver lúc **16:54 ngày 15/12/2026** theo giờ Việt Nam, trên 179 basin L12.

| Nguồn | Cửa sổ đã có đủ dòng basin | Cửa sổ trong phạm vi backfill |
| --- | ---: | ---: |
| GFS `surface_runoff` theo cycle và giờ hiệu lực | 1.104 | 11.760 |
| Mưa PDIR‑Now theo giờ | 432 | 6.192 |

Job mới đã bổ sung 96 cửa sổ GFS vào Bronze và Silver. Lô GFS đầu đủ
144/144 cửa sổ và có 25.329 giá trị trong 25.776 dòng basin. Lô PDIR‑Now đầu
đủ 144/144 cửa sổ từ lượt nạp trước và được bỏ qua. Backfill vẫn đang chạy.

Đợt 26–28/07/2025 được dùng làm ca đối chiếu phương pháp. Bộ ngưỡng
PDIR‑Now thử nghiệm đã công bố vào `gold.basin_scs_cn_reference` cho tháng
6–9. P99 mưa có ở 179 lưu vực, P95 mưa dư SCS–CN có ở 107 lưu vực.
[Hồ sơ và giới hạn kiểm chứng](docs/calibration/son-la-live-method-20261217.md).

### Dashboard Live và Historical Replay

[Kế hoạch hoàn thiện web ngày 12/12/2026](docs/superpowers/plans/2026-12-12-dashboard-live-replay.vi.md)
tổng hợp cách nối API, bản đồ, KG, tác động và định tuyến theo release.

Adaptive Streaming đã có pilot Tomorrow.io. Kafka chuyển sự kiện, Spark
Structured Streaming chuẩn hóa dự báo từng phút, Redis phục vụ bản tạm qua
API và SSE. Airflow lưu lịch sử và audit theo batch. Pilot đã thử với dữ liệu
thật và với phiên mở tự động trong bài phát lại. Lịch tự động mặc định tắt,
chờ nghiệm thu với Gold Live. [Kết quả pilot](docs/adaptive_streaming_status.vi.md)
· [Cách chạy](docs/tomorrow_pilot_manual.vi.md).

Luồng Live cho GFS, PDIR‑Now và GSMaP NOW dùng chung Kafka và Redis. Web
hiển thị mưa và runoff tạm tính theo basin, còn Airflow nhận file đã cắt AOI
để ghi Iceberg. [Bật và kiểm tra luồng](docs/runbooks/live_grid_weather.md).

Lớp **Nguy cơ thử nghiệm** vẽ kết quả PDIR‑Now theo một revision Redis
cho toàn bộ Sơn La. `gold_live_assessment` công bố cùng bộ đánh giá
vào Gold khi bật cấu hình, ghim graph cho Impact và định tuyến.
[Cách xem mô phỏng 26–28/07/2025](docs/runbooks/live_grid_weather.md).

Chế độ [Mô phỏng Live](docs/runbooks/live_simulation.vi.md) có sẵn khi mở
dashboard bằng `make simulation-up` với cấu hình mô phỏng đã bật. Dùng mưa tự tạo hoặc bản sao PDIR-Now
để thử ngưỡng giả định ngoài mùa.
Có thể chọn giờ cần công bố Gold, xem tác động qua KG và so sánh tuyến.
Profile `simulation` dùng Redis riêng. Hai DAG xử lý là `gold_live_assessment`
và `gold_impact_and_publish`.

Dashboard v2 có tổng quan theo cửa sổ 1/3/6 giờ, bản đồ chuyên đề, chi tiết
lưu vực, giải thích phơi nhiễm qua KG, so sánh tuyến và hồ sơ sự kiện. API
đọc dữ liệu Silver và Gold qua Trino, tra quan hệ qua Neo4j và ghim bản đồ,
KG, tác động và tuyến theo cùng release. Màn hình Live hiển thị thời tiết
tạm trong khi chờ Gold operational được công bố.
[Mở web và chạy kiểm thử](web/dashboard/README.md) ·
[Đối chiếu Dashboard v2](docs/FloodLakeKG_Web_Dashboard_Implementation_Plan_v2%20%281%29.md#đối-chiếu-triển-khai).

DAG [`gold_flood_replay`](src/flashflood_data/pipelines/gold_flood_replay/README.md)
công bố timeline theo giờ vào
`gold.flood_replay_run` và `gold.flood_replay_slot`. Web phát lại các release
đã ghim và hiển thị riêng những giờ chưa có release.
[Cách công bố timeline và mở mẫu Sơn La](docs/runbooks/historical-replay.md).

[Thiết kế Gold và nguồn dữ liệu dashboard](docs/FloodLakeKG_Gold_and_Demo_Design.vi.md).

## 5. Xem bảng và log

| Công cụ | Địa chỉ hoặc cách chạy |
| --- | --- |
| Airflow | <http://127.0.0.1:8080/>. Mở DAG run, chọn task rồi vào **Logs**. |
| MinIO | Console tại <http://127.0.0.1:9001/>, S3 API tại `127.0.0.1:9000`. |
| Polaris | REST catalog tại `127.0.0.1:8181`. |
| Trino | `make query-up`. Web UI tại <http://127.0.0.1:8083/> hiển thị trạng thái truy vấn. |
| CloudBeaver | `make query-ui-up`, mở <http://127.0.0.1:8978/> để duyệt bảng và viết SQL. |

DBeaver desktop kết nối `127.0.0.1:8083`. CloudBeaver dùng `trino:8080` vì chạy
trong Docker. Catalog Trino tên `lakehouse`, user local có thể dùng `analyst`
và để trống password. Trino Iceberg connector ở chế độ chỉ đọc.
Xem [hướng dẫn kết nối và câu SQL mẫu](docs/query_iceberg_with_trino.md).

```bash
docker compose --profile query exec -T -e 'JAVA_TOOL_OPTIONS=-Xms16m -Xmx96m' trino trino \
  --execute 'SHOW TABLES FROM lakehouse.silver'

docker compose logs -f airflow-scheduler airflow-dag-processor airflow-api-server
```

```sql
SELECT basin_version, count(*) AS basin_count
FROM lakehouse.silver.dim_basin
GROUP BY basin_version;

SELECT job_name, status, finished_at
FROM lakehouse.meta.pipeline_runs
ORDER BY started_at DESC
LIMIT 15;
```

Log task lưu dưới `dataset/lakehouse/airflow/logs/` theo cấu hình mặc định.
Nếu xảy ra `InvalidSignatureError` khi mở log, kiểm tra các container Airflow
dùng cùng `AIRFLOW_API_SECRET_KEY` và recreate đồng thời ba service Airflow.

## 6. Audit, repair và reset

- **Audit Bronze cũ.** Chạy
  `make dq-audit-plan DATASET=bronze.weather_raster_slice LIMIT=100` để xem mẫu
  trước khi dùng [`bronze_quality_backfill`](airflow/dags/bronze_quality_backfill.py)
  ở chế độ apply. Quy tắc fatal chặn publish, dòng reject đi vào Quarantine,
  dòng warning có thể publish kèm trạng thái.
  [Runbook DQ](docs/runbooks/data_quality_and_quarantine.md)
- **Repair theo AOI.** Audit phạm vi trước rồi xử lý đúng nguồn và cửa sổ thiếu.
  Các mốc thời gian của máy khác cần lấy từ dữ liệu đã ingest trên máy đó.
  [Runbook coverage repair](docs/runbooks/aoi_coverage_repair.md)
- **Tắt bình thường.** `docker compose --profile '*' down` tắt cả dashboard và streaming, giữ dữ liệu để bật lại.
  Trạng thái mặc định nằm ở `dataset/lakehouse/`. Có thể cấu hình đường dẫn qua
  `LAKEHOUSE_DATA_ROOT`.

### Reset toàn bộ lakehouse local

Chỉ dùng khi muốn xóa dữ liệu lakehouse và chạy lại từ đầu. Các lệnh dưới đây
dành cho đường dẫn state mặc định `./dataset/lakehouse`. Chúng xóa MinIO Raw và
Warehouse, cơ sở dữ liệu, lịch sử Airflow và workspace CloudBeaver. File nguồn
trong các thư mục khác của `dataset/` vẫn dùng được để ingest lại.

```bash
COMPOSE_PROFILES=query,query-ui,spark docker compose down -v --remove-orphans &&
  rm -rf -- ./dataset/lakehouse
```

Sau đó chạy `make lakehouse-all-up`, kiểm tra AOI và chạy lại Landing → Bronze →
Silver theo phụ thuộc ở [mục 3](#3-chạy-dag).

## 7. Cấu trúc repository

| Đường dẫn | Vai trò |
| --- | --- |
| [`airflow/dags/`](airflow/dags/) | Entrypoint để Airflow nhận DAG. Tên file khớp pipeline trong [mục 3](#3-chạy-dag). |
| [`config/`](config/) | `study_area.yaml` định nghĩa phạm vi. `sources/` chứa config provider, `pipelines/` chứa policy từng luồng, `quality/` chứa rule DQ. |
| [`src/flashflood_data/pipelines/`](src/flashflood_data/pipelines/) | Package theo pipeline. Đọc `airflow.py` để thấy task, `runtime.py` để thấy I/O và orchestration, rồi đến parser, transform hoặc `spark_job.py`. |
| [`src/flashflood_data/shared/`](src/flashflood_data/shared/) | Batch, geospatial, Meta/DQ, lưới dùng chung và Spark runtime. |
| [`src/flashflood_data/storage/`](src/flashflood_data/storage/) | I/O HTTP, MinIO, Polaris và Iceberg. |
| [`spark/jobs/`](spark/jobs/) và [`infra/`](infra/) | Spark submit gateway và job hỗ trợ, cùng Dockerfile và bootstrap các service. |
| [`tools/`](tools/) | `bootstrap/` cho setup, `smoke/` cho kiểm tra thực tế, `migrations/` cho chuyển dữ liệu, `news_crawl/` cho thu thập tin báo. |
| [`tests/`](tests/) và [`docs/`](docs/) | Unit, contract và integration test. Schema, runbook và kế hoạch nằm trong docs. |

Điểm vào khi cần đọc sâu từng nhóm:

- **AOI và Raw/Bronze.** [Study Area](src/flashflood_data/pipelines/study_area/README.md) ·
  [Static Landing](src/flashflood_data/pipelines/static_landing/README.md) ·
  [Static Bronze](src/flashflood_data/pipelines/static_bronze/README.md) ·
  [Weather ingest](src/flashflood_data/pipelines/weather_ingest/README.md).
- **Basin, weather và mạng.** [Topology](src/flashflood_data/pipelines/silver_basin/README.md) ·
  [Static Features](src/flashflood_data/pipelines/silver_static_features/README.md) ·
  [Weather Silver](src/flashflood_data/pipelines/silver_weather/README.md) ·
  [River](src/flashflood_data/pipelines/silver_river/README.md) ·
  [Road](src/flashflood_data/pipelines/silver_road/README.md) ·
  [Crossings](src/flashflood_data/pipelines/silver_crossings/README.md).
- **Exposure và flood event.** [Facilities](src/flashflood_data/pipelines/silver_facilities/README.md) ·
  [Population](src/flashflood_data/pipelines/silver_population/README.md) ·
  [DAG Flood Events](src/flashflood_data/pipelines/flood_events/airflow.py).
- **Thiết kế các bước tiếp theo.** [Schema Gold, Serving và KG](docs/schema_contract/data.md) ·
  [Đánh giá lũ đa cửa sổ](docs/FloodLakeKG_Multi_Window_Flood_Assessment_Plan%20%281%29.md) ·
  [Adaptive streaming](docs/FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md) ·
  [Dashboard v2](docs/FloodLakeKG_Web_Dashboard_Implementation_Plan_v2%20%281%29.md) ·
  [Nhật ký tối ưu pipeline](docs/pipeline_performance_optimization_log.md).

## 8. Kiểm tra trước khi push

Nếu `.venv` được tạo trước khi bổ sung thư viện kiểm thử API và streaming, chạy
`.venv/bin/python -m pip install -r requirements.lock -r requirements/test.txt`
để cập nhật môi trường theo cùng cấu hình của `make setup`.

```bash
make test
make lint
docker compose config --quiet
```

GitHub Actions chạy kiểm tra Python, web và Compose khi mở PR. Job tích hợp Airflow, Spark và Iceberg dùng stack tạm trên runner, bật bằng tùy chọn `lakehouse_smoke` khi chạy workflow thủ công. [Định nghĩa workflow](.github/workflows/ci.yml).

Để chạy một nhóm test, truyền đường dẫn cho `.venv/bin/python -m pytest -q`.
Dùng `make spark-smoke` để kiểm tra Spark/Sedona và Iceberg trên bảng tạm.
Khi cần đối chiếu kết quả một run thật, xem cả output snapshot và DQ trong Meta.
