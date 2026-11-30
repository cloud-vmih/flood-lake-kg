# FloodLakeKG — Geospatial Lakehouse cho lũ quét Sơn La

Repository xây dựng Lakehouse địa không gian để tích hợp dữ liệu theo phiên bản, tạo feature theo
lưu vực nhỏ và chuẩn bị dữ liệu cho threat B0–B3, Knowledge Graph và routing lũ quét tại Sơn La.

Luồng vận hành hiện tại dùng **HydroBASINS level 12 (L12)**, hai DAG static, bốn DAG
weather động và các DAG Silver Basin, Weather, River Network, Road Network và River Crossings:

```mermaid
flowchart LR
    A[make lakehouse-aoi] --> B[5 AOI L12]
    B --> C[static_source_landing]
    C --> D[MinIO raw]
    C --> E[Iceberg meta]
    D --> F[static_source_to_bronze]
    E --> F
    F --> G[Iceberg bronze]
    F --> H[Quality và lineage trong meta]
    G --> I[silver_basin_topology qua Spark/Sedona]
    I --> J[silver.dim_basin + silver.basin_edge]
    G --> R[silver_river_network qua Spark/Sedona]
    J --> R
    R --> O[dim_river_reach + river_reach_edge + river_basin]
    G --> RD[silver_road_network qua Spark/Sedona]
    J --> RD
    RD --> RO[dim_road_node + dim_road_edge + road_basin]
    O --> CX[silver_river_crossings qua Spark/Sedona]
    RO --> CX
    J --> CX
    CX --> CXR[silver.river_crossing]
    B --> W[GSMaP NOW / Standard<br/>ERA5-Land / IFS ingest]
    W --> D
    W --> E
    W --> G
```

Pipeline file-first L10 trước đây không còn là luồng vận hành của project. Artifact L10 trong
`dataset/harmonized`, `dataset/derived` và `dataset/qa` chỉ được giữ để đối chiếu; README không
hướng dẫn chạy lại pipeline đó.

## Trạng thái hiện tại

Cập nhật code ngày **15/11/2026** (số liệu Iceberg bên dưới là lần kiểm tra cũ, không phải số liệu Silver Weather):

| Hạng mục | Trạng thái |
| --- | --- |
| PostgreSQL, MinIO, Polaris và Airflow 3 | Đã vận hành bằng Docker Compose |
| AOI | Đã dựng bốn AOI Sơn La và `vietnam_hydrological_aoi` theo L12 + một hop thượng nguồn |
| Static Source Landing | 10 nguồn đang hoạt động; source flood-event legacy đã gỡ khỏi DAG nhưng dữ liệu cũ vẫn được giữ |
| Static Bronze | Sáu bảng Bronze đã có dữ liệu; parser chạy idempotent theo `object_id` |
| Trino/CloudBeaver/DBeaver | Đã có profile đọc Iceberg qua Polaris và giao diện web tùy chọn |
| Spark/Sedona/Iceberg | Runtime local đã pin Spark 4.1.3, Scala 2.13, Java 17, Iceberg 1.11.0 và Sedona 1.9.1; Airflow submit qua gateway nội bộ và không chạy driver trong scheduler |
| DQ/quarantine | Contract/policy/quarantine đã tích hợp vào Landing, Bronze và Silver basin; fatal chặn build, row reject vào quarantine và warning vẫn được publish có trạng thái |
| Silver L12 | `silver_basin_topology` đã ghi `dim_basin` và `basin_edge` cho 179 basin thuộc AOI thủy văn Sơn La; Bronze vẫn giữ subset Việt Nam rộng hơn. Pipeline chọn revision, lọc AOI, normalize, dựng topology, DQ, MERGE và audit/lineage. |
| Silver Weather | Đã smoke tháng 01–02/2020: 1.817 trọng số grid–basin và 1.805.759 dòng basin weather sau policy ưu tiên GSMaP; giữ 1.618 dòng mưa ERA5 fallback. Spark chạy từng tháng, retry dùng manifest. Chưa xác nhận toàn bộ backfill. |
| Silver River Network | Lakehouse local có River `river-908118d2908038a2` với 43.512 reach. DAG `silver_river_network` pin revision/snapshot, chuẩn hóa bằng Spark/Sedona, dựng topology, overlay basin, kiểm DQ/quarantine và ghi Meta. [Luồng đọc code và lệnh chạy](src/flashflood_data/pipelines/silver_river/README.md). |
| Silver Road Network | Đã publish Road v2 nối theo node OSM, gồm 123.620 node và 130.996 cạnh trên 171/179 basin Sơn La. DAG có bốn task, staging và audit. [Luồng đọc code và lệnh chạy](src/flashflood_data/pipelines/silver_road/README.md). |
| Silver River Crossings | Đã publish v2 với OSM waterway, có 8.410 dòng trên 161/179 basin, gồm 619 `bridge`, 5 `ford` và 7.786 `unknown`. V1 còn tra được theo phiên bản xử lý. [Luồng đọc code và lệnh chạy](src/flashflood_data/pipelines/silver_crossings/README.md). |
| GSMaP, ERA5-Land và IFS | Bốn DAG scoped Raw → Meta → Bronze đã hoàn tất; GSMaP Standard và ERA5-Land đã tối ưu giới hạn backfill, resume theo object thiếu và bốn fetch task song song; các DAG tạo mới đều pause |
| Threat B0–B3, KG, routing và dashboard | Chưa triển khai |

Snapshot Iceberg được kiểm tra gần nhất:

| Bảng | Số dòng | Nội dung |
| --- | ---: | --- |
| `meta.source_objects` | 209 | Raw object bất biến, gồm hai object GSMaP sample và dữ liệu static/legacy |
| `meta.pipeline_runs` | 212 | Run landing/parse và quyết định publish |
| `meta.quality_results` | 1.211 | Kết quả quality rule theo run/object/snapshot |
| `meta.table_snapshot_ref` | 204 | Liên kết run với Iceberg snapshot |
| `meta.lineage_edges` | 204 | Lineage Raw object → Bronze snapshot |
| `bronze.basin_polygon_raw` | 1.194.591 | HydroBASINS L12 và BasinATLAS L12 |
| `bronze.river_reach_raw` | 1.428.959 | HydroRIVERS Asia |
| `bronze.admin_boundary_raw` | 12.012 | Địa giới Sơn La và GADM lịch sử |
| `bronze.raster_coverage` | 111 | Metadata raster; pixel vẫn nằm trong MinIO |
| `bronze.historical_event_raw` | 32 | Dữ liệu legacy được giữ lại; static DAG không còn cập nhật bảng này |
| `bronze.osm_feature_raw` | 763.704 | Nhóm OSM phục vụ lũ và facility thiết yếu |

Các số trên là snapshot, không phải hằng số. Dùng Trino hoặc `bronze reconcile` để kiểm tra trạng
thái thực tế sau mỗi lần chạy DAG.

Snapshot weather cũ dùng contract theo từng ô không còn tương thích với schema hiện tại. Sau khi
reset local và trigger lại, pipeline tạo `silver.source_grid`, `bronze.weather_raster_slice` và
`meta.object_lifecycle`. ERA5-Land và IFS vẫn cần sample provider thật trước khi chạy catch-up lớn.

## Yêu cầu môi trường

- Linux x86_64 hoặc Windows + WSL2 x86_64.
- Docker Engine và Docker Compose v2.
- Python 3.11, Git, GNU Make và OpenSSL.
- Tài khoản Copernicus Data Space Ecosystem để tải DEM.
- Nên có ít nhất 10 GiB dung lượng trống sau khi tải dữ liệu.

Trên WSL2, đặt repository trong filesystem Linux, ví dụ `~/projects/FloodLakeKG`; không đặt repository dưới `/mnt/c/`
vì bind mount và quyền file sẽ chậm, dễ lỗi hơn. Cũng không đặt volume PostgreSQL/MinIO dưới `/mnt/c/`.
Nếu user chưa dùng được Docker mà không có `sudo`, chạy `sudo usermod -aG docker "$USER"`, đăng
xuất rồi đăng nhập lại WSL.

## Cài đặt và khởi động

Bootstrap đầy đủ trên máy mới:

```bash
make bootstrap
```

Lệnh này kiểm tra prerequisite, tạo `.venv`, cài runtime, sinh secret local, build image, khởi
động stack và chạy smoke test. Nếu Python 3.11 có đường dẫn khác:

```bash
make bootstrap PYTHON=/duong/dan/toi/python3.11
```

Nếu chỉ muốn tạo môi trường Python trước khi dựng Docker, dùng:

```bash
make setup PYTHON=/duong/dan/toi/python3.11
```

Các lệnh vận hành stack:

```bash
make lakehouse-up
make lakehouse-all-up
make lakehouse-status
make lakehouse-smoke
make lakehouse-down
make lakehouse-all-down
```

`make lakehouse-all-up` bật cùng lúc stack cơ sở, Trino, CloudBeaver và Spark (master,
worker, submit gateway), đồng thời đăng ký catalog Polaris. Dùng sau khi đã bootstrap trên
máy mới. Lệnh chỉ khởi động các service chạy lâu dài; `spark-submit` là container chạy theo
từng job nên không được bật thường trực. `make lakehouse-up` vẫn chỉ bật stack cơ sở.

`make lakehouse-down` dừng stack cơ sở. `make lakehouse-all-down` tắt toàn bộ service do
`lakehouse-all-up` bật, gồm Trino, CloudBeaver và Spark. Cả hai lệnh giữ nguyên image,
volume và dữ liệu để có thể bật lại. Dữ liệu persistent nằm tại:

```text
dataset/lakehouse/postgres/
dataset/lakehouse/minio/
dataset/lakehouse/airflow/logs/
dataset/lakehouse/staging/
```

### Xóa lakehouse local và chạy lại từ đầu

Lệnh dưới đây xóa toàn bộ MinIO Raw/Warehouse, catalog Polaris, database và lịch sử Airflow
trong lakehouse local. Các file nguồn ở `dataset/raw/`, catalog file local ở `dataset/catalog/`
và AOI ở `dataset/harmonized/aoi/` được giữ lại để Landing có thể đăng ký và publish lại.

> Không chạy khi cần giữ snapshot Iceberg, object MinIO hoặc lịch sử DAG hiện tại.

```bash
docker compose down -v --remove-orphans

set -a
. ./.env
set +a
lakehouse_state_root="${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}"
case "$lakehouse_state_root" in
  ""|/|.|..) echo "Refusing unsafe LAKEHOUSE_DATA_ROOT: $lakehouse_state_root"; exit 1 ;;
esac
rm -rf -- "$lakehouse_state_root"

make lakehouse-up
make lakehouse-aoi
```

Sau đó trigger `static_source_landing`. Chỉ trigger `static_source_to_bronze` sau khi Landing
hoàn tất thành công. Vì cả PostgreSQL và MinIO đã bị xóa, lần chạy này tạo lại toàn bộ bảng Meta,
object Raw và bảng Bronze. `docker compose down -v` không đủ vì state của project dùng bind mount
trên host thay vì Docker named volume.

Đây cũng là migration local **một lần** bắt buộc khi chuyển từ contract weather theo từng ô sang
raster slice. Pipeline không tự động reset hoặc xóa lakehouse đang có.

Có thể đặt `LAKEHOUSE_DATA_ROOT=/duong/dan/tuyet/doi` trong `.env` để chuyển state sang ổ Linux
khác. Không commit `.env`.

### Cấu hình Copernicus DEM

Chạy `make lakehouse-init` hoặc tạo `.env` từ file mẫu, rồi điền:

```dotenv
FLASHFLOOD_CDSE_USERNAME=ten_dang_nhap
FLASHFLOOD_CDSE_PASSWORD=mat_khau
```

Không ghi credential vào YAML, Git, chat hoặc log.

### Cấu hình nguồn weather động

Bốn DAG weather chỉ đọc tên credential từ môi trường. Điền các giá trị cần dùng vào `.env`:

```dotenv
# JAXA GSMaP: Standard dùng wildcard revision vì tên file lịch sử và hiện tại khác nhau.
# Provider chỉ chấp nhận wildcard trên FTP và yêu cầu nó resolve đúng một file.
GSMAP_STANDARD_URL_TEMPLATE=ftp://hokusai.eorc.jaxa.jp/standard/v8/hourly_G/{year}/{month}/{day}/gsmap_gauge.{year}{month}{day}.{hour}{minute}.v8.*.dat.gz
GSMAP_NOW_URL_TEMPLATE=ftp://hokusai.eorc.jaxa.jp/now/half_hour_G/{year}/{month}/{day}/gsmap_gauge_now.{year}{month}{day}.{hour}{minute}.dat.gz
GSMAP_USERNAME=...
GSMAP_PASSWORD=...

# Copernicus CDS API
CDSAPI_URL=https://cds.climate.copernicus.eu/api
CDSAPI_KEY=...

# Không bắt buộc với endpoint Open-Meteo public; điền khi dùng commercial key.
OPEN_METEO_API_KEY=
```

Tài khoản CDS phải chấp nhận terms của dataset ERA5-Land trước lần tải đầu. Không đặt secret trong
`config/pipelines/weather/*.yaml`.

Tài liệu provider: [JAXA GSMaP user guide](https://sharaku.eorc.jaxa.jp/GSMaP/guide.html),
[Copernicus CDS API setup](https://cds.climate.copernicus.eu/how-to-api),
[ERA5-Land hourly](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-land) và
[Open-Meteo Single Runs](https://open-meteo.com/en/docs/single-runs-api).

### Cập nhật code trong image Airflow

Package `src/flashflood_data` được cài vào image, không bind mount trực tiếp. Sau khi sửa code
Landing/Bronze, build và recreate các service Airflow trước khi trigger DAG:

```bash
make lakehouse-airflow-build
docker compose up -d --no-deps --force-recreate \
  airflow-api-server airflow-scheduler airflow-dag-processor
make lakehouse-status
```

## Bước 1 — Dựng AOI L12

Đặt `hybas_as_lev12_v1c.*` trong `dataset/hybas_as_lev01-12_v1c/`, sau đó chạy:

```bash
make lakehouse-aoi
```

Lệnh tạo năm file trong `dataset/harmonized/aoi/`:

| AOI | Ý nghĩa |
| --- | --- |
| `core_aoi.geoparquet` | Địa giới Sơn La hiện hành |
| `hydrological_aoi.geoparquet` | Core và các basin L12 thượng nguồn được chọn |
| `environmental_aoi.geoparquet` | Hydrological AOI cộng buffer để lấy dữ liệu môi trường |
| `exposure_aoi.geoparquet` | Core cộng buffer và giới hạn trong Việt Nam |
| `vietnam_hydrological_aoi.geoparquet` | Toàn bộ basin L12 giao Việt Nam và một hop thượng nguồn; dùng để cắt các vector hydro lớn và đăng ký grid weather toàn quốc |

Các DAG không tự dựng AOI. Cần chạy lại bước này khi thay đổi basin level, upstream hops hoặc
buffer trong `config/study_area.yaml`.

### AOI ảnh hưởng dữ liệu raster thế nào

| Nguồn | Đơn vị Raw | Hành vi khi AOI thay đổi |
| --- | --- | --- |
| Copernicus DEM GLO-30 | Tile DEM | Tính lại tile giao Environmental AOI; chỉ tải tile còn thiếu |
| ESA WorldCover 2021 | Tile lớp phủ đất | Tính lại tile giao Environmental AOI; chỉ tải tile còn thiếu |
| SoilGrids 2.0 | GeoTIFF theo property × depth × statistic | Kiểm tra extent thực tế; phủ đủ thì tái sử dụng, thiếu thì tải bbox mới với ID mới |
| WorldPop 2025 | Raster Việt Nam | Raw không được cắt theo AOI ở Landing |

Raw object cũ luôn được giữ. AOI mở rộng chỉ tạo object mới khi xuất hiện tile mới hoặc vượt
extent SoilGrids cũ.

## Bước 2 — DAG `static_source_landing`

DAG Landing acquire hoặc tái sử dụng nguồn, validate, upload object/manifest lên bucket `raw`,
đăng ký Iceberg Meta và ghi audit. DAG dừng ở Raw, chưa parse field và chưa harmonize Silver.

```mermaid
flowchart TD
    R[register_meta_registry] --> P[publish_source theo source_id]
    P --> B[register_batch]
    B --> C[cleanup_batch]
    C --> A[audit_registered_meta]
    A --> S[publish_run_summary]
```

Các task có vai trò khác nhau:

| Task | Tác dụng |
| --- | --- |
| `register_meta_registry` | Upsert khai báo nguồn và dataset vào `meta.source_registry`, `meta.dataset_registry` |
| `publish_source` | Acquire/reuse, validate và upload object cùng manifest lên MinIO |
| `register_batch` | Đăng ký từng object thực tế vào `meta.source_objects` trong một Iceberg commit |
| `cleanup_batch` | Xóa staging và bản local tạm chỉ sau khi commit thành công |
| `audit_registered_meta` | Ghi `ingest_attempts`, `quality_results`, `table_snapshot_ref`, `pipeline_runs` |
| `publish_run_summary` | Tổng hợp source thành công/thất bại cho toàn DAG run |

Mười source hiện được cấu hình trong `config/pipelines/static_landing.yaml`:

```text
sonla_admin_2025
gadm_vnm_4_1
hydrobasins_v1c
basinatlas_v10
hydrorivers_v10
worldpop_vnm_2025
geofabrik_vietnam_snapshot
cop_dem_glo30_2024_1
soilgrids_2_0
esa_worldcover_2021_v200
```

Object có layout bất biến:

```text
s3://raw/static/<source_id>/<source_version>/<selection>/<asset_id>/<filename>
s3://raw/static/<source_id>/<source_version>/<selection>/<asset_id>/manifest.json
```

MinIO giữ byte nguồn đối với raster và các nguồn đã đúng phạm vi. Riêng HydroBASINS,
BasinATLAS và HydroRIVERS được lọc trong run staging trước khi vào Raw: provider archive đầy đủ
vẫn ở `dataset/`, còn MinIO giữ `hydrobasins_l12_vietnam_h1.zip`,
`basinatlas_l12_vietnam_h1.zip` và `hydrorivers_vietnam_h1.zip`. Manifest giữ checksum file
provider, checksum subset, AOI hash và số feature để replay/audit. Iceberg giữ URI, checksum,
selection, audit và lineage; GeoTIFF/ZIP không được đăng ký trực tiếp làm data file của bảng
Iceberg.

### Chạy Landing DAG

```bash
make lakehouse-source-landing-smoke
docker compose exec -T airflow-api-server \
  airflow dags unpause static_source_landing
docker compose exec -T airflow-scheduler \
  airflow dags trigger static_source_landing
```

DAG không có schedule. Có thể trigger trong Airflow UI tại <http://127.0.0.1:8080/>.

Chạy lại là an toàn: checksum và `object_id` giúp tái sử dụng object/manifest/row đã tồn tại. Nếu
AOI mở rộng, DEM và WorldCover chỉ bổ sung tile thiếu; SoilGrids chỉ tạo bbox raw mới khi raster
cũ không còn phủ đủ.

Nếu một source lỗi, các source khác vẫn có thể hoàn thành và run được đánh dấu `partial_failure`.
Sau khi sửa nguyên nhân, trigger lại DAG; không xóa bucket Raw hoặc bảng Meta để chạy lại từ đầu.

## Bước 3 — DAG `static_source_to_bronze`

DAG Bronze đọc `meta.source_objects`, tải object từ MinIO, parse định dạng nguồn, chạy quality
gate và ghi Iceberg theo từng `object_id`. Hai nguồn có nhiều object nhỏ được commit theo batch:
`sonla_admin_2025` dùng 25 object/task và `soilgrids_2_0` dùng 16 object/task. Mỗi object
vẫn giữ quality và lineage riêng; một batch chỉ tạo một snapshot Bronze:

| Bảng Bronze | Nguồn |
| --- | --- |
| `bronze.basin_polygon_raw` | HydroBASINS, BasinATLAS |
| `bronze.river_reach_raw` | HydroRIVERS |
| `bronze.admin_boundary_raw` | Sơn La 2025, GADM |
| `bronze.raster_coverage` | DEM, SoilGrids, WorldCover, WorldPop |
| `bronze.osm_feature_raw` | OSM hydrology, hydraulic structure, critical transport/facility |

`bronze.historical_event_raw` và Raw/Meta liên quan vẫn được giữ từ các lần chạy trước. Source
`historical_flood_evidence_2020_2026` đã được gỡ khỏi cả hai static DAG để chờ pipeline
flood-event riêng tiếp quản; trigger lại static DAG không xử lý source này.

`bronze.raster_coverage` chỉ lưu header, bbox, band, checksum và URI. Pixel vẫn nằm trong object
Raw ở MinIO; Bronze không mosaic hoặc cắt raster theo AOI.

### Idempotence của Bronze

Mỗi lần chạy, task `discover_<source_id>` vẫn kiểm tra toàn bộ object khả dụng. Một object được
skip khi đồng thời có:

- pipeline run có trạng thái `succeeded` hoặc `succeeded_with_warning` và đã publish;
- lineage đúng `(object_id, target_table, parser_version)`;
- slice của object vẫn tồn tại trong bảng Bronze.

Object mới từ Landing được parse và thêm slice mới. Object cũ hợp lệ không tạo parse task. Bật
`force_reprocess` sẽ xử lý lại object và replace đúng slice của object đó, không append trùng.
Danh sách còn thiếu được chia theo `batch_size` trong `config/pipelines/static_bronze.yaml`; các source
khác mặc định một object/task.

### Chạy Bronze DAG

```bash
make lakehouse-meta-bronze-smoke
docker compose exec -T airflow-api-server \
  airflow dags unpause static_source_to_bronze
docker compose exec -T airflow-scheduler \
  airflow dags trigger static_source_to_bronze
```

Chỉ chạy một source:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger \
  static_source_to_bronze \
  --conf '{"source_id":"geofabrik_vietnam_snapshot"}'
```

Chủ động parse lại source:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger \
  static_source_to_bronze \
  --conf '{"source_id":"geofabrik_vietnam_snapshot","force_reprocess":true}'
```

Đối soát Raw, Bronze và Meta:

```bash
.venv/bin/flashflood-data bronze reconcile
```

## Bước 4 — Bốn DAG weather động

| DAG | Schedule | Product | Giới hạn hiện tại mỗi run |
| --- | --- | --- | ---: |
| `gsmap_now_ingest` | phút 07 và 37 mỗi giờ | Gauge NOW v8 | 336 object = 7 ngày ở cadence 30 phút |
| `gsmap_standard_ingest` | phút 27 mỗi 6 giờ | Gauge Standard v8 | 2.160 object = 90 ngày ở cadence 1 giờ |
| `era5_land_ingest` | 02:43 hằng ngày | ERA5-Land hourly | Tối đa 12 file tháng lịch sử và 12 file ngày gần hiện tại cho mỗi run |
| `ifs_ingest` | phút 12 mỗi 6 giờ | IFS HRES Single Runs | 28 cycle |

Schedule chỉ đánh thức DAG. Planner đọc watermark theo cả product và `spatial_scope_id`, lập các
cửa sổ còn thiếu tới mốc an toàn của provider, rồi đối chiếu inventory Raw. Vì `catchup=False`,
Airflow không sinh hàng loạt DAG run cho lúc Docker tắt; application tự bù dữ liệu thiếu khi stack
chạy lại. Backfill explicit không đẩy cursor operational.
ERA5-Land dùng file tháng đến hết 09/2026, sau đó dùng file ngày từ 01/10/2026. Stream ngày
chỉ yêu cầu những ngày đã qua mốc trễ khoảng 5 ngày của nguồn; các ngày mới xuất hiện được bổ
sung ở run sau. CDS không có giờ công bố cố định, nên request chưa sẵn sàng sẽ được retry và
run kế tiếp tiếp tục từ watermark. Hai stream có watermark riêng, nên không cần chờ hết tháng
để ingest tháng hiện tại.

Luồng của mỗi DAG:

```text
provider → run staging → subset theo AOI Sơn La → scoped Raw + manifest
                                              ↘ silver.source_grid (lưới tham chiếu ổn định)
scoped Raw → bronze.weather_raster_slice → DQ + snapshot + lineage
                                         → xóa Raw sau 7 ngày nếu là NOW/IFS và đủ bằng chứng
```

Task graph đăng ký lưới toàn Việt Nam một lần, fetch payload vào staging, cắt theo AOI trước khi
publish Raw, rồi parse mỗi biến/thời điểm thành một raster slice. `cell_indices[i]` trỏ tới hàng
có cùng `cell_index` trong `silver.source_grid`; `values[i]` là giá trị tương ứng. Nhờ vậy Bronze
không nhân một lát 400 ô thành 400 hàng nhưng vẫn giữ identity của từng ô.

Raw được lưu theo scope và checksum:

```text
s3://raw/weather/<source_id>/<product>/<spatial_scope_id>/YYYY/MM/DD/<asset_id>/<checksum>/<filename>
s3://raw/weather/<source_id>/<product>/<spatial_scope_id>/YYYY/MM/DD/<asset_id>/<checksum>/<filename>.manifest.json
```

`meta.source_objects` giữ inventory, `meta.ingest_watermarks` giữ cursor riêng theo scope và
`meta.object_lifecycle` giữ vòng đời object. GSMaP Standard và ERA5-Land có retention `durable`.
GSMaP NOW và IFS có retention `transient_7d`: cleanup chỉ xóa payload và manifest Raw sau 7 ngày
khi đã có Bronze snapshot, QA `passed|warning` và lineage; Bronze vẫn được giữ. Object có slice
reject mang lifecycle `failed` nên Raw tiếp tục được giữ để review. Nếu bất kỳ bằng chứng nào thiếu
hoặc MinIO delete lỗi, object không được đánh dấu `expired` và lần sau sẽ thử lại.

### Audit/migrate DQ cho Bronze cũ

DAG `bronze_quality_backfill` được pause mặc định và không có schedule. Chạy audit trước; lệnh này
không rewrite Bronze và không gọi provider:

```bash
make dq-audit-plan DATASET=bronze.weather_raster_slice LIMIT=100
make lakehouse-dq-smoke
```

Sau khi review Meta/quarantine, trigger DAG với `mode=apply` cho batch nhỏ. Checkpoint gồm
dataset, input snapshot, policy và object nên có thể chạy tiếp mà không làm lại object đã apply.
Chi tiết xem [runbook DQ/quarantine](docs/runbooks/data_quality_and_quarantine.md).

ERA5-Land Bronze giữ accumulation gốc từ 00 UTC; Silver Weather đổi thành lượng theo giờ rồi
aggregate raster slice theo basin.
`silver.grid_basin_weight` và `silver.basin_weather_value` đã có code Spark/DAG và schema;
đã smoke trên stack và có dữ liệu Silver. Implementation hoàn tất theo xác nhận ngày 08/11;
nghiệm thu backfill của mỗi run xem log/Meta. Xem
[Silver Weather](src/flashflood_data/pipelines/silver_weather/README.md) trước khi chạy.

Build lại image sau khi pull code vì Airflow cần thêm `cdsapi`:

```bash
make lakehouse-airflow-build
docker compose up -d --no-deps --force-recreate \
  airflow-api-server airflow-scheduler airflow-dag-processor
```

Sau đó unpause DAG cần chạy:

```bash
docker compose exec -T airflow-api-server airflow dags unpause gsmap_now_ingest
docker compose exec -T airflow-api-server airflow dags unpause gsmap_standard_ingest
docker compose exec -T airflow-api-server airflow dags unpause era5_land_ingest
docker compose exec -T airflow-api-server airflow dags unpause ifs_ingest
```

Trigger catch-up theo watermark:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger gsmap_now_ingest
docker compose exec -T airflow-scheduler airflow dags trigger gsmap_standard_ingest
docker compose exec -T airflow-scheduler airflow dags trigger era5_land_ingest
docker compose exec -T airflow-scheduler airflow dags trigger ifs_ingest
```

Backfill một khoảng rõ ràng không đẩy cursor operational:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger gsmap_standard_ingest \
  --conf '{"mode":"backfill","start":"2020-01-01T00:00:00Z","end":"2020-02-01T00:00:00Z"}'
```

`max_objects` trong DAG conf cho phép override giới hạn của một run. Mặc định GSMaP Standard xử
lý 2.160 object giờ, tương đương 90 ngày; ERA5-Land xử lý tối đa 12 file mỗi stream
(tháng lịch sử và ngày gần hiện tại). Trong `mode=backfill`, planner loại object immutable đã có
trước khi áp giới hạn và không replay overlap,
nên trigger lại cùng khoảng sẽ lấy tiếp phần còn thiếu. Catch-up operational vẫn giữ overlap để
nhận revision: GSMaP Standard tiến ròng khoảng 87 ngày/run; stream tháng ERA5-Land tiến ròng
khoảng 11 tháng/run khi đang bù lịch sử.

Backfill cả khoảng có thể được trigger lại cho tới khi không còn object thiếu:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger \
  gsmap_standard_ingest \
  --conf '{"mode":"backfill","start":"2020-01-01T00:00:00Z","end":"2021-01-01T00:00:00Z"}'
```

Bốn DAG được tạo với `is_paused_upon_creation=True` và `max_active_runs=1`. GSMaP Standard gom
24 giờ vào một mapped task, GSMaP NOW gom 48 nửa giờ vào một task; một run Standard 90 ngày tạo
90 fetch instance nhưng chỉ tối đa bốn instance chạy đồng thời. Mỗi task Standard tái sử dụng một
FTP session cho 24 file giờ. Fetch dùng pool `weather_fetch` bốn slot, Airflow global parallelism
bốn và retry exponential backoff tối đa 30 phút. Mỗi fetch task ghi audit vào spool riêng trên
staging; task
`commit_fetch_attempts` dùng `weather_raw_writer` một slot để commit toàn bộ audit vào Iceberg một
lần. Publish Raw/Meta theo batch và Bronze dùng các writer pool một slot để tránh commit xung đột.
Mỗi batch Raw/Meta tra lifecycle theo danh sách `object_id` trong một lần đọc. Log
`weather_raw_publish_timings` tách thời gian chuẩn bị/upload object, commit inventory,
commit lifecycle và commit ingest attempts để theo dõi hiệu năng. Khi ghi `meta.ingest_attempts`,
batch đồng nhất run/source/attempt được tra theo danh sách `asset_id`, tránh bộ lọc OR cho từng
khóa bốn cột. Nếu fetch đã ghi một attempt `succeeded` cùng request fingerprint, bước publish
Raw giữ nguyên audit đó; bằng chứng publish nằm ở `meta.source_objects` và lifecycle. Nhờ vậy
không phải overwrite bảng `ingest_attempts` cho từng batch thành công.
Provider payload và bản scoped được giữ trong staging riêng theo pipeline/run để retry cả batch
không mất input; task `cleanup_weather_staging` đợi toàn bộ task `register_raw_and_meta`
và Bronze kết thúc trước khi dọn staging. Nếu run cũ đã dọn staging trong lúc task Raw còn chạy,
hãy kết thúc run đó rồi trigger run mới sau khi build lại image Airflow; không clear riêng các
task Raw của run cũ.
Bronze cũng gom GSMaP Standard theo 96 object và NOW theo 48 object trong một mapped task; mỗi
batch tạo một snapshot nhưng DQ, lineage và lifecycle vẫn được ghi theo từng `object_id`.
Task `parse_bronze` ghi một dòng `weather_bronze_phase_timings` vào Airflow log và lưu
`phase_seconds` trong `meta.pipeline_runs.metrics_json`: tra inventory, tra source grid, đọc Raw
từ MinIO, kiểm checksum, parse, quality, audit trước commit, commit Bronze và audit sau commit.
Audit sau commit còn được đo riêng theo snapshot ref, quality results, lineage edges và lifecycle
evidence; `quality_result_count` cho biết số finding được ghi trong batch.
Các thời gian là tổng theo batch (giây); `total_seconds` trong log còn gồm những thao tác ngoài
các pha đo và lần ghi trạng thái run cuối cùng.
Hiện `publish_bronze_update`
vẫn chạy sau khi nhóm Bronze thành công kể cả khi danh sách object cần parse rỗng; downstream về
sau phải dựa vào snapshot/lineage hoặc reconciliation, không dùng asset event làm nguồn sự thật.

## Xem log Airflow

Trong Airflow UI: mở DAG → DAG run → task instance → **Logs**.

```bash
docker compose logs -f \
  airflow-scheduler airflow-dag-processor airflow-api-server

find dataset/lakehouse/airflow/logs -type f | sort
```

Mọi container Airflow phải dùng cùng `AIRFLOW_API_SECRET_KEY`. Nếu đổi key, recreate đồng thời
API server, scheduler và DAG processor; nếu chỉ recreate một container, token log cũ có thể báo
`InvalidSignatureError`.

## Đọc dữ liệu Iceberg

Khởi động Trino read-only:

```bash
make query-up
make query-status
make query-smoke
```

Ví dụ truy vấn:

```bash
docker compose --profile query exec -T trino trino \
  --catalog lakehouse --schema bronze \
  --execute 'SELECT source_id, object_id, bbox_wgs84 FROM raster_coverage LIMIT 10'
```

Kiểm tra số ô và số giá trị trong từng weather slice:

```sql
SELECT source_id, source_product, variable, valid_time,
       cardinality(cell_indices) AS cell_count,
       cardinality(values) AS value_count
FROM lakehouse.bronze.weather_raster_slice
ORDER BY valid_time DESC
LIMIT 20;
```

Mở một slice thành từng ô khi cần debug, không dùng cách này để materialize toàn bộ Bronze:

```sql
SELECT s.slice_id, u.cell_index, u.value
FROM lakehouse.bronze.weather_raster_slice AS s
CROSS JOIN UNNEST(s.cell_indices, s.values) AS u(cell_index, value)
WHERE s.slice_id = '<slice_id>';
```

Kiểm tra retention Raw động:

```sql
SELECT retention_class, storage_status, count(*) AS object_count
FROM lakehouse.meta.object_lifecycle
GROUP BY retention_class, storage_status
ORDER BY retention_class, storage_status;
```

Trino Web UI tại <http://127.0.0.1:8083/> chỉ hiển thị trạng thái query. Muốn duyệt schema,
xem dữ liệu bảng và viết SQL ngay trên trình duyệt, chạy `make query-ui-up` rồi mở
<http://127.0.0.1:8978/>. Lệnh này chỉ bật Trino và CloudBeaver, không build lại Airflow.
Tắt giao diện bằng `make query-ui-down`; DBeaver desktop vẫn kết nối Trino ở port `8083`.
Hướng dẫn tạo kết nối và truy vấn mẫu nằm tại
[docs/query_iceberg_with_trino.md](docs/query_iceberg_with_trino.md).

Các endpoint local:

| Service | Địa chỉ |
| --- | --- |
| Airflow | <http://127.0.0.1:8080/> |
| MinIO Console | <http://127.0.0.1:9001/> |
| MinIO S3 API | `127.0.0.1:9000` |
| Polaris REST API | `127.0.0.1:8181` |
| Trino | <http://127.0.0.1:8083/> |
| CloudBeaver (tùy chọn) | <http://127.0.0.1:8978/> |
| PostgreSQL | Chỉ nội bộ Docker tại `postgres:5432` |

## Spark cho Bronze → Silver

Spark không khởi động cùng stack cơ sở:

```bash
make spark-build
make spark-up
make spark-status
make spark-smoke
make spark-down
```

Smoke test gọi spatial SQL của Sedona, chạy normalize, DQ và topology thật, rồi MERGE
`dim_basin`/`basin_edge` vào namespace Iceberg tạm qua Polaris/MinIO trước khi dọn dữ liệu.
Spark là compute engine mặc định cho Bronze → Silver; hai DAG Raw/Bronze vẫn chạy bằng
Python/Airflow. Airflow gọi gateway nội bộ để thực thi `spark-submit`, không tạo Spark driver trong
scheduler. Các thuật toán
hydrology raster và NLP dùng Python job riêng, ghi Parquet staging để Spark DQ/assemble/commit.

Chạy pipeline basin sau khi Bronze đã có HydroBASINS và BasinATLAS L12:

```bash
make spark-up
docker compose exec -T airflow-api-server airflow dags unpause silver_basin_topology
docker compose exec -T airflow-api-server airflow dags trigger silver_basin_topology
```

DAG manual này pin một Bronze snapshot, chọn đúng hai source revision, rồi build/repair/skip theo
build signature. Dataset registry, output snapshots, DQ và lineage được ghi vào Meta trong cùng flow.

`silver_weather_aggregation` đã được thêm dưới dạng DAG manual, mặc định paused. DAG pin snapshot
Bronze weather, source grid và basin L12; Spark/Sedona tính trọng số giao còn thiếu, chuẩn hóa
đơn vị/window, aggregate theo basin, DQ và MERGE. Runtime submit một application trọng số,
rồi lần lượt một application cho mỗi tháng có dữ liệu trong snapshot Bronze. ERA5 đầu tháng
đọc thêm giờ cuối tháng trước để tính sai phân; batch hoàn tất có manifest trong
`staging/silver/silver_weather_aggregation/` để retry bỏ qua. Đã kiểm tra hai tháng trên stack
thật; toàn bộ backfill vẫn cần theo dõi đến khi Meta ghi `succeeded`.

Policy Silver ưu tiên mưa GSMaP hợp lệ theo đúng basin/version/window. Mưa ERA5 chỉ
giữ làm fallback khi GSMaP thiếu hoặc không đạt coverage/chất lượng; giá trị GSMaP
0 mm vẫn hợp lệ. Sau khi publish GSMaP, application dọn các dòng mưa ERA5 dư trong
tháng rồi mới ghi manifest thành công. NOW/Standard và các window lệch 30 phút vẫn
được giữ riêng. Raw/Bronze, runoff và soil moisture không bị xóa bởi policy này.

Kiến trúc và lộ trình chi tiết nằm tại
[docs/spark_bronze_to_silver_architecture.md](docs/spark_bronze_to_silver_architecture.md).

## Cấu trúc code liên quan pipeline DAG

```text
.
├── airflow/dags/
│   ├── static_source_landing.py       # Source → Raw MinIO + Meta
│   ├── static_source_to_bronze.py     # Raw/Meta → Bronze + audit/lineage
│   ├── gsmap_now_ingest.py            # GSMaP NOW scoped Raw → Bronze
│   ├── gsmap_standard_ingest.py       # GSMaP Standard scoped Raw → Bronze
│   ├── era5_land_ingest.py            # ERA5-Land Raw → Bronze
│   ├── ifs_ingest.py                  # IFS/Open-Meteo Raw → Bronze
│   ├── silver_basin_topology.py       # Bronze basin → Silver dimension + graph
│   ├── silver_weather_aggregation.py  # Bronze weather → Silver basin values
│   ├── silver_river_network.py        # HydroRIVERS → Silver river network
│   ├── silver_road_network.py         # OSM way → Silver road graph và overlay basin
│   └── silver_river_crossings.py      # Silver road + river + basin → điểm giao trong AOI
├── config/
│   ├── study_area.yaml                # L12, upstream hops, buffer và CRS
│   ├── sources/*.yaml                 # Adapter, version và policy của nguồn
│   ├── pipelines/static_landing.yaml  # 10 source và selection của Landing
│   ├── pipelines/static_bronze.yaml   # source → parser/table/version
│   ├── pipelines/static_bronze_osm.yaml # Allowlist OSM phục vụ lũ
│   ├── pipelines/weather/*.yaml       # Product, schedule, biến, overlap và chunk
│   ├── pipelines/silver/basin_topology.yaml # Source authority, mapping và version basin
│   ├── pipelines/silver/river_crossings.yaml # CRS, precision, tolerance và River audit legacy
│   ├── spark/local.yaml               # Resource/profile Spark Silver trên máy local
│   ├── quality/*.yaml                 # Policy DQ có version cho Bronze/Silver/Gold
│   └── shared/metadata.yaml           # Registry nguồn/dataset dùng chung
├── src/flashflood_data/
│   ├── pipelines/study_area/          # Dựng 5 AOI L12 trước các DAG
│   ├── pipelines/static_landing/      # Landing flow, runtime và source adapters
│   ├── pipelines/static_bronze/       # Discover, parse, quality và reconcile
│   ├── pipelines/weather_ingest/      # Planner, provider, Raw/Bronze và DAG factory
│   ├── pipelines/silver_weather/       # Spark normalize/weights/aggregate, DQ, runtime và DAG
│   ├── pipelines/silver_road/          # OSM normalize, graph, staging và publish
│   ├── pipelines/silver_crossings/     # Chọn snapshot, spatial join, DQ và publish giao cắt
│   ├── pipelines/quality_migration/    # Audit/apply DQ cho Bronze cũ, không fetch provider
│   ├── pipelines/flood_events/        # Parser/event logic đã tách khỏi static; DAG chưa có
│   ├── pipelines/silver_static_features/ # Kernel DEM/soil/landcover/population cho Silver
│   ├── shared/contracts/              # DTO object/batch dùng giữa các pipeline và storage
│   ├── shared/geospatial/             # Raster/vector/zonal/overlay primitive dùng chung
│   ├── shared/metadata/               # Registry, run, quality, snapshot và lineage
│   ├── shared/quality/                 # Finding, policy, quarantine và publish coordinator
│   ├── shared/spark/                   # Submit, snapshot, staging, DQ, publish và audit Spark
│   ├── pipelines/silver_basin/         # Planner, Spark job, DQ, topology, runtime và DAG basin
│   ├── shared/batching.py             # Batch helper dùng giữa các pipeline
│   └── storage/                       # MinIO, HTTP, Polaris và Iceberg; không chứa rule nguồn
├── infra/docker/spark/                # Image Spark/Sedona/Iceberg cho Silver
├── tools/bootstrap/                   # Init môi trường và prerequisite
├── tools/smoke/                       # Smoke test stack/pipeline
├── tests/                             # Unit, contract và integration tests
├── compose.yaml
└── Makefile
```

Adapter là lớp nối pipeline chung với chi tiết từng nguồn. Ví dụ SoilGrids adapter tạo WCS bbox,
DEM adapter chọn tile CDSE và WorldCover adapter chọn tile lớp phủ. DAG chỉ điều phối dependency,
retry, mapping và pool; logic dữ liệu nằm trong package để test và CLI recovery dùng chung.

Mỗi file trong `airflow/dags/` chỉ là entrypoint mỏng. Đọc code theo package pipeline:

- [Static Landing](src/flashflood_data/pipelines/static_landing/README.md)
- [Static Raw → Bronze](src/flashflood_data/pipelines/static_bronze/README.md)
- [Dynamic weather ingest](src/flashflood_data/pipelines/weather_ingest/README.md)
- [Study area L12](src/flashflood_data/pipelines/study_area/README.md)
- [Silver basin topology và normalize](src/flashflood_data/pipelines/silver_basin/README.md)
- [Silver Weather aggregation](src/flashflood_data/pipelines/silver_weather/README.md)
- [Silver static feature kernels](src/flashflood_data/pipelines/silver_static_features/README.md)
- [Flood events](src/flashflood_data/pipelines/flood_events/README.md)
- [Shared và storage](src/flashflood_data/shared/README.md)
- [Shared Spark foundation](src/flashflood_data/shared/spark/README.md)

Trong mỗi package, đọc `README.md`, rồi đến `airflow.py`, `runtime.py`, file pipeline/service và
parser hoặc adapter. Cấu trúc vertical slice gom flow nghiệp vụ dưới một thư mục pipeline;
`shared` chỉ giữ contract/primitive có ít nhất hai owner, còn `storage` chỉ làm I/O hạ tầng.

Package `flashflood_data.static` và workflow file-first cũ đã bị xóa. AOI thuộc `study_area`,
source adapter thuộc `static_landing`, parser static thuộc `static_bronze`, thuật toán tổng hợp
feature thuộc `silver_static_features`, còn parser sự kiện thuộc `flood_events`. Vì vậy khi tìm
logic của một DAG không cần lần theo một package `static` thứ hai.

Sau khi pull commit refactor này trên máy đang chạy stack, chạy `make lakehouse-up` để build lại
image và recreate các container Airflow với module path mới. Không xóa `dataset/lakehouse/` và
không cần ingest lại Raw/Bronze; DAG ID, task ID, schema, object key và config value không đổi.

## Pipeline tiếp theo

**Ưu tiên sửa dữ liệu 08/11/2026:** đã phát hiện AOI quốc gia không phủ hết AOI
thủy văn Sơn La, làm thiếu HydroRIVERS và một số cell Weather. Implementation
Weather đã có nhưng coverage dữ liệu cần repair; không reset toàn bộ lakehouse.
[Implementation plan AOI/coverage repair](docs/superpowers/plans/2026-11-08-aoi-coverage-repair.vi.md)
quy định audit → sửa AOI/grid → backfill có giới hạn → đối soát Bronze/Silver.
Lệnh audit, tạo immutable repair plan và chạy pilot nằm trong
[runbook AOI/coverage repair](docs/runbooks/aoi_coverage_repair.md). Sửa code hoặc
dựng lại AOI chưa đồng nghĩa dữ liệu lịch sử đã được bổ sung. Không chạy lại toàn
bộ lịch sử hoặc xóa volume để xử lý lỗi này.

Weather repair có auto-next-batch: nhập source/phạm vi một lần, DAG tự nối các run
có giới hạn tới khi những window đã ingest trong phạm vi được sửa xong:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2020-02-01T00:00:00Z \
  --limit 168 --unpause
```

ERA5 dùng `--source era5_land --limit 1`. `--prepare-only` chỉ lưu/audit campaign,
chưa trigger hoặc unpause. Campaign/control nằm trong staging bền vững; pause/off
Docker không làm mất kết quả đã commit. Run failed cần sửa nguyên nhân và retry
task failed; không reset tất cả. Repair không tự lấy timestamp chưa từng ingest,
predecessor ngoài phạm vi, hoặc tính lại Silver. Sau completed, cron bình thường
tiếp tục nếu DAG vẫn unpaused. Chi tiết guard/resume tại runbook trên.

GSMaP có thể xử lý 168 object mỗi run (Standard tương đương 7 ngày), audit theo
batch và lưu con trỏ tiến độ; cuối campaign vẫn đối soát toàn phạm vi. Campaign
cũ đã tạo với `--limit 24` phải giữ limit gốc khi resume; thêm
`--next-batch-limit 168` để tăng những batch chưa được lập plan. Không sửa/xóa
control hoặc plan cũ. Mặc định CLI vẫn là 24 để tương thích lệnh resume cũ.

GSMaP có thêm cơ chế lập danh sách cần sửa một lần: campaign mới chọn
`--repair-strategy worklist-v1`; campaign cursor cũ yêu cầu chuyển tại ranh giới
batch bằng `--migrate-to-worklist`, giữ bounds và limit gốc. Receipt xác nhận
kết quả từng batch; cuối campaign vẫn đối soát đầy đủ. Xem lệnh và điều kiện
rollout trong [runbook](docs/runbooks/aoi_coverage_repair.md).

Thứ tự triển khai dự kiến:

1. Đối chiếu `silver_basin_topology` sau mỗi revision/AOI mới; build lại image Airflow trước khi trigger sau khi đổi code Python.
2. Chạy `bronze_quality_backfill` ở `mode=audit` theo từng bảng, review reject/fatal rồi mới apply.
3. Weather Aggregation đã hoàn tất implementation theo xác nhận người dùng; đối chiếu
   backfill/DQ từng run trước khi dùng làm nguồn Gold, không giao lại implementation.
4. Teammate đang xây Static Feature theo Spark planner/publisher + Python hydrology raster.
5. Xây hai DAG Flood Events (mention → event/basin). River Network và Road Network đã có bundle được audit ở lakehouse local.
6. River Crossings v2 đã publish. Facilities và Population tiếp tục theo plan riêng.
7. Gold, threat B0–B3, Knowledge Graph, routing, API và dashboard sau các input Silver cần thiết.

Kế hoạch cập nhật **08/11/2026**, kèm plan riêng theo từng file cho bốn DAG mới:
[Hoàn thiện Silver](docs/superpowers/plans/2026-11-08-silver-remaining-pipelines.vi.md).
Master plan ghi lại phân rã sáu nhóm domain / bảy DAG kể từ thời điểm lập kế hoạch.

Runbook kiểm tra/reprocess nằm tại
[`docs/runbooks/data_quality_and_quarantine.md`](docs/runbooks/data_quality_and_quarantine.md).

Schema contract hiện tại nằm tại [docs/schema_contract/data.md](docs/schema_contract/data.md).
Tổng quan pipeline và kế hoạch tiếp theo nằm tại
[docs/pipeline_architecture_and_roadmap.md](docs/pipeline_architecture_and_roadmap.md).
Nhật ký nguyên nhân, thay đổi và số đo tối ưu từng DAG nằm tại
[docs/pipeline_performance_optimization_log.md](docs/pipeline_performance_optimization_log.md).
Tổng hợp công việc đã làm từ giai đoạn Silver, kết quả kiểm chứng và phần còn lại:
[docs/silver_layer_progress_summary.md](docs/silver_layer_progress_summary.md).
Quyết định runtime Silver nằm tại
[docs/spark_bronze_to_silver_architecture.md](docs/spark_bronze_to_silver_architecture.md).

## Phát triển và kiểm tra

Chạy các lệnh từ thư mục gốc project. Nếu chưa có môi trường Python host:

```bash
make setup
make lakehouse-python-setup
.venv/bin/python -m pip install -e .
```

`make setup` yêu cầu Python 3.11. Cài editable (`-e .`) giúp test đọc code vừa
merge trong `src/`, tránh dùng bản package cũ. Test host không chạy trong image Airflow.

**Test riêng Bronze/Silver Weather và shared Spark:**

```bash
PYTHONPATH=src .venv/bin/pytest -q \
  tests/unit/pipelines/weather_ingest \
  tests/unit/pipelines/silver_weather \
  tests/unit/shared/spark \
  tests/integration/silver \
  tests/contract/storage/test_silver_weather_schema.py \
  tests/contract/infra/test_dynamic_weather_dags.py \
  tests/contract/infra/test_silver_weather_dag.py \
  tests/contract/infra/test_spark_submit_gateway.py
```

Nhóm test này dùng fixture/mock, không cần bật Docker, không gọi provider và không
ghi vào lakehouse thật. Integration test ở đây kiểm tra orchestration/manifest/audit
qua boundary giả lập; không thay thế việc chạy Spark thật.

**Toàn bộ test và kiểm tra code trước khi push:**

```bash
make test
make lint
docker compose config --quiet
```

`make test` chạy toàn bộ pytest; `make lint` kiểm tra `src` và `tests` bằng Ruff.
Đọc phần summary cuối: `passed` là thành công, `failed` cần xem traceback,
`skipped` là chưa kiểm chứng case đó. Thêm `-x` vào lệnh pytest để dừng ở lỗi đầu
tiên, hoặc `-vv` để xem tên từng test. Số test thay đổi theo commit; dùng kết quả
vừa chạy thay vì số liệu test lịch sử trong tài liệu.

**Regression Spark/Iceberg thật cho Silver Weather:**

Nếu chưa có image Spark local, chạy `make spark-build` trước. Khi máy không bận
DAG/Spark application khác, chạy fixture trên bảng tạm:

```bash
docker compose --profile spark run --rm --no-deps -T \
  --entrypoint /opt/spark/bin/spark-submit spark-submit \
  --driver-memory 512m --master 'local[1]' \
  /opt/spark/jobs/smoke_weather_preference.py
```

Script dùng Spark local và Iceberg tạm, không ghi bảng lakehouse production.
Thành công in `WEATHER_PREFERENCE_SMOKE_OK`; kiểm tra chọn mưa GSMaP/fallback ERA5,
replay và MERGE giới hạn tháng giữ nguyên dữ liệu tháng khác. Đây chưa phải test
end-to-end trên Polaris/MinIO; hướng dẫn chạy DAG thật nằm trong
[README Silver Weather](src/flashflood_data/pipelines/silver_weather/README.md).

Push cả test và script smoke liên quan cùng code/config. Không commit `.env`,
credential cá nhân, volume dưới `dataset/lakehouse/`, log, checkpoint hoặc cache test.

River DEM có thêm method routing opt-in và shared kernel cho Static Feature.
Pilot thật hiện **chưa đạt gate matching toàn component**, nên default vẫn lấy
endpoint và chưa publish lại Silver. Xem [runbook River hydrologic DEM](docs/runbooks/river_hydrologic_dem_pilot.md).
