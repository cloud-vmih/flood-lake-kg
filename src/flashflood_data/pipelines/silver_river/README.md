# Silver River Network — luồng code và vận hành

DAG `silver_river_network` chuyển HydroRIVERS ở Bronze thành mạng sông có version và
liên kết với basin Sơn La. Airflow lập kế hoạch và chạy ba bước Spark có audit riêng. Spark/Sedona xử lý
geometry, kiểm tra DQ và ghi Iceberg. DAG chạy thủ công, mặc định paused, mỗi lần một run.

## Dữ liệu vào và ra

| Bảng | Vai trò |
| --- | --- |
| `bronze.river_reach_raw` | Các reach gốc của các object HydroRIVERS, có thể gồm nhiều revision. |
| `bronze.raster_coverage` | Header/URI/band/checksum của các tile DEM đã parse; snapshot được pin cùng input khác. |
| `meta.source_objects` | Chọn object `hydrorivers_v10` available mới nhất đã có trong snapshot Bronze. |
| `bronze.osm_feature_raw` (tùy chọn) | Snapshot OSM đã parse để đối chiếu way và tên sông. |
| `silver.dim_basin` | Basin version có audit thành công; dùng các dòng `valid_to IS NULL` của đúng version. |
| `silver.dim_river_reach` | Reach WGS84, provider ID, bậc sông, chiều dài, node đầu/cuối và object nguồn. |
| `silver.river_reach_edge` | Mỗi reach một quan hệ hạ lưu hoặc sink/đầu ra ngoài tập nguồn. |
| `silver.river_basin` | Reach giao basin nào, chiều dài phần giao và tỷ lệ so với toàn reach. |

**Phạm vi:** HydroRIVERS Raw/Bronze dùng AOI Việt Nam thủy văn. Khi lên Silver,
pipeline chỉ ghi reach có phần chiều dài dương bên trong các basin của AOI thủy
văn Sơn La đang được chọn. Reach chỉ chạm biên bị loại. Mỗi reach giữ geometry
gốc để tính chiều dài, kiểm tra topology và lấy mẫu DEM. Chiều dài riêng trong
basin nằm ở `river_basin.length_inside_km`. Nếu downstream nằm ngoài phạm vi,
edge giữ downstream rỗng và cảnh báo. Khi truy vấn dữ liệu hiện hành, lọc theo
`river_version` của build Sơn La vì các bản cũ có thể vẫn nằm trong bảng.

## Đọc từng file theo thứ tự

| Thứ tự | File | Nhiệm vụ và nơi sử dụng |
| --- | --- | --- |
| 1 | `config/pipelines/silver/river_network.yaml` | Chốt source, bảng, mapping field và phiên bản thuật toán; `config.py` đọc. |
| 2 | `config.py`, `models.py` | Validate cấu hình, mô tả reach/edge/quan hệ và báo cáo graph; runtime và các transform dùng. |
| 3 | `airflow/dags/silver_river_network.py` → `airflow.py` | Entrypoint nạp DAG; task `plan_river_network` gọi runtime lập plan. |
| 4 | `pipeline.py` | Hàm thuần chọn revision, chọn basin có audit và tạo build signature; định nghĩa `RiverBuildPlan` để truyền XCom. |
| 5 | `runtime.py` → `plan_dag()` | Pin Bronze reach, basin và Meta. Pin thêm OSM và raster coverage nếu có. Mỗi stage đối chiếu lịch sử riêng để build, repair hoặc skip. |
| 6 | `runtime.py` → `execute()`, `execute_enrichment()` | Chọn snapshot của core cho enrichment, mở audit riêng, submit Spark hoặc dùng lại manifest đã publish thành công. |
| 7 | `spark_job.py` → `run()` | Điểm vào Spark application, kiểm tra request/config hash rồi điều phối reader, transform, DQ, publish, manifest. |
| 8 | `reader.py` | Đọc đúng source object và basin version từ các snapshot đã pin; kiểm tra source, basin key, geometry và overlap basin. |
| 9 | `normalize.py` | Parse JSON nguồn, chuẩn hóa ID và geometry sang WGS84; tính chiều dài bằng Sedona trong EPSG:32648. |
| 10 | `quality.py` + `config/quality/silver_river_network.yaml` | Tách row reject, fatal và warning qua DQ chung; giữ reject ngay cả khi graph không đủ điều kiện publish. |
| 11 | `topology.py` | Dùng `NEXT_DOWN` để nối mạng; chỉ thu thập ID/downstream, kiểm tra cycle bằng Kahn O(V+E). Không thu thập geometry về driver. |
| 12 | `basin_overlay.py` | Sedona spatial join/giao geometry và đo chiều dài trong CRS mét; tạo `within`, `intersects`, `touches`. |
| 13 | `shared/spark/publish.py` | Một writer mỗi bảng. Reach chỉ cho làm mới tên và OSM way ID, quan hệ basin ghi theo khóa bất biến. Edge chỉ cập nhật các trường thủy lực và QA tổng hợp nếu topology giống bản đã lưu. Không commit lại khi dữ liệu giống hệt. |
| 14 | `shared/spark/manifest.py`, `shared/spark/audit.py` | Lưu manifest MinIO và hoàn tất DQ, snapshot refs, lineage, trạng thái run sau publication. |

```mermaid
flowchart TD
  A[plan_river_network] --> B[build_river_network]
  B --> C[enrich_river_osm]
  B --> D[refresh_river_hydraulics]
  B --> E[Reach, edge và liên kết basin]
  C --> F[Tên sông và OSM way ID]
  D --> G[Chênh cao, slope và QA thủy lực]
```

Ba task ghi dùng pool `silver_writer`. Hai task enrichment là nhánh độc lập sau core.
Khi một nhánh lỗi, có thể clear riêng task đó trong cùng DAG run để dùng lại snapshot
đã pin. Khi có dữ liệu mới, trigger DAG run mới để lập plan. Nếu chỉ đổi OSM,
core và thủy lực bỏ qua theo chữ ký build. Nếu chỉ đổi DEM, core và OSM bỏ qua.
Mỗi lần ghi Spark có manifest, snapshot refs và audit theo stage.

## Quy tắc nghiệp vụ

- `river_reach_id = hydrorivers_v10:<HYRIV_ID chuẩn hóa>`. ID gốc được giữ ở `hydrorivers_id`;
  `river_version` tách riêng và tham gia khóa của mọi bảng. Không dùng row number làm ID.
- `NEXT_DOWN` của provider là nguồn hướng chính. `0` là terminal. ID dương không thuộc object
  đã chọn là liên kết ngoài phạm vi, lưu downstream null và warning. ID trỏ tới reach bị reject
  là fatal để tránh biến thiếu dữ liệu thành sink hợp lệ.
- V1 **không tự suy luận liên kết bằng khoảng cách endpoint**. `snap_tolerance_m` được giữ trong
  config cho phiên bản fallback tương lai; node ID hiện là hash endpoint chính xác, không phải
  bằng chứng đã snap các tọa độ gần nhau.
- Chiều dài lấy từ geometry đầy đủ qua Sedona, không dùng trường `LENGTH_KM` làm kết quả chính.
  `length_inside_km` đo phần giao; `intersection_ratio = length_inside_km / length_km`.
- `touches` có chiều dài 0, vẫn giữ để QA và có warning. Không có quan hệ nào với basin được
  chọn là fatal `river_basin_nonempty`, trước mọi business commit.
- `osm.py` đối chiếu geometry HydroRIVERS với các OSM way `waterway=river|stream` từ
  đúng một object OSM đã parse và còn available. Các snapshot đầu vào nằm trong
  lineage, còn ID object OSM được ghi trong manifest.
- Đối chiếu theo chiều dài reach phủ bởi hành lang quanh way, tối đa 100 m và giảm
  với reach ngắn. Bỏ ứng viên phủ dưới 20%. Chỉ điền OSM ID nếu còn một way và nó phủ
  ít nhất 60%. Điền tên nếu các way có tên thống nhất, bỏ qua khác biệt hoa/thường,
  và phần hợp hình học của chúng phủ ít nhất 60%. Reach chia thành nhiều OSM way có
  thể có tên và để trống ID. Thiếu snapshot hoặc tên mâu thuẫn có thể cho kết quả null;
  nếu cấu hình có tên nguồn HydroRIVERS thì dùng tên đó làm fallback.
- Pipeline này không tính longest flow path, Tc hoặc Kb thay Static Feature.

## DQ, revision và chạy lại

- Missing identity, geometry rỗng/không phải line: reject từng dòng vào
  `quarantine.rejected_rows`; các dòng hợp lệ tiếp tục.
- Trùng khóa reach hợp lệ, cycle, internal target bị mất, chiều dài không dương, ratio sai:
  fatal, không publish cả bundle network. Reject độc lập vẫn được lưu khi có fatal.
- WKB corrupt hoặc CRS không giải mã được: source build thất bại trước publication, cần sửa
  dữ liệu nguồn. Không cố thay geometry lỗi bằng một geometry giả hoặc giá trị 0.
- Revision nguồn được xếp theo `retrieved_at`, sau đó `first_seen_at` khi cùng file provider;
  do subset AOI repair giữ nguyên thời gian tải file gốc. Không dùng hash object để quyết định
  bản mới. Hai object có cả hai timestamp bằng nhau bị chặn vì không đủ bằng chứng thứ tự.
- Cùng input snapshots + object/basin version + config/policy/algorithm: sau audit thành công,
  chạy lại trả `skip`. Build failed không đủ điều kiện skip dù đã có output vật lý.
- Spark publish xong nhưng Meta audit bị ngắt: retry dùng lại manifest có identity đúng và các
  snapshot còn đọc được; hoàn tất audit, không submit tính toán lại. Manifest có snapshot đã
  mất được coi là cache miss và chạy lại Spark idempotent.
- Iceberg không có transaction atomic xuyên ba bảng. Nếu commit giữa chừng thất bại, retry
  insert-only theo version keys; downstream chỉ dùng bundle có Meta success và đủ output refs.
  Không chọn version bằng cách sort hash. Đầu vào/config đổi sẽ có version mới; lịch sử cũ vẫn giữ.
- DQ/quarantine dùng framework chung; shape logic của River và policy của River nằm trong package
  này. Mỗi task writer dùng pool `silver_writer` hiện có.

## Cao độ và channel slope từ DEM (bổ sung 15/11/2026)

`dem.py` chọn một revision đã parse/available cho mỗi asset tile Copernicus, đối chiếu URI và
checksum với Raw metadata. `pipeline.py`/`runtime.py` pin thêm `bronze.raster_coverage`, đưa
`dem_object_ids` vào plan, build signature, request và lineage. Spark kiểm tra lại đúng selection
trên snapshot đã pin. Đổi DEM hoặc phiên bản lấy mẫu tạo network version mới; không ghi đè
bản lịch sử. Raw `.DEM` hiện có là ZIP chứa TIFF; kernel nhận diện archive và đọc đúng member, không yêu cầu tải lại từ provider.

Spark/Sedona lấy endpoint theo thứ tự geometry provider; Rasterio đọc pixel tương ứng ở native
CRS của tile, theo partition. Không mosaic hoặc nạp toàn raster vào RAM. GeoTIFF trực tiếp đọc range/window; ZIP được tải từ MinIO theo chunk 1 MiB, kiểm tra SHA-256 rồi giải nén đúng một `_DEM.tif` vào scratch của executor. Archive/TIFF giới hạn 1 GiB mỗi file và xóa khi partition kết thúc. Reader được reuse trong từng
partition, GDAL cache giới hạn 32 MiB và không list thư mục Raw. Kernel dùng credential trong
environment executor; không ghi credential vào plan/XCom/manifest. Worker cần source mount và
image có Rasterio như cấu hình Compose mới.

```text
elevation_drop_m = z_upstream - z_downstream
channel_slope_m_m = elevation_drop_m / (length_km * 1000)
```

Hai field mô tả **chính reach thượng nguồn của edge**, dùng full reach length. Không lấy chênh cao
giữa centroid của hai reach hoặc dùng mean terrain slope của basin. Đây là ước lượng endpoint
trên DEM bề mặt, không phải profile lòng sông đã hiệu chỉnh thủy văn.

- `sampled`: cả hai đầu có mẫu hợp lệ, drop không âm; lưu hai giá trị. Cao độ 0 và slope 0 hợp lệ.
- `outside_coverage`, `nodata`, `negative_drop`, `ambiguous_overlap`, `unsupported_geometry`:
  lưu cả hai metric null, `quality_status=warning`. Không abs, clamp, tự đảo chiều hay điền 0.
- Các tile khác nhau có thể cung cấp hai endpoint. Nếu overlap có giá trị khác nhau thì warning;
  không tự chọn tile theo thứ tự. Multipart chỉ lấy mẫu khi nối thành một line và hai đầu thực
  sự là đầu/cuối chuỗi; multipart rời rạc không được coi là một đường liền.
- `river_dem_metrics_consistent` là fatal nếu giá trị đã gắn không hữu hạn/âm/sai công thức;
  `river_dem_samples_available` là warning. Lỗi mạng, file hỏng, band/CRS thiếu vẫn làm job fail;
  không chuyển lỗi hạ tầng thành nodata. Reason counts nằm trong `dem_summary` của manifest;
  nguồn có thể truy qua `dem_object_ids`, input snapshot refs và lineage.
- Nguồn DEM hiện theo Sơn La và vùng lân cận; nhiều reach toàn Việt Nam vẫn ngoài coverage.

Sedona **1.9.1** dùng `ST_GeometryN` bắt đầu từ 0. Normalization đã sửa first/last component
và tăng `transform_version` lên `river-normalize-v2`; xem
[tài liệu đúng phiên bản](https://sedona.apache.org/1.9.1/api/sql/Geometry-Accessors/ST_GeometryN/).

## Kiểm thử và chạy DAG

Host cần dev dependencies và lakehouse runtime:

```bash
python -m pip install -e '.[dev]' -r requirements/lakehouse.txt
python -m pytest tests/unit/pipelines/silver_river \
  tests/integration/silver/test_river_pipeline.py \
  tests/contract/storage/test_silver_river_schemas.py -q
```

Fixture Spark dùng bảng Iceberg tạm trên filesystem container, không ghi production:

```bash
docker compose --profile spark run --no-deps --rm spark-submit \
  --master 'local[1]' --driver-memory 768m /opt/spark/jobs/smoke_silver_river.py
```

Code Airflow nằm trong image, còn Spark đọc source/config mount. Sau khi **các task đang chạy
đã hoàn tất**, cập nhật image và container rồi bật Spark:

```bash
make lakehouse-airflow-build
make lakehouse-up
make spark-build
make spark-up
# Chỉ recreate khi các Spark application/repair task đang chạy đã hoàn tất.
docker compose --profile spark up -d --no-deps --force-recreate spark-worker spark-submit-gateway

docker compose exec airflow-scheduler airflow dags unpause silver_river_network
docker compose exec airflow-scheduler airflow dags trigger silver_river_network
```

Không dùng `compose down -v` để cập nhật code. Lần triển khai code này không tự trigger production
River, không restart các task repair đang chạy. Kiểm tra kết quả bằng cả ba bảng và
`meta.pipeline_runs`, `meta.table_snapshot_ref`, `meta.quality_results`, `meta.lineage_edges`.

## Kết quả kiểm chứng 15/11/2026

- Fixture Sedona + ba bảng Hadoop Iceberg tạm: publish/replay thành công, mỗi bảng một snapshot.
- Preview **chỉ đọc** các snapshot production đã pin: 43.512 reach hợp lệ, 0 reject, 43.512 edge,
  2.208 quan hệ với 179 basin; không fatal. Đây chưa phải số dòng đã publish vào ba bảng Silver.
- Audit chi tiết: `dataset/qa/silver_river_readonly_preview_20261115.json` (artifact local, không
  yêu cầu teammate tải để chạy pipeline).

Fixture DEM riêng (chạy sau khi build Spark image mới):

```bash
docker compose --profile spark run --no-deps --rm spark-submit \
  --master 'local[1]' --driver-memory 768m /opt/spark/jobs/smoke_river_dem.py
```

### Kiểm chứng phần DEM

Preview chỉ đọc trên MinIO ngày15/11:43.512reach, trong đó **7.460sampled**, **1.215negative_drop**,
**34.837outside_coverage**, không fatal. Đây là coverage thực tế của các tile hiện có, không phải
cam kết mọi reach toàn Việt Nam có DEM. Kết quả chưa được publish vào Silver production.
Artifact:`dataset/qa/silver_river_dem_readonly_preview_20261115.json`.

Metadata timestamp từ Spark được thu dưới dạng epoch microsecond rồi chuyển UTC rõ ràng, tránh
naive datetime và sai timezone của process. Selector chặn thiếu/sai URI/SHA-256/property trước
khi dùng tile, kể cả khi mọi reach đều ở ngoài coverage. Smoke bao gồm đường metadata này.

Hai image đã build. Khi cập nhật container, hãy **trigger run mới** để lập plan4snapshot/DEMIDs;
plan cũ3snapshot hoặc config hash trước bản này không còn tương thích. Không cần migrate schema
hoặc tải lại Raw/Bronze. Trường hợp Raw file thực sự hỏng/lỗi mạng vẫn fail và cần sửa nguồn.

## Hydrologic routing opt-in — 17/11/2026

Code đã có `dem_d8_topology_snap_v1`, canonical config vẫn mặc định
`endpoint_pixel`. Shared kernel nằm ở `shared/geospatial/hydrology.py`,
matching ở `hydraulics.py`, adapter Spark ở `hydraulic_job.py`.
Bước chuẩn bị/matching chạy một native Spark worker, không chạy trong scheduler.

Method mới đo physical drop trên DEM gốc, dùng path length D8 làm mẫu số; không
đảo geometry hoặc lấy abs. Node hợp lưu snap một lần; path không chứng minh được
thì null/warning. Metadata và policy vào config hash/build signature, routing
artifact có checksum/lock/cache; source geometry và matching signature được ghi
trong diagnostics để Static Feature không dùng nhầm bản cũ.

Năm nullable fields mới được thêm cuối bảng edge, migration chỉ thêm cột và giữ
dữ liệu cũ. DQ method-aware dùng đúng path length; policy River nâng v2.
`publish_enabled=false` giữ diagnostics nhưng chặn business commit. Artifact
trên shared checkpoint là processing evidence; chưa tạo bảng Silver raster mới.

Pilot hai tile và 14 reach đã thử ghép toàn mạng. Hai phép ghép tìm được đều
không có reach nào vượt qua kiểm tra slope. Cấu hình chính dùng endpoint sampling
qua DQ và giữ kết quả D8 ở luồng thử nghiệm.
Xem [runbook pilot](../../../../docs/runbooks/river_hydrologic_dem_pilot.md) và
`dataset/qa/river_hydrology_pilot_20261117.json` để biết các gate còn mở.


## Hoàn thiện River Silver khi thiếu kết quả thủy lực

- Topology lấy hướng từ `NEXT_DOWN`, spatial overlay dùng geometry reach và basin.
  Thiết kế runoff routing dùng `Tc` và `Kb` ở cấp basin.
- Core ghi mạng và quan hệ basin trước. Nếu raster coverage chưa có snapshot,
  nhánh thủy lực bỏ qua. Nếu snapshot có nhưng không có tile hợp lệ, Hai cột chênh cao và slope giữ `null`,
  với `hydraulic_reason_code = no_dem_tiles`. Tile đã chọn nhưng có metadata sai,
  lỗi đọc hoặc hỏng dữ liệu vẫn cần xử lý lỗi nguồn.
- `river_version` được tính từ object HydroRIVERS, cấu hình chuẩn hóa reach và basin version.
  Mỗi stage chỉ đổi chữ ký khi dữ liệu nó dùng hoặc cấu hình đổi.
  Snapshot DEM được dùng cho thủy lực, snapshot OSM được dùng cho bản đồ. Bộ ghi edge cập nhật các cột thủy lực và QA theo cùng khóa,
  đồng thời từ chối thay đổi downstream hoặc chiều dài của khóa đã có.
- Các version từ bản thử cũ dùng chữ ký build làm ID sẽ nằm riêng nếu từng được
  ghi vào catalog. Lần build mới tạo version dựa trên nguồn trước khi các lần cập
  nhật thủy lực tiếp theo có thể dùng chung khóa.
