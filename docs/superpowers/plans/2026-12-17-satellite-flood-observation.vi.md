# Kế hoạch triển khai quan trắc ngập vệ tinh cho Replay và phân tích sau lũ

> Khi triển khai, dùng skill `executing-plans` để thực hiện lần lượt từng task. Các ô chọn đánh dấu kết quả đã kiểm chứng.

**Mục tiêu.** Đưa vùng ngập phát hiện từ radar Sentinel‑1 vào Historical Replay và phân tích sau lũ, truy được cảnh nguồn và độ phủ hợp lệ, đồng thời cung cấp hình học để KG tra cứu công trình và cạnh đường giao vùng phát hiện.

**Kiến trúc.** DAG theo yêu cầu đọc Copernicus Global Flood Monitoring (GFM) qua STAC, đọc theo cửa sổ raster trong AOI, lưu bằng chứng qua Raw → Bronze → Silver. API đọc một bản công bố có snapshot cố định cho lớp quan trắc. Replay ghép lớp này với release đánh giá nguy cơ ở từng slot. KG dùng vùng ngập quan trắc để đối chiếu tác động sau lũ.

**Stack.** Airflow TaskFlow, HTTPX, Rasterio/GDAL, NumPy, Shapely/PyProj, MinIO, Iceberg/Polaris, Trino, FastAPI, React và Neo4j hiện có. MVP thực hiện cắt raster bằng Rasterio và giao hình học theo lô. Web tải lớp quan trắc khi mở Replay hoặc đổi mốc.

**Thiết kế liên quan.** [Dashboard Live và Replay](2026-12-12-dashboard-live-replay.vi.md) · [Gold Impact và KG](2026-12-07-gold-kg-impact-evacuation-routing.vi.md) · [Schema hiện tại](../../schema_contract/data.md) · [Hồ sơ thử đợt 26–28/07/2025](../../calibration/son-la-live-event-review-2025-07-26-28.md#ảnh-radar-để-đối-chiếu-phạm-vi-ngập).

## Kết luận khả thi

| Câu hỏi | Kiểm tra thực tế | Quyết định |
| --- | --- | --- |
| Có nguồn cho Replay và hậu kiểm? | Đã query được STAC GFM và lấy asset công khai, gồm cảnh 05:59 ngày 27/07/2025. Asset dùng lưới 20 m và đọc theo cửa sổ bằng Rasterio. | Dùng GFM v4 làm nguồn MVP. Trigger DAG theo khoảng thời gian của đợt lũ. |
| Có thấy lũ ở ca đã biết? | Ở basin `4121027490`, cảnh ngày 27/07 có 140 pixel được đánh dấu ngập, khoảng 0,056 km². Đây là kết quả đánh dấu của GFM; vị trí phát sinh lũ ở từng bản còn cần đối chiếu. | Đủ dữ liệu để thử đường dẫn từ item đến bản đồ và dùng lớp này làm bằng chứng không gian. Báo cáo số pixel, diện tích và vị trí. |
| Độ phủ hữu dụng ra sao? | Footprint cảnh phủ toàn bộ basin ứng viên. Chỉ 24.196/437.790 pixel, tương đương 5,53%, nằm ngoài mặt nạ loại trừ khi đã áp lớp extent và exclusion. | Độ phủ quỹ đạo và độ phủ phân loại là hai số riêng. Basin ít quan sát vẫn có thể hiển thị cụm được phát hiện, đồng thời có cờ `PARTIAL`. Các vùng bị loại trừ giữ trạng thái chưa biết. |
| Đọc bốn asset có khả thi? | Đọc trực tiếp ảnh trước và sau lũ trên cùng basin. Cảnh trước lũ ngày 15/07 và cảnh 27/07 đều có 24.196 pixel phân loại được, gồm 59 pixel nước tham chiếu. Cảnh trước lũ có 0 pixel ngập, cảnh 27/07 có 140 pixel đánh dấu ngập sau khi lọc nước tham chiếu. Một item liền kề cùng lượt xuất hiện khi query bbox nhưng toàn basin là NoData. Lần đo trên cảnh 27/07 đọc bốn cửa sổ COG trong 5,74 giây. | Đọc theo vùng, kiểm NoData sau khi cắt. Một lần đo ở một basin chứng minh đường dẫn dữ liệu; giữ bài đo theo batch và 179 basin trong gate nghiệm thu. |
| Độ trễ có phù hợp cảnh báo nhanh? | Cảnh trên chụp 05:59 và có `created` lúc 08:36:35 cùng ngày, chênh khoảng 2 giờ 37 phút. Thời gian chờ vệ tinh qua còn phụ thuộc địa điểm. | GFM dùng để kiểm chứng sau lũ. Live lấy luồng thời tiết đã có, với mốc dữ liệu và độ trễ riêng cho từng nguồn. |
| Có tận dụng KG được? | Repo đã ghim `graph_version`, `road_version`, snapshot công trình và quan hệ hạ tầng theo basin. Kết quả GFM cung cấp polygon vùng ngập để lọc tiếp trong nhóm ứng viên. | Tích hợp sau khi lớp map chạy ổn. Đối chiếu giao trực tiếp và công bố bằng chứng quan trắc riêng, giữ thẩm quyền đóng đường ở nguồn báo cáo hiện trường. |

### Nhịp dữ liệu ghi trong catalogue

Mẫu 30 ngày từ 17/11 đến 17/12/2026 UTC. Gom item có giờ chụp cách nhau tối đa 3 phút vào một nhóm. Số nhóm là **lượt ứng viên giao bbox theo catalogue**, độ phủ raster hữu dụng cần đo riêng sau mặt nạ. Độ trễ dưới đây dùng `created - datetime` của STAC.

| Bbox truy vấn | Item có đủ 4 lớp | Nhóm giờ chụp | Khoảng cách dài nhất giữa hai nhóm | Độ trễ trung vị / P95 / cao nhất |
| --- | ---: | ---: | ---: | ---: |
| AOI thủy văn Sơn La | 136/140 | 30 | 1,99 ngày | 5,27 / 48,02 / 48,11 giờ |
| Basin ứng viên `4121027490` | 42/42 | 24 | 2,50 ngày | 4,51 / 21,36 / 48,02 giờ |

Mẫu có item được tạo muộn hơn mức 8 giờ công bố của sản phẩm. Khi tập hợp hồ sơ đợt lũ, rà lại catalogue và asset thiếu sau lần crawl đầu. Số liệu này dùng để mô tả giới hạn về thời gian của nhánh Radar.
[Catalogue GFM](https://catalogue.services.eodc.eu/collections/GFM)

Tài liệu nguồn nêu thời gian tạo bản đồ GFM trong vòng 8 giờ sau khi Sentinel‑1 chụp, với lấy mẫu pixel 20 m. Vùng núi, bóng radar, thảm thực vật dày và các điều kiện trong mặt nạ loại trừ có thể làm giảm khả năng phát hiện. [Copernicus GFM](https://global-flood.emergency.copernicus.eu/technical-information/glofas-gfm/) · [Thông số công bố](https://european-flood.emergency.copernicus.eu/news/19th-efas-annual-meeting) · [Các lớp sản phẩm GFM](https://extwiki.eodc.eu/GFM/PUM/Products).

### Luồng đánh giá nhanh trên Live

Live dùng GSMaP NOW hoặc PDIR‑Now khi cần thay thế, tổng hợp mưa 1/3/6 giờ và chạy policy đánh giá dùng mưa, mưa dư SCS–CN và đầu vào hợp lệ. GFS/IFS là tín hiệu bổ sung cần được kiểm chứng ở mức policy. Hạ tầng đã có luồng thời tiết tạm thời qua Redis và thông báo `provisional.updated`; muốn tính và hiện **mức ưu tiên tạm thời** từ đó cần triển khai và kiểm thử rule chấm điểm riêng. [Worker hiện có](../../../src/flashflood_data/live/grid_worker.py) · [API Live hiện có](../../../src/flashflood_data/serving/live/grid.py).

Mục tiêu phản hồi nhanh đo từ lúc hệ thống nhận dữ liệu đủ để tính đến lúc dashboard hiển thị, tách khỏi độ trễ của nguồn. Dashboard phân biệt giờ hiệu lực của dữ liệu và giờ cập nhật kết quả. Dữ liệu đến muộn cập nhật kết quả kèm mốc công bố mới. Dùng kết quả Replay để kiểm chứng không gian và đánh giá khả năng báo sớm của policy trên các đợt giữ riêng.

## Phạm vi, thời gian và chất lượng

- Ghim `scope_id`, `basin_version` và snapshot `silver.dim_basin`. Query STAC theo bbox của hợp các basin trong phạm vi đang chạy. Cắt raster thực tế bằng polygon phạm vi và ghi checksum của nó. Pilot dùng bộ 179 basin chính thức; phần đường ngoài phạm vi quan trắc hiển thị chưa có bằng chứng.
- Lấy bốn asset `ensemble_flood_extent`, `exclusion_mask`, `reference_water_mask`, `ensemble_likelihood`. Đọc COG theo cửa sổ, giữ geotransform và CRS nguồn. Giữ asset tham chiếu nước theo URI và checksum, lưu lát cắt khi phiên bản hoặc phạm vi thay đổi.
- Giữ `acquired_at` (giờ chụp), `source_created_at` (mốc tạo của STAC), `first_seen_at` (lúc hệ thống ghi nhận item lần đầu), `published_at` (lúc Silver đủ điều kiện đọc). Tất cả lưu UTC. Nếu Replay dùng backfill, mốc `source_created_at` chỉ có hiệu lực trong chế độ mô phỏng theo catalogue, phải gắn nhãn mô phỏng và kiểm chứng rằng đã ghim bản ghi đúng phiên bản nguồn. Item thiếu mốc hoặc nguồn được xử lý lại về sau chỉ hiện ở chế độ hồi cứu có ghi rõ.
- Dùng phép đếm theo tâm pixel trên lưới gốc. Pixel hợp lệ khi có giá trị extent 0/1, mask loại trừ bằng 0, lớp nước tham chiếu có giá trị 0/1. Phần đo ngập mới lấy extent bằng 1 và reference water bằng 0. Tính `valid_coverage_pct` theo diện tích basin quan sát phân loại được, kể cả nước tham chiếu, và giữ riêng `permanent_water_m2` để giải thích. Tính diện tích ngập bằng hình học giao trong CRS chiếu; số pixel và diện tích ghi tách riêng. `likelihood` dùng diễn giải chất lượng cụm; thống kê bỏ NoData và giữ tỷ lệ có giá trị.
- Trạng thái của cảnh trên basin gồm `FLOOD_INDICATION` nếu có cụm GFM, `NO_FLOOD_DETECTED` nếu có đủ vùng phân loại và không có cụm, `INSUFFICIENT_COVERAGE` nếu vùng phân loại chưa đủ, `NO_OBSERVATION` nếu chưa có cảnh phù hợp. Mốc độ phủ ban đầu 80% chỉ để hiển thị trạng thái trong pilot, đưa vào cấu hình và thử độ nhạy. `FLOOD_INDICATION` có thể đi cùng `PARTIAL`; điểm được đánh dấu không đại diện toàn basin. Các cụm nhỏ vẫn hiển thị như tín hiệu; điều kiện ưu tiên tác động sẽ được kiểm chứng bằng đối chiếu độc lập.
- Một bộ quan trắc trên nhiều tile của cùng cảnh được tổng hợp bằng hợp hình học/ô lưới, đếm phần giao một lần. Cảnh riêng trong cùng lượt qua vẫn có acquisition và mốc khả dụng riêng. Nếu dựng hợp nhiều cảnh ở UI phải giữ provenance của từng vùng và tôn trọng cutoff của mỗi cảnh.
- Lớp Replay ghi rõ giờ chụp và độ phủ. Bằng chứng ngập làm căn cứ rà soát ở vị trí giao trực tiếp. Khi đối chiếu các mốc muộn hơn, vẫn gắn kết quả với giờ chụp của cảnh được sử dụng. Quyết định đóng/mở đường dựa trên báo cáo hiện trường đã nạp.

## Dữ liệu sẽ bàn giao

| Đích | Grain và trường chính |
| --- | --- |
| Raw MinIO + Meta hiện có | Một object mỗi `provider_item_id × asset_role × revision × scope`. Lưu phần cắt của COG, JSON item, checksum, `source_created_at`, `first_seen_at` và URI nguồn. Dùng `meta.source_objects`, audit, DQ, lineage hiện có. |
| `bronze.flood_extent_scene` | Một dòng mỗi `scene_id × revision × scope_id`. Giữ item IDs, `asset_refs`, URI MinIO nội bộ, footprint, CRS, version, pixel scale, thời gian và kết quả DQ. `scene_id` định danh cảnh theo STAC; `revision` là fingerprint của assets và provenance. |
| `silver.basin_flood_observation` | Một dòng mỗi `scene_id × revision × basin_id × basin_version` với `valid_coverage_pct`, `flood_area_m2`, `permanent_water_m2`, `flood_geometry_wkb`, `valid_geometry_ref`, trạng thái, `likelihood_summary` và các mốc thời gian. Giữ bản cũ để replay. |
| Meta công bố | Dùng `meta.pipeline_runs` + `meta.table_snapshot_ref`. Chỉ công bố trạng thái thành công/đủ điều kiện khi tất cả dòng và lineage cho batch đã audit. Khóa định danh phát hành `observation_set_id` băm từ revision đầu vào, `scope_id`, snapshot basin và version thuật toán. Các snapshot đã dùng cho Replay được ghim theo quy trình retention. |
| Serving / KG | API đọc snapshot của `observation_set_id`, clip geometry theo bbox, đơn giản hóa bản sao để vẽ. API tác động quan trắc trả danh sách ứng viên giao trực tiếp từ graph và geometry đã ghim. V1 ghi audit kết quả tính/cache khi cần, dùng chung release đánh giá mưa và bộ quan trắc đã pin cho truy vấn. |

## Cấu trúc file

| File | Công việc |
| --- | --- |
| `config/pipelines/flood_observation/gfm.yaml` | URL, AOI, ngưỡng hiển thị độ phủ, giới hạn batch và phiên bản. |
| `src/flashflood_data/pipelines/flood_observation/models.py` | Request, item/asset đã xác thực, status, hàng Bronze/Silver và con trỏ bộ quan trắc. |
| `src/flashflood_data/pipelines/flood_observation/provider.py` | STAC, pagination, parse UTC, asset allowlist, retry 429/5xx, provenance và tải cửa sổ. |
| `src/flashflood_data/pipelines/flood_observation/geometry.py` | Kiểm tra đồng lưới, mặt nạ, vùng ngập, giao basin, thống kê và tính độ phủ. |
| `src/flashflood_data/pipelines/flood_observation/runtime.py` | Điều phối lưu trữ, discovery từ Meta, commit theo batch, DQ, audit và công bố. |
| `src/flashflood_data/pipelines/flood_observation/airflow.py`, `airflow/dags/gfm_flood_observation.py` | Factory và entrypoint DAG. |
| `src/flashflood_data/storage/iceberg_schemas.py`, `src/flashflood_data/storage/iceberg_tables.py` | Khai báo và đăng ký hai bảng theo quy ước Iceberg. |
| `src/flashflood_data/serving/flood_observations.py`, `src/flashflood_data/serving/app.py` | API đọc bộ quan trắc đã audit, gắn router cho Replay và hậu kiểm. |
| `src/flashflood_data/pipelines/gold_flood_replay/runtime.py`, `src/flashflood_data/serving/replay/api.py` | Ghim snapshot/ID quan trắc, chọn đúng mốc khả dụng theo từng slot. |
| `web/dashboard/src/features/basins/FloodObservationLayer.tsx`, `web/dashboard/src/features/basins/MapThemes.tsx`, `web/dashboard/src/features/basins/BasinMap.tsx`, `web/dashboard/src/api/client.ts`, `web/dashboard/src/App.tsx` | Toggle, màu và chú giải, giờ quan trắc, độ phủ, bộ dữ liệu đang hiện và tích hợp theo mốc. |
| `src/flashflood_data/serving/impact/flood_observations.py` | Truy vấn đối tượng giao vùng ngập bằng graph/version đã ghim và geometry. Tận dụng mã đọc release và graph của Impact. |
| `docs/schema_contract/data.md`, `docs/FloodLakeKG_Web_Dashboard_Implementation_Plan_v2 (1).md`, `docs/runbooks/gfm-flood-observation.md` | Contract, thiết kế luồng dashboard và lệnh chạy/sửa lỗi. |

## Task 1. Lấy đúng cảnh và đúng phiên bản

- [ ] Thêm `ObservationRequest(start, end, scope_id)`, `GfmScene(item_id, acquired_at, source_created_at, processing_version, assets)` trong `models.py`. Mốc manual theo `[start, end)` UTC.
- [ ] Implement `search_gfm(client, bounds, start, end) -> list[GfmScene]` trong `provider.py`. Dùng collection `GFM` của `https://catalogue.services.eodc.eu`, theo `next` link/method/body và gom theo ID. Nếu token lặp hoặc trang không tiến, coi kết quả discovery là chưa đầy đủ và thử lại bằng đoạn thời gian nhỏ hơn. Kiểm host được cấu hình cả khi redirect, đọc Range CDN khi asset cho phép, retry có `Retry-After` và số lần hữu hạn.
- [ ] Viết `tests/unit/pipelines/flood_observation/test_provider.py` với hai trang cùng item và một 429 có `Retry-After`. Kiểm tổng cuối chỉ có một item mỗi ID, lỗi khi thiếu lớp bắt buộc, và mốc `source_created_at` có thể thiếu nhưng không dùng để phát lại as-of. Chạy `pytest tests/unit/pipelines/flood_observation/test_provider.py -q`.
- [ ] Gate bằng cách query khoảng sự kiện ngày 26–28/07/2025 và một khoảng gần hiện tại. Xuất item ID, mốc chụp, mốc tạo và bốn asset; xác nhận đầu vào Rasterio cắt được đúng AOI. Lệnh tra catalogue mẫu ở cuối file.

## Task 2. Tạo output địa không gian và chạy pilot

- [ ] Implement `measure_basin(scene, asset_windows, basin_geometry, basin_version, minimum_coverage) -> BasinFloodObservation`. Áp quy tắc trong phần chất lượng. Raster cùng CRS nhưng lệch transform phải báo lỗi đối tượng. NoData hoặc vùng bị loại trừ trở về trạng thái thiếu quan sát.
- [ ] Tạo `tests/unit/pipelines/flood_observation/test_geometry.py` với fixture extent `[1, 1, 0, 255]`, exclusion `[0, 1, 0, 0]`, reference `[0, 0, 1, 0]`. Kỳ vọng 2/4 ô phân loại được, 1 ô ngập, 1 ô nước tham chiếu, trạng thái `FLOOD_INDICATION` + `PARTIAL`. Fixture hai tile giao nhau kiểm một pixel chỉ được đếm một lần. Chạy `pytest tests/unit/pipelines/flood_observation/test_geometry.py -q`.
- [ ] Chạy offline cảnh 27/07 trên đúng basin đã audit và cảnh trước đợt mưa. Ghi flood/valid pixels, vị trí cụm, so overlap gần Mé Bon và Huổi Sài với mức chính xác địa danh. Cảnh trước đợt mưa dùng kiểm sự ổn định của thuật toán, giữ nhãn sự kiện theo bằng chứng độc lập.
- [ ] Pilot đủ phạm vi 179 basin, thêm ít nhất hai đợt độc lập có nhãn vị trí và một tập ngày đối chiếu được xác nhận. Đo tỷ lệ basin đủ phủ, tỷ lệ cảnh có báo sai gần nước thường trực/bóng địa hình, sai lệch vị trí và thời gian so với tin hiện trường. Thời gian phát hiện radar tính từ lúc sản phẩm khả dụng; đo lead time của cảnh báo mưa riêng.

## Task 3. Ghi lakehouse và đưa vào Airflow

- [ ] Đăng ký bảng và config. Tận dụng `storage/object_store.py`, `storage/iceberg_tables.py`, `shared/quality/` và Meta audit. Khóa ingest giữ `item_id`, phiên bản, phạm vi, kích thước/checksum assets. Revision mới từ cùng item thêm hàng lịch sử. Khóa Silver kèm `basin_version` cho phép đổi AOI/basin mà vẫn giữ bản cũ.
- [ ] DAG có `discover_scenes → fetch_crop_and_stage → summarize_basins → commit_and_publish`. Fetch/summarize theo batch và truyền artifact ref. Một writer ở task cuối, tái dùng output đã commit khi retry sau ghi bảng nhưng trước audit. Fatal object-level chặn item và ghi quarantine, các item khác tiếp tục. Các cảnh thiếu vùng quan sát vẫn lưu với status. Ghi mốc hoàn tất sau khi audit và publish thành công.
- [ ] Đặt DAG chạy theo yêu cầu. Trigger `{"start":"2025-07-26T00:00:00Z","end":"2025-07-29T00:00:00Z"}`. Cache bằng chứng discovery theo ID/phiên bản và chỉ đọc payload của item mới, item đổi hoặc item cần sửa lỗi. Chia thành batch tối đa 10 item cho bước fetch và ghi. Run thủ công lặp theo cùng khoảng bổ sung item đến muộn hoặc item chưa tải được. Giữ `created` như mốc tham chiếu nguồn.
- [ ] Trong `tests/unit/pipelines/flood_observation/test_runtime.py`, test ba tình huống cụ thể. Trigger cùng item hai lần cho cùng output ID và số hàng. Crash sau commit trước audit rồi retry cho một bộ công bố duy nhất. Item hỏng ở giữa batch đi quarantine, run tiến tiếp và retry được item đó. Chạy `pytest tests/unit/pipelines/flood_observation -q` và `docker compose exec -T airflow-scheduler airflow dags list-import-errors`.
- [ ] Gate tốc độ ban đầu tại máy local. Đo p50/p95 tách query, fetch, xử lý, commit, API và RSS. Mục tiêu thử nghiệm xử lý và công bố p95 dưới 5 phút/batch có đủ asset. Vượt mục tiêu thì giảm batch và tách staging CPU. Báo mốc thời gian vệ tinh và thời gian pipeline riêng.

## Task 4. Hiển thị Replay và đối chiếu sau lũ

- [ ] API Replay trả `observation_set_id`, snapshot và mốc ảnh trong metadata từng slot. Endpoint `GET /api/v1/flood-observations/{observation_set_id}/map?bbox=…` trả GeoJSON giới hạn viewport. Lưu `ETag` theo snapshot, scope và bbox để dùng lại bản đồ khi quay về slot đã tải.
- [ ] Ghim ID và snapshot qua `gold.flood_replay_run.input_snapshot_refs` và tham chiếu theo slot. Replay hiện tại dùng bước một giờ. Nếu sản phẩm có mốc mô phỏng 08:36, slot đầu tiên thấy radar là 09:00, với nhãn giờ chụp 05:59 và giờ dữ liệu khả dụng 08:36. Diễn giải bằng chứng xuất hiện muộn qua UTC nội bộ và UTC+7 trên UI.
- [ ] Thêm lớp **Dấu hiệu ngập qua radar** trong Replay. Cho xem vùng có quan trắc hợp lệ/loại trừ, chú giải chất lượng, thời gian và nguồn. Người dùng xem được mức ưu tiên từ assessment cùng lúc. Request cũ về trễ bị hủy/bỏ qua theo `scope_id`, snapshot, thời gian Replay và ID. Khi bật đối chiếu hồi cứu, ảnh chụp muộn hiển thị với thời điểm chụp và nhãn xuất hiện sau giờ đang phát lại.
- [ ] Viết `tests/unit/serving/test_flood_observations.py` và `web/dashboard/tests/flood-observations.spec.ts`. Kiểm 08:00 chưa có, 09:00 có trong mô phỏng nói trên, phủ thiếu/mất ảnh hiển thị đúng trạng thái, và đổi slot nhanh chỉ vẽ đúng cảnh đó. Chạy `pytest tests/unit/serving/test_flood_observations.py -q` và `npm --prefix web/dashboard test -- tests/flood-observations.spec.ts`.

## Task 5. Liên kết KG và nghiệm thu phương pháp

- [ ] Lấy tập quan hệ từ Neo4j theo `graph_version`, `road_version`, basin và release đã ghim. Sau đó giao polygon GFM với geometry hạ tầng từ snapshot tương ứng. Trả `observation_set_id`, `acquired_at`, `source_quality`, phần chiều dài cạnh đi qua vùng phát hiện / bằng chứng giao công trình, và ID thực thể KG. Cache theo cặp bộ quan trắc và graph/road snapshot. Hiển thị **Giao vùng radar phát hiện ngập**, đủ để ưu tiên rà soát. Nếu sau pilot cần lưu bền các tác động quan trắc, thực hiện bằng một snapshot riêng có tham chiếu bộ radar.
- [ ] Kiểm fixture gồm hai cạnh cùng basin, một cạnh thực sự giao polygon và một cạnh ngoài polygon; chỉ cạnh giao nhận bằng chứng. Công trình nằm trong mask loại trừ trả trạng thái `INSUFFICIENT_COVERAGE`. Cập nhật ảnh mới không thay đổi quyết định đóng đường đã có. Chạy `pytest tests/unit/serving/test_flood_observations.py tests/unit/pipelines/gold_impact -q`.
- [ ] Gate Replay end-to-end. Backfill một đợt lũ, công bố một cảnh, kiểm cùng snapshot ở API, dashboard và truy vấn KG. Kiểm cảnh đến sau cutoff, nhiều tile, asset thiếu, phiên bản cập nhật và retry sau restart. Ghi p95, tỷ lệ quan sát hữu dụng và số đối tượng giao vào runbook.
- [ ] Đánh giá trên nhiều đợt độc lập có bằng chứng vị trí. So số cảnh bỏ sót, số cảnh cho tín hiệu sai và độ trễ xác nhận. Kết quả pilot 5,53% là cơ sở chọn chế độ lớp quan trắc, sai số áp dụng cho toàn Sơn La vẫn cần đo. Với vùng thiếu quan sát, duy trì trạng thái chưa biết ở KG và dashboard.

## Thứ tự triển khai

`1 → 2 → 3 → 4 → 5`. Task 1–2 cho kết quả offline có thể tự đối chiếu. Task 3–4 đủ để bàn giao MVP cho Replay. Task 5 bổ sung truy vấn tác động sau lũ theo bằng chứng. Ưu tiên phát triển policy thời tiết nhanh cho Live trước nếu mục tiêu trước mắt là rút ngắn thời gian cập nhật mức ưu tiên.

## Lệnh kiểm tra nguồn

```bash
curl -fsSG 'https://catalogue.services.eodc.eu/search' \
  --data-urlencode 'collections=GFM' \
  --data-urlencode 'bbox=103.55,21.04,103.81,21.17' \
  --data-urlencode 'datetime=2025-07-26T22:58:00Z/2025-07-26T23:01:00Z' \
  --data-urlencode 'limit=10' |
  jq '.features[] | {id, datetime: .properties.datetime, created: .properties.created, assets: (.assets | keys)}'
```

Mở từng asset `/vsicurl/<href>` trong Rasterio với
`GDAL_DISABLE_READDIR_ON_OPEN=EMPTY_DIR`. Chuyển polygon basin sang CRS
asset, dùng `geometry_window` để đọc đúng vùng và `geometry_mask` lọc pixel
có tâm trong basin. Đối chiếu [chi tiết mở asset từ STAC](https://orbit.eodc.eu/docs/notebooks/gfm-download/).

Để tái lập mẫu 30 ngày, dùng cùng truy vấn với bbox thủy văn
`103.05833,20.40418,105.10057,22.44999` và bbox basin
`103.55,21.04,103.81,21.17`. Chia các đoạn theo mốc UTC
17/11, 24/11, 01/12, 08/12, 15/12, 17/12/2026, đặt `limit=100`,
gộp theo item ID rồi trừ `created - datetime`. Kiểm cặp trước/sau
ở [item ngày 15/07](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20250714T225921_VV_AS020M_E051N018T3)
và [item ngày 27/07](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20250726T225920_VV_AS020M_E051N018T3).
