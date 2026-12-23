# Kế hoạch kiểm tra toàn bộ pipeline FloodLakeKG

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Mục tiêu** — Chứng minh dữ liệu của mỗi pipeline đúng nội dung, đủ phạm vi, đúng thời điểm và có thể khôi phục sau lỗi. Truy ngược được một giá trị trên dashboard đến đúng dữ liệu nguồn, kể cả khi bản tin đến trễ hoặc được hiệu chỉnh.

**Kiến trúc** — Đối soát theo hai đường đi của dữ liệu. Đường lưu bền đi từ Raw qua Bronze tới Silver, rồi tách nhánh tính Gold Assessment và đồng bộ KG. Gold Impact dùng cả hai kết quả để công bố release cho API. Đường cập nhật nhanh dùng Kafka, worker hoặc Spark Structured Streaming, Redis và SSE. Hai đường phải đối chiếu được ở cùng phiên bản đầu vào.

**Công nghệ** — Airflow, MinIO, Polaris/Iceberg, Trino, Spark/Sedona, Neo4j, Kafka, Redis, FastAPI, Playwright và pytest.

**Căn cứ** — [Schema](../../schema_contract/data.md) · [DQ từng nguồn](../../data_quality_by_source.vi.md) · [Live grid](../../runbooks/live_grid_weather.md) · [Tomorrow.io](../../adaptive_streaming_status.vi.md) · [Replay](../../runbooks/historical-replay.md) · [Nhật ký hiệu năng](../../pipeline_performance_optimization_log.md).

## Phạm vi và nguyên tắc

**Cập nhật ngày 21/12/2026.** Phạm vi gồm **39 file DAG** trong `airflow/dags/`, các tiến trình Kafka/Spark/Redis ngoài Airflow, job hiệu chỉnh offline và đường đọc của dashboard. Số file là mốc kiểm kê repo. Xác nhận số DAG và lịch thực tế trong Airflow trước khi chạy kiểm tra. Mỗi DAG và tiến trình có một dòng trong hồ sơ nghiệm thu.

- Đọc hiện trạng trước. Các phép ghi, ngắt tiến trình, phát lại Kafka và mô phỏng lỗi dùng stack thử riêng với catalog, bucket, Neo4j, checkpoint, Redis, topic, consumer group và thư mục state tách biệt. Kiểm tra cả đường dẫn bind mount. Chỉ đổi tên Compose project chưa đủ để cô lập dữ liệu.
- Không reset volume, xóa snapshot, xóa hàng đợi hoặc chạy lại toàn lịch sử để kiểm tra. Dùng dữ liệu mẫu cố định, không gọi lặp API trả phí. Không thay đổi job backfill đang chạy.
- Lưu UTC, biểu diễn khoảng `[start, end)`, ghi rõ giờ Việt Nam khi đối chiếu mùa và UI. Phân biệt giờ quan trắc, giờ chạy mô hình, giờ hiệu lực, lúc nguồn khả dụng, lúc hệ thống nhận và lúc công bố. Không dùng giờ Airflow bắt đầu làm giờ mưa.
- Phân biệt **đủ dòng**, **đủ giá trị hợp lệ**, **đủ điều kiện đưa vào mô hình**. Không tự điền 0 cho ô thiếu. Số basin kỳ vọng lấy từ phiên bản và phạm vi đã ghim. Con số 179 chỉ dùng đối chiếu với bộ Sơn La hiện có.
- Chấm từng ca bằng `PASS`, `FAIL`, `BLOCKED` hoặc `NOT_APPLICABLE` kèm lý do và bằng chứng. Ca chưa chạy giữ `PENDING`. Test bị skip do thiếu Spark, dữ liệu, ngưỡng hay Neo4j là `BLOCKED` nếu điều kiện đó thuộc phạm vi. Trạng thái task và kết quả đối soát dữ liệu ghi riêng.
- Bàn giao riêng bốn chế độ **Live tạm qua Redis**, **Live Gold**, **Historical Replay** và **Mô phỏng**. Dùng bộ ngưỡng được công bố đúng nguồn, mùa và cửa sổ để nghiệm thu Live Gold. Khi ngoài mùa, có thể kiểm gate từ chối công bố, phát lại dữ liệu đúng mùa hoặc dùng phiên mô phỏng cô lập.

### Kết quả đã có để lấy mốc so sánh

| Phần | Bằng chứng từ lần rà soát trước | Việc còn phải nghiệm thu |
|---|---|---|
| Bộ test và môi trường | Python 2.150 pass, 42 skip. Playwright 42 pass, 2 skip. Lint, Spark/Sedona → Iceberg trên bảng tạm và API capabilities mô phỏng đã đạt. | Phân loại các ca skip theo môi trường. Chạy thử với dữ liệu đã công bố, lịch Airflow và stack sạch theo phạm vi. |
| Weather và Meta | Đã sửa retry xung đột `meta.pipeline_runs`. Đối soát 7 lượt, chốt 4 `succeeded` và 3 `failed`. Còn 8 lượt `running` tại mốc đối soát. [Runbook đối soát](../../runbooks/iceberg_weather_maintenance.md#đối-soát-lượt-weather-còn-running). | Chụp lại danh sách 8 lượt hoặc trạng thái mới. Với mỗi lượt, nối Airflow → snapshot → DQ/lineage → pending/receipt. Chỉ sửa trạng thái khi đủ bằng chứng. |
| Live PDIR | Phát lại 26–28/07/2025, 72 mốc × 179 lưu vực. Đã thử bản tin trùng, đến muộn và chuẩn bị bộ Gold. Có 6.491 cặp lưu vực và giờ chưa được phân mức vì thiếu giá trị hoặc ngưỡng mưa dư. [Bằng chứng và giới hạn](../../runbooks/live_grid_weather.md#kiểm-thử-đợt-2628072025). | Đo độ trễ từng chặng và đối soát cả đường archive. Nghiệm thu công bố tự động đến dashboard bằng dữ liệu Live mới trong mùa tháng 6–9 theo giờ Việt Nam. |

Hai báo cáo cục bộ nằm ở `dataset/lakehouse/staging/weather-audit-reconciliation-2026-12-21/report.json` và `dataset/lakehouse/staging/live-final-acceptance-2026-12-21/report.json`. Có thể dùng kết quả trên làm baseline khi thư mục staging còn lưu. Mỗi đợt ghi lại commit, cấu hình và các snapshot của lần chạy mới.

### Checklist các thay đổi đã sửa

- [x] Đợt 23/12 · Lưu [báo cáo nghiệm thu](../../../dataset/qa/pipeline_review/20261223-acceptance/report.md), kèm kết quả từng ca, log và truy vấn có thể chạy lại. Thư mục bằng chứng nằm trên máy đã chạy, trong `dataset/qa/pipeline_review/`.
- [x] Sửa ERA5 mất mưa và runoff tại 00 UTC khi đổi sang file ngày. Kiểm lại bằng Spark với dữ liệu Bronze thật. Việc sửa các tháng đã công bố được theo dõi riêng.
- [x] Tính lại ERA5 tháng 10–11/2026 và kiểm 159 tổ hợp ngày–biến từng toàn null tại 00 UTC. Cả 159 đã có giá trị và 157 đủ toàn bộ 179 lưu vực. Hai tổ hợp còn lại có chênh âm vượt dung sai ở một số ô, DQ giữ null.
- [x] Kiểm checksum, parse lại đúng Raw ngày 06/12 và tính bù cửa sổ phụ thuộc 00 UTC ngày 07/12. Cả ba biến tích lũy có giá trị trên 179 lưu vực ở hai mốc 00 UTC ngày 06 và 07/12.
- [x] Tính bù 15 tổ hợp ngày–biến lúc 00 UTC từ 01–05/12 theo đúng Bronze đã ghim. Trong 7 ngày đầu tháng 12, 6 ngày đủ giá trị cho cả ba biến trên 179 lưu vực. Runoff bề mặt ngày 02/12 có 129 lưu vực có giá trị.
- [x] Sửa Grid giữ nguyên thời điểm khả dụng khi tạo lại receipt, nhận revision GSMaP khi listing bổ sung mã và cách ly receipt sai lưới hoặc AOI trước ACK. Dùng Kafka, Redis và Iceberg cô lập để xác minh.
- [x] Sửa tải danh sách điểm định tuyến trên release. API đọc cạnh dùng để ghim điểm theo snapshot của release. Việc dựng đồ thị toàn mạng chuyển sang lúc người dùng yêu cầu tìm tuyến.
- [x] Bổ sung retry có giãn cách và đọc lại snapshot khi `meta.pipeline_runs` gặp xung đột Iceberg. Ca B01 xác nhận chạy lại sau khi hết retry giữ đúng một commit Silver và một receipt.
- [x] Sửa bộ test Python và lệnh `make simulation-up`. API mô phỏng có healthcheck và lệnh bật chờ API phản hồi trên cổng nội bộ. [Runbook mô phỏng](../../runbooks/live_simulation.vi.md).
- [x] Lưu bản tin Kafka Grid sai định dạng vào `weather.grid.rejected.v1` trước khi xác nhận offset. Đã kiểm cách ly, chạy tiếp và giữ offset nếu ghi cách ly thất bại. [Runbook Live Grid](../../runbooks/live_grid_weather.md#kiểm-tra).
- [x] Mở rộng cách ly cho receipt Grid bị hỏng hoặc không khớp bản tin. Lỗi đọc kho giữ offset để retry. Offset ngoài khoảng Kafka còn giữ dừng rõ lỗi và không tự nhảy qua khoảng bị mất.
- [x] Bổ sung retry có giãn cách cho `meta.lineage_edges` sau khi đối chiếu log ERA5 Bronze. Đã thử bốn xung đột liên tiếp và chạy lại cùng cạnh lineage mà không sinh bản ghi trùng.
- [ ] Tạo topic cách ly trên stack vận hành và nạp lại Grid worker, archive khi được bật lịch. Đợt này đã chạy ca trên stack thử.

Kết quả đợt triển khai lưu cục bộ tại `dataset/qa/pipeline_review/20261221T061851Z/`. `report.md` tổng hợp kết quả, `cases.csv` ghi từng ca và `inventory.csv` ghi 39 DAG. Tick dưới đây áp dụng đúng phạm vi đã kiểm. Mục chưa kiểm hết được giữ mở và ghi rõ phần đã có bằng chứng.

Kết quả hai nhóm P0 ngày 22/12/2026 lưu ở `dataset/qa/pipeline_review/20261221T172048Z-p0/report.md`. Thư mục có ca kiểm Kafka thật, log `DAG.test()` cho hai DAG Gold và bằng chứng audit đã đối chiếu.

Đợt kiểm bổ sung cho static lưu ở `dataset/qa/pipeline_review/20261221T174250Z-static/report.md`. Có bằng chứng smoke Raw/Bronze/DQ và truy vấn chỉ đọc trên các bảng static đã công bố.

Đợt nghiệm thu bổ sung ngày 23/12/2026 lưu ở `dataset/qa/pipeline_review/20261223-p0-close/`. Các ca ghi Static và Gold dùng kho thử riêng. Đối soát audit Weather dùng đúng XCom, receipt và snapshot của kho hiện tại.

## Thứ tự thực hiện

| Đợt | Công việc | Điều kiện chuyển bước |
|---|---|---|
| 1 · P0 | Mục 1–2. Kiểm kê chỉ đọc, so 39 DAG và phụ thuộc, chụp baseline, chốt stack thử và dữ liệu mẫu | Danh sách DAG và dịch vụ đã đối soát, có hồ sơ nguồn, lịch, pool, khóa và snapshot đầu vào |
| 2 · P0 | Mục 3–4. Kiểm theo thứ tự Raw/Meta → Bronze/DQ → Silver, ưu tiên Weather incremental và tái hiện lỗi chốt audit | Chạy lại và recovery giữ đúng dữ liệu, khác biệt được giải thích theo revision, thời gian và AOI |
| 3 · P0 | Mục 5–6. Weather streaming, Gold/KG/Impact, Replay và dashboard; dùng mẫu archive trong mùa trước | Có bằng chứng theo ID xuyên hai nhánh và theo release. Live Gold ngoài mùa giữ trạng thái chờ nghiệm thu đúng mùa |
| 4 · P1 | Mục 7–8. Đo riêng khi rảnh và khi backfill, diễn tập incident và kiểm tra nơi nhận cảnh báo | Có baseline, số đo sau sửa, thời gian phục hồi và kết quả đối soát backlog |
| 5 · P0 | Mục 9. Nghiệm thu từng chế độ rồi bật lịch từng nhóm trên môi trường đích | Mỗi lượt bật có tiêu chí giữ lịch, điều kiện hoàn tác và người theo dõi |

**Ca chạy đầu tiên sau khi chụp baseline** — Dùng fixture một basin có đủ trọng số để kiểm GSMaP NOW. Phát cửa sổ kết thúc 12:30 trước 12:00 UTC, phát lặp cửa sổ 12:00 rồi phát revision mới của nó. So Redis/latest, hai cửa sổ Bronze/Silver và biên nhận sau khi xử lý hết hàng đợi. Dùng ca PDIR riêng với tập basin đầy đủ và ngưỡng đúng mùa để kiểm lập kế hoạch Gold, rồi kiểm công bố trên stack thử. Ca một basin đủ để kiểm thứ tự và chống trùng, trong khi Impact cần bộ Assessment đủ phạm vi.

## 1. Kiểm kê hệ thống và chốt dữ liệu đối chứng

**Đọc** `compose.yaml`, `airflow/dags/`, `config/pipelines/`, `config/quality/`, `src/flashflood_data/pipelines/`, `src/flashflood_data/live/`. Các đường dẫn trong lệnh tính từ thư mục gốc repo.

- [x] Tạo thư mục kết quả local. Lưu commit, tình trạng worktree, hash DAG và cấu hình, trạng thái dịch vụ và snapshot đại diện. Ghi lịch vận hành là `BLOCKED` khi scheduler đang dừng.
- [x] Đối chiếu 39 DAG import được trong Airflow cô lập với PostgreSQL của stack hiện tại. Ghi trạng thái pause, lịch tiếp theo, 10 pool, 5 run `running`, 1 run `queued` và 2 mục DAG stale. A01 đạt. Lượt chạy theo lịch vẫn theo dõi riêng ở A02.
- [x] Đối chiếu cột, kiểu vật lý và nullable của 61 bảng Iceberg với schema khai báo. Ghi riêng identifier, partition, snapshot và bảy bảng chưa tạo.
- [ ] Đối chiếu độ duy nhất của khóa nghiệp vụ và phiên bản parser trên toàn bộ lịch sử. Đợt kiểm mẫu lưu riêng phạm vi cùng các truy vấn.
- [ ] Chốt mẫu kiểm gồm một bộ static đủ quan hệ, hai ngày weather chứa biên tháng, hai cycle dự báo chồng giờ, một ca mưa dài có đoạn đọc lùi, một đợt lũ giữ riêng và một tuyến cắt nhiều basin. Dùng fixture cho ca lỗi. Ghim snapshot và bản nguồn trước khi so sánh.

~~~bash
QA_DIR="dataset/qa/pipeline_review/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$QA_DIR"
git rev-parse HEAD > "$QA_DIR/commit.txt"
git status --short > "$QA_DIR/worktree.txt"
find airflow/dags -maxdepth 1 -name '*.py' -print | sort > "$QA_DIR/expected-dag-files.txt"
docker compose config --quiet
docker compose --profile '*' ps > "$QA_DIR/services.txt"
docker compose exec -T airflow-scheduler airflow dags list -o json > "$QA_DIR/dags.json"
docker compose exec -T airflow-scheduler airflow dags list-import-errors -o json > "$QA_DIR/import-errors.json"
docker compose exec -T airflow-scheduler airflow pools list -o json > "$QA_DIR/pools.json"
docker compose --profile query exec -T trino trino --execute \
  "SELECT pipeline_run_id, job_name, status, started_at, finished_at
   FROM lakehouse.meta.pipeline_runs WHERE status = 'running' ORDER BY started_at" > "$QA_DIR/running-runs.csv"
~~~

- [ ] Trước ca ghi, xác nhận URL dịch vụ, database/catalog hoặc namespace đích, bucket, mount và state của stack thử đều trỏ đúng nơi. Chạy `docker compose -p flood-qa -f compose.yaml -f "$QA_OVERRIDE" config --quiet` sau khi tạo override riêng cho cổng host, volume/mount và cấu hình dịch vụ. Dùng đúng tiếp đầu lệnh đó cho các thao tác ghi trên stack thử. Nếu chưa có cấu hình tách đủ dữ liệu, chạy fixture cục bộ trước và đánh dấu ca ghi dịch vụ thật là `BLOCKED`.

**Đầu ra dùng chung** trong `$QA_DIR`. ID snapshot và ID lớn lưu dạng chuỗi khi chuyển qua JSON/JavaScript.

| File cần tạo trong đợt kiểm tra | Nội dung tối thiểu |
|---|---|
| `inventory.csv` | DAG/job, owner tải và ghi, lịch mặc định/thực tế, cờ bật, trạng thái pause, trigger payload, nguồn/phạm vi, input/output, khóa, phiên bản, pool, checkpoint, retention |
| `cases.csv` | case_id, ưu tiên, người thực hiện, pipeline, phạm vi, trạng thái đầu, lệnh hoặc fixture, mong đợi, thực tế, verdict, đường dẫn bằng chứng hoặc điều kiện kiểm lại |
| `pins.json` | commit, hash code/config liên quan, checksum, scope, basin/grid, snapshots, policy, cutoff, graph và release |
| `diffs/` | Khóa thiếu/thừa/trùng, giá trị khác, lý do loại, lineage và truy vấn đã chạy |
| `latency.csv`, `incidents.md`, `report.md` | Thời gian từng bước, tài nguyên, xử lý sự cố, kết luận và việc phải sửa |

Gắn mã ca ổn định, ví dụ `B01` cho Weather audit sau commit, `L01` cho mưa đến sai thứ tự và `R01` cho Replay chưa đủ release. Mỗi lần chạy thêm `attempt` và `run_id` vào hồ sơ để có thể so trước và sau khi sửa.

## 2. Kiểm tra lịch, phụ thuộc và cách trigger

**Đọc** `airflow/dags/*.py`, các file `airflow.py` trong package tương ứng, `config/pipelines/weather/*.yaml`, `config/pipelines/gold/*.yaml`. Cron trong bảng dùng UTC trừ hàng ghi giờ Việt Nam. Các hàng có nhiều DAG cần có kết quả riêng cho từng DAG trong `inventory.csv`.

### 2.1. Nhóm chạy tay hoặc khi đầu vào thay đổi

| DAG theo thứ tự phụ thuộc | Khi nào chạy và kiểm tra gì |
|---|---|
| `static_source_landing` → `static_source_to_bronze` | Tạo AOI trước, chọn một `source_id` khi bổ sung nguồn. Kiểm Raw và Meta trước khi parse. Dựng riêng AOI routing cho OSM. |
| `bronze_quality_backfill` | Chạy tay khi đổi rule hoặc cần audit dữ liệu cũ. Duyệt kết quả audit trước apply. Audit có thể ghi Meta/quarantine. |
| `silver_basin_topology` → `silver_basin_static_features`, `silver_basin_curve_number` | Khi basin hoặc raster liên quan đổi. Hai nhánh sau dùng basin đã audit và bộ raster riêng. |
| `silver_population`, `silver_facilities` | Có WorldPop và địa giới tương ứng, hoặc OSM và AOI exposure, cùng phiên bản basin. |
| `silver_settlements` | Tổng hợp điểm dân cư OSM và GeoNames, gán quan hệ với địa giới và basin. Kiểm trùng cụm, tên và cùng phiên bản đầu vào mà road access points dùng. |
| `silver_river_network`, `silver_road_network` → `silver_river_crossings` | Cập nhật theo HydroRIVERS, OSM và basin. Chờ cả hai mạng trước khi cập nhật giao cắt. |
| `silver_road_routing_profile`, `silver_road_access_points` | Có road version. Profile cần DEM, lớp núi và cấu hình tốc độ. Điểm nối cần bản settlements và facilities phù hợp. |
| `road_status_ingest` | Có báo cáo mới thì truyền `object_uri` và checksum. Thiếu URI là nhánh ghép lại báo cáo với mạng đường. Kiểm asset `road_status_updated`. |
| `historical_flood_to_bronze` → `flood_event_mentions` → `silver_flood_events` | Workbook hoặc tin đã được nạp Bronze. Đối chiếu đoạn trích, quyết định duyệt, hợp nhất sự kiện và liên kết basin. Đường thu thập và công bố lô tin nằm ở `flood_news_collection`. |
| `silver_weather_backfill`, `silver_weather_aggregation` | Backfill cho lịch sử, mỗi tháng một task ghi. Aggregation là đường chạy cũ. Không chạy song song hai luồng cho cùng phạm vi. Đọc danh sách tháng trong plan, không giả định conf rỗng chỉ lấy tháng thiếu. |
| `gold_basin_scs_cn_reference` | Chạy khi thay tập hiệu chỉnh, mùa hoặc phương pháp. Ghim bộ tham chiếu trước khi đánh giá. |
| `gold_flood_replay` | Khi đã duyệt sự kiện và có release hồi cứu phù hợp. Kiểm từng slot, snapshot và chế độ `fill_missing` theo [runbook](../../runbooks/historical-replay.md). |

### 2.2. Nhóm định kỳ và theo sự kiện

| DAG | Lịch hoặc sự kiện cần thử | Đơn vị đối soát |
|---|---|---|
| `gsmap_standard_ingest` | `27 */6 * * *` | Mưa từng giờ, độ trễ kế hoạch 72 giờ |
| `era5_land_ingest` | `43 2 * * *` | Dữ liệu giờ, trễ cấu hình 5 ngày, file tháng trước 01/10/2026 UTC, file ngày từ mốc đó |
| `gsmap_now_ingest` | `7,37 * * * *`, Live `3,33 * * * *` khi bật `GSMAP_NOW_LIVE_ENABLED` | Mưa 1 giờ trượt mỗi 30 phút. Kiểm riêng lịch thường và danh sách file Live |
| `pdir_now_ingest` | `20,50 * * * *` | Mưa giờ tròn, trễ kế hoạch 15 phút |
| `gfs_surface_ingest` | `20 4,10,16,22 * * *` | Cycle cách 6 giờ, tối đa 12 lead giờ, trễ kế hoạch 4 giờ |
| `ifs_ingest` | `12 */6 * * *`, Live mỗi 15 phút khi bật `IFS_LIVE_ENABLED` | Cycle 6 giờ, trễ cấu hình 7 giờ. Đếm lead và biến theo sản phẩm |
| `silver_weather_incremental` | Asset `weather_bronze_updated` hoặc mỗi 15 phút | Mỗi run chọn tối đa một `change_id` pending, có thể chứa nhiều cửa sổ |
| `kg_graph_sync` | Mỗi 15 phút | Snapshot Silver đã audit → graph `READY` → `kg_graph_updated`. Thử skip bản đã có |
| `gold_basin_flood_assessment` | Khi bật lịch, asset `weather_incremental_updated` hoặc mỗi 30 phút | Giờ đích tròn, các cửa sổ 1/3/6 giờ. Trigger tay cần `start`, `end`, `as_of_time` |
| `gold_impact_and_publish` | Khi bật lịch, Assessment đã publish, thay graph, trạng thái đường hoặc mỗi 15 phút theo cấu hình | CURRENT 3 giờ toàn phạm vi, đầu vào tương thích, release có manifest |
| `gold_road_accessibility` | Asset trạng thái đường hoặc `flood_assessment_updated` | Kịch bản độc lập. Xác minh hợp đồng sự kiện Assessment bên dưới |
| `tomorrow_adaptive_monitoring` | Khi bật `TOMORROW_ADAPTIVE_ENABLED`, theo `impact_release_published` hoặc mỗi 5 phút | Phiên theo dõi theo release còn hiệu lực, vị trí và hạn mức |
| `tomorrow_forecast_archive` | Khi bật `TOMORROW_ARCHIVE_ENABLED`, mỗi 5 phút, hoặc trigger tay | Receipt → Bronze và audit. Nhánh pilot Silver đòi hỏi conf và namespace thử |
| `flood_news_collection` | 07:00 giờ Việt Nam; trigger tay với `archive_only` hoặc `review_only` | Kiểm tin đã lưu, bản sửa theo checksum, hồ sơ duyệt và lô quyết định công bố đúng một lần |
| `gold_flood_replay_discovery` | 09:35 giờ Việt Nam | Hồ sơ đã duyệt, đủ mốc giờ và đủ release hồi cứu đã audit. Thiếu release thì chờ, timeline cùng version đã `READY` thì bỏ qua |
| `gold_live_assessment` | Mỗi 5 phút trong tháng 6–9 giờ Việt Nam khi bật `LIVE_PDIR_GOLD_ENABLED`; nhánh mô phỏng trigger tay | Bộ PDIR hiện hành đủ basin và đúng tham chiếu/graph. Nhánh mô phỏng kiểm `simulation_id`, revision và phạm vi công bố riêng |
| `iceberg_weather_maintenance` | Phút 35 mỗi giờ, pause khi tạo, mặc định `inspect` | Kiểm báo cáo kích thước file và manifest. `apply` chạy trên phạm vi con sau khi đo baseline và đối chiếu bằng chứng |

**Các điểm P0 cần xác minh trước khi bật tự động**

- [x] Xác minh lịch DAG nguồn tắt khi chuyển quyền tải NOW, PDIR và GFS cho collector. Kiểm cấu hình khôi phục lịch, khoảng lặp và payload mẫu của bridge trong QA.
- [ ] Chuyển quyền tải hai chiều khi môi trường vận hành đang có lượt chạy. Đối chiếu tải bị trùng và cửa sổ bỏ sót.
- [x] Kiểm sáu nhánh phát hoặc bỏ qua `emit_bronze_change`, gồm PDIR, `live` và `ingest_manifest`. Hai asset chỉ lập một change. Nhịp quét pending nhận change đến sau hoặc mất asset. Trường hợp thiếu manifest hoặc pointer được tách để producer phát lại.
- [ ] Hai file `basin_flood_assessment.yaml` và `impact.yaml` đang đặt `enable_operational_schedule: false` trong repo. Kiểm lịch thực, cờ pause, readiness của ngưỡng và worker trước khi bật trên stack thử. Ghi riêng lịch của `gold_live_assessment`, nhánh `publish_selected_frame` và lịch discovery của Replay để biết nguồn nào thực sự tạo run.
- [ ] Đối chiếu cả URI và payload. Assessment phát `flood_assessment_published` chứa `sets[]`, còn `gold_road_accessibility/airflow.py` nghe `flood_assessment_updated` và đọc ID ở cấp ngoài. Test một lần publish thật. Nếu vẫn dùng nhánh kịch bản, chốt adapter chọn đúng set. Nếu chỉ dùng Impact cho Live, ghi rõ DAG kịch bản chạy riêng. Không kết luận nhánh này tự chạy chỉ từ tên DAG.
- [ ] Cho hai manifest tới trong cùng run và một manifest tới sau khi lập plan. Pause rồi resume trên môi trường thử. Xác nhận mọi ID được xử lý hoặc có lý do tồn đọng. Kiểm trường hợp máy nghỉ qua nhiều chu kỳ vì `catchup=False` và cơ chế bù của ứng dụng là hai việc riêng.

### 2.3. Cách kích hoạt và kiểm kết quả

Trên Airflow UI của stack thử, kiểm lịch trước khi unpause vì lịch định kỳ có thể chạy ngay. Chọn **Trigger DAG**, nhập JSON của ca thử, lưu run ID. CLI dưới đây dùng override đã xác nhận ở mục 1 và có thể chạy từng ca độc lập. Chờ audit đầu ra trước khi trigger bước phụ thuộc. Với mẫu SoilGrids, đặt sẵn fixture hợp lệ theo AOI để kiểm tái sử dụng file cục bộ.

~~~bash
qa_airflow() {
  docker compose -p flood-qa -f compose.yaml -f "${QA_OVERRIDE:?Thiếu file override của stack thử}" \
    exec -T airflow-scheduler airflow "$@"
}

qa_airflow dags trigger static_source_landing \
  --conf '{"source_id":"soilgrids_2_0"}'
qa_airflow dags trigger static_source_to_bronze \
  --conf '{"source_id":"soilgrids_2_0"}'
qa_airflow dags trigger gfs_surface_ingest \
  --conf '{"mode":"backfill","start":"2026-12-13T18:00:00Z","end":"2026-12-14T00:00:00Z","object_limit":1}'
qa_airflow dags trigger silver_weather_incremental
qa_airflow dags trigger flood_news_collection --conf '{"review_only":true}'
qa_airflow dags trigger gold_basin_flood_assessment \
  --conf '{"start":"2022-06-24T00:00:00Z","end":"2022-06-24T06:00:00Z","as_of_time":"2026-12-04T00:00:00Z"}'
~~~

GFS chọn một cycle khởi tạo. Dùng fixture mô phỏng nguồn khi cycle mẫu đã nằm ngoài phạm vi dữ liệu có thể tải. Silver incremental tự tìm pending, vì vậy cần đối chiếu đúng `change_id`. Ca duyệt lũ cần lô quyết định đã lưu trên stack thử. Assessment hồi cứu dùng dữ liệu độc lập, kỳ vọng 6 giờ × 3 cửa sổ cho mỗi basin nếu đủ đầu vào. Đối chiếu task cuối, `meta.pipeline_runs`, snapshot, trạng thái DQ và dữ liệu đích. Ghi `skip` kèm lý do cụ thể.

## 3. Chạy lại, xử lý lỗi giữa chừng và bảo toàn dữ liệu

**Đọc** `src/flashflood_data/pipelines/{static_landing,static_bronze,weather_ingest,silver_weather,gold_impact}/`, `src/flashflood_data/shared/{metadata,quality,spark}/` và [runbook DQ](../../runbooks/data_quality_and_quarantine.md).

- [ ] Chạy A trên mẫu sạch. Lưu khóa nghiệp vụ, nội dung và snapshot trước/sau từng tầng. Chạy B với run ID khác, cùng input, config, thời điểm chốt và policy. Chạy C bằng retry cùng run. So B và C với A.
- [ ] Chạy D thay một yếu tố mỗi lần, gồm checksum payload, bản sửa nguồn, parser, AOI, phiên bản trọng số hoặc ngưỡng. Lập danh sách khóa dự kiến thay đổi và downstream phụ thuộc trước khi chạy. Đối chiếu với một lần tính lại sạch trên cùng tập đầu vào cuối.
- [ ] Gửi hai yêu cầu trùng nhau đồng thời, gồm incremental và backfill cùng tháng. Mô phỏng xung đột commit Iceberg. Kiểm phiên bản mới không bị kết quả cũ ghi đè và retry không nhân đôi dữ liệu.
- [ ] Dừng có kiểm soát sau từng mốc dưới đây trên fixture. Chạy tiếp bằng cùng định danh và so với lần không bị ngắt.

- [x] B01 · Thử hết retry do 6 lần xung đột audit sau commit Silver, rồi chạy lại cùng `change_id`. Đã xác nhận giữ pending đến khi audit xong, chỉ có một commit đầu ra và một receipt.
- [x] B02 · Kiểm Iceberg MERGE và chạy lại cho NOW lệch nửa giờ, fallback ERA5 khi thiếu ô, revision PDIR đúng phạm vi và lead GFS đi qua biên tháng.
- [x] S02 · Kiểm Raw static dùng lại object và manifest trên MinIO/Iceberg cô lập. Sửa ghi Bronze vector một lô để lần parse lại với nội dung giống hệt giữ snapshot. Ca ngắt sau commit trước lúc ghi lineage và chạy lại đã đạt.
- [x] S03 · Kiểm phục hồi staging của `silver_basin_static_features` bằng fixture. Lô hợp lệ đã commit staging được dùng lại. Payload hỏng hoặc manifest của build khác bị phát hiện trước khi ghi.
- [x] Gọi runtime của DAG Silver Static trên Polaris, MinIO và Spark cô lập. Mẫu gồm hai lưu vực thật với raster đã kiểm checksum. Chèn lỗi sau khi công bố rồi chạy lại cùng plan. Hai snapshot feature và lineage giữ nguyên, staging được dùng lại, audit hoàn tất và trả hai lưu vực hợp lệ.
- [x] Chốt 3 audit theo từng receipt Tomorrow.io sau khi đối chiếu checksum Raw, snapshot, DQ và 60 dòng Bronze mỗi receipt. Một lượt được phục hồi lineage từ registry và snapshot gốc. Giữ nguyên trạng thái Airflow và offset Kafka.
- [x] Đối soát từng lượt trong 5 audit Weather `running` bằng XCom, manifest Spark, DQ, snapshot và receipt tương ứng. Run aggregation ngày 02/12 có 5 manifest tháng trên phạm vi 82 tháng của snapshot gốc. Hai lượt direct PDIR có receipt xác nhận lượt khác đã công bố đúng change tương ứng 24 và 144 cửa sổ.
- [x] Khép audit Silver incremental GSMaP ngày 20/12 và tạo receipt theo đúng định danh Airflow gốc. Kiểm 6 tham chiếu snapshot, 6 kết quả DQ và 10 cạnh lineage trước khi chốt. Snapshot `7216824692895308302` giữ nguyên. Airflow có thể phát lại event từ receipt khi retry cùng run.
- [x] Ghi `skipped` cho hai audit direct PDIR đã có lượt khác công bố và `failed` cho audit ERA5 khớp mapped task lỗi. Đọc lại Meta sau ghi.
- [x] Đối soát lượt Silver Weather ngày 02/12 với lượt thay thế đã xử lý cả 82 tháng, có lưu các cảnh báo độ phủ và khác biệt snapshot đầu vào. Sau phê duyệt, cập nhật đúng audit cũ sang `skipped` và đúng Airflow run cũ sang `failed`. Snapshot Silver giữ nguyên.
- [x] Kiểm lại Airflow và MinIO ngày 23/12. Run aggregation ngày 02/12 đang ở `failed`. Lượt incremental ngày 20/12 còn treo ở task publish, nhưng receipt của đúng run đã xác nhận snapshot `7216824692895308302`. Hàng đợi MinIO gốc trống. Còn bước cho Airflow kết thúc task cũ khi chạy kiểm soát trên stack vận hành.

| Điểm ngắt | Bằng chứng bắt buộc sau phục hồi |
|---|---|
| Sau upload Raw, trước đăng ký | Đúng checksum, URI, manifest và một `object_id` hợp lệ. Liệt kê file staging hoặc object mồ côi |
| Sau commit Bronze, trước Meta hoặc phát asset | Khôi phục audit và manifest cần thiết. Không parse trùng hoặc đánh dấu xong khi còn thiếu bằng chứng |
| Sau commit tháng Silver, trước xác nhận pending | Đối chiếu manifest Spark, snapshot và `receipts/<change_id>.json`. Không mất thay đổi khi chạy lại |
| Sau commit Silver, audit `meta.pipeline_runs` gặp xung đột | Retry đọc snapshot mới, audit chỉ có một dòng cho khóa run. Nếu hết retry, đối chiếu `orchestrator_run_id`, manifest, snapshot, DQ và lineage trước khi sửa trạng thái. Giữ nguyên hàng đợi và receipt trong lúc đối soát |
| Sau ghi một phần Impact, trước `PUBLISHED` | API vẫn đọc release trước. Chạy tiếp hoàn tất đúng bộ output cùng `release_id` |
| Sau ghi slot Replay, trước run `READY` | Web chưa thấy timeline dở dang. Lần sau dùng đúng snapshot slot |
| Sau ghi Parquet trước biên nhận offline | Kiểm lại checksum, tái sử dụng phần hợp lệ, chỉ tải bù phần chưa lưu. Đầu ra offline không tự đăng ký vào lakehouse |

**Ca B01 cần chạy trước** — Cố định một `change_id` có commit Silver thành công. Trong test, cho lần ghi audit gặp xung đột bốn lần rồi thành công. Kiểm `refresh` lại snapshot và giãn cách giữa các lần thử. Trên stack thử, lặp thêm trường hợp hết retry rồi chạy tiếp. Đạt khi còn đúng một đầu ra nghiệp vụ, khóa không trùng và `change_id` có biên nhận phù hợp. Dùng [`test_iceberg_tables.py`](../../../tests/unit/storage/test_iceberg_tables.py) và [`test_incremental_runtime.py`](../../../tests/unit/pipelines/silver_weather/test_incremental_runtime.py) làm điểm bắt đầu. Với các lượt `running` trên dữ liệu hiện tại, dùng [runbook đối soát](../../runbooks/iceberg_weather_maintenance.md#đối-soát-lượt-weather-còn-running).

**Cách so** — Với mỗi bảng, kiểm khóa vật lý và khóa nghiệp vụ theo [schema](../../schema_contract/data.md). Dùng `GROUP BY ... HAVING count(*) > 1` và so hai chiều bằng `EXCEPT ALL` trên các cột nghiệp vụ của hai snapshot đã ghim. Loại cột kỹ thuật như ID lần chạy, giữ nguyên revision, giờ hiệu lực, nguồn và trạng thái chất lượng. So số thực theo sai số đã ghi trong rule/test của từng biến. Nếu không có sai số quy định, báo chênh lệch để duyệt. Với hình học, so CRS và tính tương đương không gian.

**Đạt khi** không có khóa trùng, không mất khóa cũ ngoài phạm vi dự kiến, không khác giá trị không giải thích được. Có thể có thêm log, attempt hoặc snapshot vật lý. Nhiều cycle dự báo cùng giờ và nhiều revision hợp lệ phải phân biệt được. Cùng dữ liệu đầu vào có thể được skip hoặc ghi lại với kết quả tương đương.

## 4. Kiểm tra đầy đủ, chính xác, nhất quán giữa các tầng

- [x] B03 · Kiểm khóa nghiệp vụ trong mẫu Silver từ 19/12 đến trước 21/12/2026 UTC. Có 22.375 dòng và 0 khóa trùng.
- [x] B04 · Truy nguyên 3.043 giá trị runoff IFS null của cycle `20/12 00Z` từ Silver về Bronze và Raw đã cắt AOI. Cả 17 lát Bronze và payload Raw đã cắt đều thiếu giá trị runoff.
- [x] B04 · Kiểm phản hồi Open-Meteo trước cắt AOI tại một điểm Sơn La. Runoff đều `null` trong sáu lead của mỗi cycle `00Z` ngày 19, 20 và 21/12/2026. Mưa và ẩm đất có giá trị. Ca độ đầy đủ runoff vẫn `FAIL` trong phạm vi mẫu này.
- [x] S04 · Kiểm DQ static trên Iceberg cô lập. Dòng warning hợp lệ vào bảng đích, dòng vi phạm vào `rejected_rows` và object fatal vào `rejected_objects`. Retry giữ nguyên số dòng đích và quarantine.
- [x] S05 · Đối chiếu dữ liệu static hiện tại. `silver.dim_basin` có 179 ID L12 với geometry hợp lệ. Không thấy khóa trùng ở `bronze.basin_polygon_raw`, `bronze.raster_coverage` và `silver.basin_static_feature`. Cả 113 dòng raster coverage có checksum khớp registry.
- [x] Kiểm Raw → Bronze cho HydroSHEDS DIR thật trên stack thử và sửa Silver Static chọn một revision HydroRIVERS đã parse trong Bronze. Hai phiên bản AOI cũ và mới có reach trùng, khiến bước tìm outlet trước đây dừng với lỗi revision mơ hồ. Silver Static dùng cùng quy tắc chọn object với pipeline Silver River.
- [x] Kiểm DQ hydrology với hai lưu vực thật. Cả hai có báo cáo hướng dòng chảy native đạt QA và DEM phủ 100% diện tích. Tỷ lệ diện tích nối về outlet theo mô hình DEM 30 m là 18,0% và 97,6%. Hai kết quả vào `quarantine.rejected_rows`. Snapshot feature và lineage đã công bố giữ nguyên.
- [x] Kiểm thử nghiệm hydrology trên 179 lưu vực và đối chiếu chính xác 45 ca chạy trước tối ưu, bỏ qua thời gian xử lý. Ba lưu vực qua điều kiện mô hình, trong đó một lưu vực cũng qua đối chiếu hướng dòng chảy native. Cấu hình công bố vẫn giữ gate.
- [x] Đối chiếu 726 khóa kỳ vọng của sáu nguồn hoặc sản phẩm thời tiết, trong đó 719 khóa tới hạn. 679 lát Bronze vật lý trong mẫu khớp tập ô scope và registry. Kết quả đối soát ghi rõ các khoảng thiếu và 57 khóa có Bronze còn pending Silver.
- [ ] Nghiệm thu để công bố `tc_hours` và các chỉ số hydrology trên toàn bộ 179 lưu vực. Cần xử lý các lỗi QA DEM 30 m. HydroSHEDS DIR hiện được nạp và kiểm trên stack thử.
- [ ] Tạo bảng kỳ vọng độc lập theo lịch nguồn, thời gian bắt đầu/kết thúc, cutoff, lag, sản phẩm, cycle/lead, biến, tầng đất, phạm vi và danh sách basin. Không sinh danh sách kỳ vọng từ những giờ đã có trong Bronze. Trừ tập thực tế theo từng chiều để tìm cả khoảng trống ở giữa chuỗi và phần thừa.
- [ ] Phân loại từng thiếu hụt thành chưa tới hạn, nguồn chưa có, lỗi tải, thiếu Raw, chưa parse, quarantine, thiếu cell, thiếu giá trị, chưa aggregate, bị loại do policy hoặc chưa công bố. Tách số dòng có mặt, số có giá trị và số đạt coverage. Raw hết hạn đúng lifecycle là trường hợp riêng.
- [ ] Chọn mẫu thủ công tại biên AOI, hợp lưu, biên tháng, mốc 00 UTC và mốc 00 giờ Việt Nam. Tính độc lập từ dữ liệu nhỏ, kiểm các bước sau.

| Nhóm | Phép thử và kết quả kỳ vọng |
|---|---|
| AOI, static và raster | Kiểm checksum, CRS, NoData, footprint, tile và cell. AOI thủy văn Việt Nam bao được tập Sơn La cần dùng. AOI routing độc lập. `raster_coverage` trỏ được tới file còn đọc được. Kiểm riêng raster biên và từng tầng SoilGrids |
| Basin và đặc trưng | ID L12 đúng version, polygon hợp lệ, không vòng lặp hạ lưu, giải thích được cạnh ra khỏi AOI. Kiểm đơn vị DEM, độ dốc, chuyển đổi đất, tổng lớp phủ và bảng tra CN. Thiếu coverage áp đúng rule từng thuộc tính |
| Đường, sông, giao cắt | Hai đầu cạnh tồn tại trong đúng graph, đúng chiều, không nối nhầm cầu vượt. Kiểm hợp lưu, độ dài, đoạn qua nhiều basin, hướng cấm, tốc độ theo surface, độ dốc, tỷ lệ núi và cờ thiếu DEM. Giữ riêng crossing chưa xác định |
| Dân cư, công trình và sự kiện | Đối soát tổng trên cùng miền và phương pháp phân bổ. Kiểm cơ sở chưa map, bằng chứng trùng và ba tin cùng trận. Địa danh cấp xã không biến thành diện tích ngập. Không có tin giữ là chưa biết |
| Raw và Bronze weather | Một `object_id` có thể sinh nhiều `slice_id`. Hai mảng bằng độ dài, index tăng và thuộc đúng grid/scope. So tập cell thực tế với tập bắt buộc, kể cả khi hai tập bằng số lượng. Phân biệt ô null với ô mất khỏi mảng |
| Silver weather | Chọn đúng revision và kiểm join bằng nguồn, phiên bản grid và cell index. Đối chiếu trọng số diện tích, null, coverage. Fixture hai ô có trọng số 0,75 và 0,25 với mưa 4 và 12 mm phải ra 6 mm. Nếu mất ô thứ hai thì coverage 0,75 dưới ngưỡng hiện tại 0,8 |
| Chuỗi thời gian | NOW trượt 30 phút, không cộng các giờ chồng lấn. Không dùng PDIR giờ tròn để lấp mốc lệch 30 phút. ERA5 kiểm giờ trước tại ranh file ngày/tháng, reset tích lũy và đổi m sang mm. Phân biệt surface, subsurface và runoff IFS |
| Dự báo | Với GFS kiểm 12 lead khi cycle đủ. Chỉ trừ hai tích lũy cùng cycle, revision, lưới và gốc. Kiểm reset, thiếu lead trước và hai cycle trùng giờ hiệu lực. Với IFS kiểm danh sách biến, điểm và hạn forecast theo config |
| DQ, Meta và retention | Thử checksum sai, dòng lỗi xen giữa dòng tốt và warning. Đối chiếu `quality_results`, `rejected_objects`, `rejected_rows`, snapshot và lineage. Không nhân đôi rejection khi retry. Chỉ dọn Raw transient đủ điều kiện sau 7 ngày. Chạy ERA5 không dọn dữ liệu IFS |

**SQL mẫu chỉ đọc** — Chạy trên Trino. Cửa sổ mẫu PDIR có 24 giờ kỳ vọng để minh họa cách phát hiện mất giờ. Dòng trả về cần được phân loại theo phạm vi thực sự đã yêu cầu nạp. Khi đối soát chính thức, ghim snapshot, revision và scope của ca thử.

~~~sql
WITH expected AS (
  SELECT t FROM UNNEST(sequence(
    TIMESTAMP '2026-12-05 00:00:00 UTC',
    TIMESTAMP '2026-12-05 23:00:00 UTC', INTERVAL '1' HOUR
  )) AS h(t)
), actual AS (
  SELECT DISTINCT window_start
  FROM lakehouse.bronze.weather_raster_slice
  WHERE source_id = 'pdir_now' AND variable = 'precipitation'
    AND window_start >= TIMESTAMP '2026-12-05 00:00:00 UTC'
    AND window_start < TIMESTAMP '2026-12-06 00:00:00 UTC'
    AND window_end = window_start + INTERVAL '1' HOUR
)
SELECT e.t AS missing_start FROM expected e
LEFT JOIN actual a ON e.t = a.window_start
WHERE a.window_start IS NULL ORDER BY 1;

SELECT business_key_hash, count(*) AS copies
FROM lakehouse.silver.basin_weather_value
WHERE source_id = 'pdir_now'
  AND window_start >= TIMESTAMP '2026-12-05 00:00:00 UTC'
  AND window_start < TIMESTAMP '2026-12-06 00:00:00 UTC'
GROUP BY business_key_hash HAVING count(*) > 1;
~~~

- [ ] Với mỗi ca, truy ngược một giá trị hợp lệ và một giá trị thiếu từ API qua Release → Assessment → Silver → Bronze → Raw hoặc bằng chứng lifecycle. Ghi ID, thời gian và lý do chọn/loại. Kiểm ngược mọi output snapshot đều có bằng chứng đọc được.
- [ ] Kiểm job `tools/calibration/offline_weather.py`, `offline_weather_read.py` và `direct_weather_backfill.py` tách biệt. Dùng cùng cycle và AOI so Parquet với Silver về khóa, giá trị, null, coverage, thời điểm khả dụng. Không cộng số dòng Parquet vào tiến độ Bronze/Silver.

## 5. Dữ liệu streaming đến trễ, sai thứ tự và hiệu chỉnh

**Mục tiêu** — Bản tin cũ không kéo lùi giờ đang hiển thị. Bản sửa hợp lệ đến muộn vẫn có đường vào lịch sử và có thể làm tính lại đúng phần bị ảnh hưởng. Theo dõi riêng từng nhánh đến khi có kết quả cuối.

### 5.1. Đo và phân loại

- [ ] Dùng fixture có đồng hồ UTC kiểm soát được. Lưu `source`, `product`, `scope_id`, `event_id`, `object_id`, checksum, revision, cycle/issued time, biên hiệu lực, thời điểm nhận, Kafka topic/partition/offset, lần ghi Redis, Bronze, Silver và release. Mốc không đo được để trống và ghi lý do.
- [ ] Đo riêng độ trễ nguồn, thời gian nằm trong hàng đợi, trễ từ phát hiện đến web, trễ lưu bền và trễ công bố Gold. Dự báo có thể được nhận trước giờ hiệu lực. Đo độ trễ dự báo so với giờ phát hành hoặc lúc thấy file đủ, không dùng giờ hiệu lực làm mốc phát hành.
- [ ] Cố định một bản ghi ngay trước, đúng tại và ngay sau từng biên TTL, khoảng quét nguồn và hạn tính bù. So mã sự kiện trên cả hai nhánh. Chốt danh sách ID đã archive, đã bị loại có bằng chứng, đang chờ và mất dấu. Mỗi ID chỉ có một trạng thái cuối trên mỗi nhánh. Mục tiêu sau khi xử lý hết hàng đợi là 0 ID mất dấu.
- [x] Đối chiếu watermark ingest, offset/checkpoint Kafka và TTL Redis. `spark/jobs/tomorrow_stream.py` dùng `foreachBatch` và checkpoint, chưa khai báo `withWatermark`.

### 5.2. Kiểm riêng từng nhánh

| Nhánh và file trong repo | Cơ chế hiện có cần chứng minh |
|---|---|
| Grid · `src/flashflood_data/live/grid_collector.py`, `grid_receipts.py` | NOW nhìn lại 3 giờ, PDIR 4 giờ tính từ biên đủ điều kiện, GFS 12 giờ theo cycle quanh biên kế hoạch. Thử ngay trong và ngoài biên. Đối chiếu ticket, Raw, receipt và SQLite outbox cả khi nguồn sửa file nhưng giữ tên |
| Grid · `grid_services.py`, `grid_worker.py`, `grid_cache.py` | Hai consumer group xử lý cache và archive độc lập. Redis xếp theo mốc cuối hoặc cycle, rồi `available_at` và ID. Mưa hết hạn sau giờ cuối 3 giờ, GFS tại cuối forecast. Khi mất dấu khởi tạo cache, worker tìm lại 14 giờ Kafka. Kiểm riêng archive đầy đủ |
| Tomorrow.io · `spark/jobs/tomorrow_stream.py`, `src/flashflood_data/live/state.py` | Xếp phiên bản theo `issued_at` hoặc `retrieved_at` nếu thiếu, rồi ID phiên bản. Hạn là mốc sớm hơn giữa cuối dự báo và lúc tải cộng tuổi tối đa. Thử thiếu timestamp phát hành và bản cũ tải lại muộn |
| Lưu bền · `pipelines/tomorrow_archive/runtime.py`, `pipelines/weather_ingest/changes.py`, `pipelines/silver_weather/incremental_runtime.py` dưới `src/flashflood_data/` | Archive xử lý theo receipt, Silver xác nhận change sau khi ghi và audit. Đối chiếu từng ID với offset, pending, receipt hoặc lý do loại. Không dùng cache để suy ra lịch sử đã đủ |

### 5.3. Ma trận thử bắt buộc

Mỗi ca bắt đầu từ cùng fixture. Phát theo thứ tự thời gian làm đối chứng, sau đó đổi thứ tự, lặp và ngắt. So trạng thái sau khi xử lý hết backlog với lần đối chứng cho cùng cutoff và cùng tập bản tin.

- [x] L01–L05 · Kiểm trên Kafka và Redis thật ở stack thử. SSE giữ mốc mới nhất. Bản tin hết TTL vẫn có bằng chứng Bronze. Trong ca Grid, sáu offset cho ra bốn receipt và bốn snapshot Bronze. Đã kiểm xung đột cùng giờ khả dụng, biên TTL, cycle và lead GFS.
- [x] L08 · Ngắt sau khi Redis ghi trước khi chốt offset, sau Raw trước khi ghi outbox và sau ACK Kafka trước khi đánh dấu sent. Các lượt bù dùng lại receipt và chấp nhận bản tin Kafka phát lại.
- [x] L09 · Mất Redis rồi phục hồi cache bằng Kafka trên nhóm worker. Kiểm archive giữ checkpoint riêng. Ngắt Spark Tomorrow.io giữa một batch trên Kafka và MinIO thật, phục hồi cùng checkpoint, xử lý 180 dòng của 3 receipt hợp lệ, cách ly 2 receipt và xác nhận khởi động lại khi hết backlog không tạo thêm batch. [Bằng chứng](../../../dataset/qa/pipeline_review/20261223-final-operations/checkpoint/report.md)
- [x] L10a · Kiểm bản tin Kafka sai định dạng được cách ly nguyên vẹn trước khi chốt offset và kiểm giữ offset khi ghi cách ly lỗi.
- [x] L10b · Kiểm receipt hỏng và mất kết nối kho với Kafka thật, bridge Airflow thử và Iceberg cô lập. Sau khi ngắt sau commit, lần đọc lại dùng cùng run và chỉ có một commit. Ca offset đã hết retention dừng và giữ nguyên offset đã chốt.
- [ ] Đối soát các khoảng đã hết retention trên stack vận hành nếu phát hiện offset ngoài phạm vi. Kiểm Raw và receipt trước khi chọn cách bù từng khoảng.
- [x] L11 · Phát lại sáu mốc thử của Tomorrow.io, kiểm mở, đóng và gửi lại release mà không mở phiên mới. Số request đến Tomorrow.io bằng 0.
- [x] L13 · Qua Airflow `DAG.test()`, Kafka thật và Iceberg cô lập. Ngắt lần ghi thứ 9 rồi chạy lại thành hai lô 20 và 1 receipt. Có 21 receipt hợp lệ, 63 dòng Bronze, một receipt hỏng được cách ly, offset chốt 22.

| Ca | Thao tác | Kết quả phải kiểm |
|---|---|---|
| L01 | Phát NOW kết thúc 12:30 rồi mới phát 12:00, cả hai còn TTL | Latest giữ 12:30, slot cũ có thể vào cache riêng. Archive lưu đủ cả hai. SSE lặp không kéo UI về 12:00 |
| L02 | Phát cùng receipt hai lần, gồm lần khác offset và sau restart | Cùng một kết quả nghiệp vụ, TTL gốc không tăng, không nhân đôi revision, cửa sổ hay phiên theo dõi |
| L03 | Phát bản sửa 12:00 sau bản cũ rồi phát lại bản cũ | Chọn đúng bản theo bằng chứng nguồn và cutoff. Nếu thứ tự công bố không xác định, ghi nhận xung đột. Không coi hash lớn hơn là bằng chứng bản mới hơn |
| L04 | Mưa đến đúng hạn TTL và sau TTL. Forecast Tomorrow.io đã hết hạn | Redis trả expired hoặc không còn bản hợp lệ. Archive vẫn xử lý độc lập và có bằng chứng. Không làm mới nhãn Live bằng giờ nhận |
| L05 | GFS cycle 06Z đến sau 12Z, thiếu một lead rồi bổ sung | Không kéo lùi cycle mới nhất, không trừ chéo cycle. Kiểm lại cả giờ phụ thuộc vào lead vừa bổ sung |
| L06 | PDIR đã được dùng, NOW đúng giờ đến muộn. Standard đến sau ERA5 | So đúng biên giờ, nguồn và coverage. Chỉ thay kết quả đủ điều kiện. Giữ mốc lệch 30 phút, độ ẩm và runoff. Replay giữ chính sách nguồn riêng |
| L07 | Nguồn xuất hiện sau khoảng quét của collector, hoặc nhà cung cấp sửa payload giữ tên và thiếu revision listing | Chứng minh có phát hiện bằng đối soát độc lập. Nếu collector bỏ sót, mở ca backfill/revision đúng nguồn. Đo số cửa sổ còn thiếu sau bù |
| L08 | Ngắt sau ghi Raw trước outbox, sau Kafka ACK trước đánh dấu sent, sau ghi Redis trước commit offset | Truy được Raw mồ côi, phát lại có kiểm soát. Không mất dữ liệu hoặc nhân đôi. Mỗi nhánh có kết quả riêng |
| L09 | Dừng bridge nhưng giữ worker, rồi làm ngược lại. Mất Redis hoặc SSE, restart Spark giữa batch | Web phân biệt bản tạm và bản công bố. Đo lag từng group, kiểm Spark checkpoint, đọc bù khi nối lại, kiểm cache phục hồi không gây tua lại archive |
| L10 | Receipt hỏng, sai AOI, phiên bản lạ, offset cũ đã hết retention | Cách ly hoặc ghi đủ bằng chứng để phục hồi. Nếu chỉ log rồi commit offset mà không thể truy lại thì đánh FAIL. Không reset cả group để bỏ lỗi |
| L11 | Phát hai dự báo Tomorrow.io cùng điểm nhưng khác giờ phát hành. Đổi thứ tự, tắt phiên rồi phát bản cũ | Dự báo cũ không ghi đè bản mới hoặc tự mở lại phiên. Lưu được lịch sử, không phát sinh thêm lượt gọi API vì replay |
| L12 | Phát lại thay đổi sau khi Gold đã công bố hoặc sau khi đã mở Replay | Release cũ vẫn truy được, tính lại theo phạm vi mục 5.4 và công bố bản mới nếu đầu vào được chọn đổi. Timeline cũ giữ nguyên |
| L13 | Tạo 21 receipt Tomorrow.io với `max_receipts=20`. Ngắt một lượt sau khi đã lưu Bronze và trước khi xác nhận kết quả | Đối chiếu từng receipt qua các lượt. Phần vượt giới hạn vẫn được xử lý ở lượt sau. Kiểm offset Kafka, audit, bản lưu Bronze và lỗi hỏng đầu vào. Chỉ kiểm Silver pilot khi có conf và namespace riêng |

### 5.4. Tính bù sau khi dữ liệu tới muộn

- [x] Kiểm biên 15 phút của `live_targets()`, phạm vi 24 giờ đích và 48 giờ đọc lùi. Nhận mưa kết thúc 12:00 lúc 18:20 UTC lập đích 12:00–18:00. Với GFS cùng giờ hiệu lực, lập đích 12:00–17:00. Đây là các mốc planner xét.
- [x] Kiểm mưa NOW ở mốc lệch 30 phút trên đường Silver và cache. Gold xét đúng giờ tròn. Khi cố ý bỏ sự kiện Airflow sau ACK Silver, timer tìm lại receipt khớp audit và tính mốc cũ trong 24 giờ. Ca thử từ Kafka đến API lấy đúng 3,5 mm từ cùng payload. Poll lại bỏ qua mốc đã công bố. [Bằng chứng](../../../dataset/qa/pipeline_review/20261223-final-operations/e2e/results/one-receipt-result.json)
- [ ] Ngoài phạm vi tự động, lập phiếu bù theo nguồn, cycle/window, basin, snapshot và lý do. Kiểm phụ thuộc đầu đợt khi thay đổi nằm trong warm-up. Thiếu object thì backfill nguồn, thiếu cell thì [repair AOI](../../runbooks/aoi_coverage_repair.md), thiếu Silver thì kiểm manifest và tháng cần dựng lại. Tính lại Assessment có giới hạn, sau đó Impact và Replay liên quan nếu cần.
- [x] So hai cutoff trước và đúng giờ revision muộn khả dụng. Tổng mưa 1/3/6 giờ chuyển từ 10/17/17 sang 12/19/19 mm, đúng bản tại cutoff. Giới hạn bằng chứng giờ tiếp nhận lịch sử ghi trong báo cáo.
- [ ] Đo phạm vi áp dụng trên từng luồng. Ca thử `live_targets()` thuộc `gold_basin_flood_assessment`. `gold_live_assessment` có lịch riêng và đọc bản PDIR hiện hành đã cache. Sau bản đến muộn, ghi mốc nào được worker tính lại, mốc nào Gold thực sự công bố và mốc nào cần chạy bù riêng. Kiểm lại release bị ảnh hưởng sau khi chạy bù.

**Đạt khi** không có lần lùi giờ Live, không mất bản tin hợp lệ không giải thích được, không ghi trùng, không rò dữ liệu tương lai, và mọi khoảng trống ngoài phạm vi tự động có danh sách bù. Nếu chưa có cơ chế phát hiện tự động, ghi rõ bước vận hành thủ công và đầu việc cần bổ sung.

**Kiểm thử hồi quy trước khi diễn tập** — Đọc và chạy các ca đã có dưới đây. Đối chiếu với L01–L12 trong `cases.csv`. Bổ sung ca còn thiếu vào đúng nhóm cache, archive, chọn cửa sổ hoặc Gold. Kiểm cả kết quả lưu bền và nội dung đọc qua API vì trạng thái consumer thành công không chứng minh UI đã cập nhật.

~~~bash
.venv/bin/python -m pytest -q -ra tests/unit/live tests/unit/serving \
  tests/unit/pipelines/weather_ingest/test_changes.py \
  tests/unit/pipelines/weather_ingest/test_watermarks.py \
  tests/integration/silver/test_weather_incremental_scope.py \
  tests/integration/pipelines/test_gold_basin_flood_assessment.py
~~~

## 6. Kiểm chứng phép tính Gold, KG, định tuyến và dashboard

- [x] G01 · Kiểm OIDC với bốn tài khoản thử, phân quyền theo địa bàn, thu hồi phiên, đọc KG và lưu rồi mở lại kịch bản tuyến trên release đã công bố.
- [x] G02 · Hai ca Playwright trên dashboard preview loopback cô lập đã đọc dữ liệu Replay thật, gồm 12 mốc của một timeline, KG và định tuyến.
- [x] KG02 · Kiểm trên Neo4j cô lập việc công bố graph `READY`, chạy lại, truy vấn quan hệ hạ lưu và giữ đúng bằng chứng snapshot của graph cũ sau khi có phiên bản mới.
- [x] G04 · Chạy `gold_live_assessment` và `gold_impact_and_publish` bằng Airflow `DAG.test()` với Redis và Iceberg cô lập, KG fixture. Công bố đủ 179 lưu vực, retry trả cùng release và các task phát asset vận hành ở trạng thái `skipped`.
- [x] G03 · Kiểm gate ngoài mùa trong Airflow. Nhánh PDIR vận hành skip trong tháng 12 và không sinh dòng Gold vận hành.
- [x] G03 · Phát lại một mốc PDIR trong mùa với bộ ngưỡng thật. `gold_live_assessment` phát một asset, Impact đọc Neo4j `READY` và công bố đúng 179 bản ghi tác động trên kho thử. Serving đọc được cùng release qua hợp đồng Iceberg. Phát lại cùng revision giữ nguyên snapshot Assessment và cùng asset không tạo thêm release.
- [x] G03 · Kiểm scheduler Airflow trên kho thử. Sau khi mở DAG Impact ở SQLite QA, scheduler tiêu thụ đúng một asset Assessment và tự tạo một run `asset_triggered` ở trạng thái `queued`. Đối chiếu đúng assessment set với lượt đã kiểm công bố và Serving.
- [x] G05 · Sau khi sửa API điểm định tuyến, hai ca Playwright đọc dữ liệu Sơn La đã công bố đều đạt. Ca thứ hai kiểm 12 mốc. API danh sách điểm và so sánh tuyến trả HTTP 200 trong lượt kiểm này.
- [x] Đối chiếu truy vấn Neo4j với hình học độc lập trên một đoạn đường cắt hai lưu vực, một facility và một settlement. Kiểm release CURRENT 3 giờ ghim đúng snapshot, có 179 bản ghi tác động lưu vực, 208.502 chiều đường và 657 kết quả tiếp cận, không trùng khóa trong mẫu.
- [ ] G03 · Nghiệm thu công bố Live Gold tự động với sự kiện nguồn mới, bộ ngưỡng đúng mùa, scheduler và KG hoạt động.

**Đọc** các package `gold_scs_cn_reference`, `gold_basin_flood_assessment`, `knowledge_graph`, `gold_impact`, `gold_road_accessibility`, `gold_flood_replay` trong `src/flashflood_data/pipelines/`, cùng `src/flashflood_data/serving/` và `web/dashboard/tests/`.

- [ ] Tách năm và đợt dùng để hiệu chỉnh khỏi phần giữ riêng. Kiểm P99, Q33/Q67 và Policy A đúng mùa, nguồn, basin, cửa sổ, phiên bản và ngày công bố. Với ca thiếu reference, kiểm cờ fallback hoặc chưa phân loại. Không chuyển sang “không gắn cờ” khi thiếu căn cứ.
- [ ] Dùng chuỗi 6 giờ khô rồi mưa 2, 5, 10 mm. Tại cuối chuỗi, tổng 1/3/6 giờ là 10/17/17 mm. Với CN II = 80 và hệ số 0,2, tính độc lập S = 63,5 mm, tổn thất ban đầu 12,7 mm, mưa dư tích lũy sau 17 mm bằng `4.3² / 67.8` mm. Kiểm hiệu hai mốc liên tiếp, đầu đợt thiếu giờ, mưa kéo dài, trạng thái ẩm trước đợt và ngưỡng coverage ở ngay dưới, bằng, trên mức quy định.
- [ ] Kiểm chọn cycle dự báo khả dụng trước cutoff và đúng loại runoff. So `inputs.py`, `spark_job.py` và bằng chứng chọn nguồn. Với Replay, kiểm cả warm-up chỉ dùng GSMaP Standard hoặc ERA5-Land. Phân biệt cấu hình hồi cứu thông thường có thể cho phép PDIR với policy riêng của Replay.
- [ ] Đối chiếu graph `READY` với đúng snapshot Silver. Chọn vài basin có chung đường, dân cư và cơ sở. So truy vấn Neo4j với phép nối không gian độc lập. Không đếm lặp đối tượng phơi nhiễm do nhiều quan hệ. Kiểm thay đổi cảnh báo → không gắn cờ ở một basin trong khi basin khác vẫn gắn cờ.
- [ ] Chọn set CURRENT 3 giờ đủ phạm vi. Đối chiếu `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility` cùng `meta.risk_release_manifest`. Dựng lại trạng thái mọi chiều đường từ coverage và ngoại lệ. Không tự suy “đường mở” khi thiếu coverage.
- [ ] Thử lệnh đóng đường, mở lại, hết hạn, điểm xuất phát trong vùng cảnh báo, đường vòng và mạng bị chia cắt. So baseline, chính sách đang chọn, tổng chiều dài, ETA, đoạn đi qua cảnh báo và ghim A/B. Đường đóng có bằng chứng phải bị loại đúng chiều. Không trả tuyến không liên thông. Ghi rõ mức mô phỏng và phần thiếu căn cứ.
- [ ] So API và web với cùng `scope_id`, `target_time`, `release_id`, graph và policy. Chuyển liên tục Live ↔ Replay, tua nhanh và làm chậm một response cũ. Không trộn kết quả hai mốc. Thử slot `NO_DATA`, release chưa xuất bản, forecast quá hạn và mất kết nối Redis/Neo4j.
- [ ] Dùng lô tin lũ có hai bài cùng mô tả một sự kiện, một đoạn bị loại và một hồ sơ thiếu giờ kết thúc. Công bố nhóm quyết định hai lần. Đối chiếu số hồ sơ, bản duyệt, quan hệ Neo4j và địa bàn giữa Silver và API. Với discovery, thử lần lượt thiếu release, đủ release và đã có timeline `READY`. Kiểm một slot hồi cứu từ UI đến revision và thời điểm thực hiện. [Runbook tin lũ](../../runbooks/flood_news_review.vi.md).
- [ ] Kiểm đủ ba vai trò dashboard trên cùng mốc. Chuyên viên truy được nguồn, thời gian và phiên bản dữ liệu. Cán bộ điều phối truy đúng bản tác động và tuyến của phạm vi được phép. Người dân xem được bản đồ mưa và trạng thái dữ liệu. Gọi trực tiếp API bằng session thiếu quyền, session ngoài phạm vi và session đã đăng xuất. Đối chiếu với [runbook phân quyền](../../runbooks/dashboard-access.vi.md).
- [ ] Kiểm mô phỏng bằng `COMPOSE_PROJECT_NAME=flood-qa COMPOSE_FILE="compose.yaml:${QA_OVERRIDE:?Thiếu file override của stack thử}" make simulation-up` sau khi có mã điều khiển và cấu hình thử, rồi mở dashboard qua cổng host của stack đó. Tạo phiên, chọn mốc đang phát, kiểm kết quả tạm và yêu cầu công bố. Hai kết quả phải cùng phiên, revision và graph. Thử mở release mô phỏng khi thiếu `X-Simulation-ID` phù hợp, đồng thời xác minh release này vắng mặt khỏi truy vấn Live và Replay mặc định. [Runbook mô phỏng](../../runbooks/live_simulation.vi.md).

**Đạt khi** tính tay khớp theo độ chính xác lưu trữ, mỗi kết quả có nguồn và phiên bản xác định, API không phục vụ bản dở dang. Đúng kỹ thuật và độ chính xác dự báo là hai tiêu chí riêng. Đánh giá mô hình trên đợt giữ riêng, nêu số đợt đủ nhãn, tỷ lệ phát hiện, thời gian báo trước và khối lượng cảnh báo. Chỉ tính báo sai trên khoảng có nhãn đủ tin cậy.

## 7. Hiệu năng và tài nguyên

- [x] Chụp baseline Compose và metadata Iceberg. Lưu số lượng file của Meta, Bronze và Silver Weather, cùng thời gian ghi Redis trong fixture. Chưa đo độ trễ từ nguồn đến dashboard khi chạy đồng thời với backfill.

**Đọc** `compose.yaml`, `src/flashflood_data/pipelines/weather_ingest/airflow.py`, `src/flashflood_data/pipelines/silver_weather/{backfill_airflow,incremental_runtime}.py`, `src/flashflood_data/live/grid_services.py` và [nhật ký tối ưu](../../pipeline_performance_optimization_log.md).

- [ ] Đo lần đầu, chạy lại cùng input, Live riêng, Live trong lúc backfill và lúc phục hồi backlog. Cố định phần cứng, input và tải nền. Tách lần khởi động lạnh khỏi các lượt đã có cache. Chạy lại ít nhất 3 lần cho bài nặng, báo từng lần. Với Live thu ít nhất 30 sự kiện mẫu mỗi nguồn trước khi diễn giải p95.
- [ ] Chia thời gian thành chờ nguồn, tải/cắt, chờ Kafka, tính theo basin, Redis → SSE → web, chờ pool, ghi Raw/Meta, parse và commit Bronze, chờ manifest, khởi động Spark, xử lý, MERGE, audit, Gold, KG và công bố. Dùng ID xuyên suốt. Không cộng thời gian các nhánh chạy đồng thời để ước lượng thời gian người dùng chờ.
- [ ] Ghi CPU, đỉnh RSS, giới hạn bộ nhớ, OOM/restart, shuffle/spill Spark, I/O, dung lượng còn trống, số file nhỏ, kích thước manifest, số snapshot, số lần commit, API quota và retry. Đối chiếu `docker stats`, Spark UI, Airflow task logs và metadata Iceberg. Đo cả dung lượng tạm trong quá trình chạy.
- [ ] Kiểm riêng 4 điểm có thể gây nghẽn. Compose cấu hình parallelism 4 và pool fetch 4. Các pool writer có 1 slot từng loại. Silver backfill nhả slot giữa tháng, Gold stage còn dùng `silver_writer`. Bridge archive chờ DAG hoàn tất từng receipt. Silver chọn một change mỗi run. Đo thời gian xếp hàng và tốc độ đến/thoát trước khi đổi concurrency.
- [ ] Chọn đúng bước chiếm thời gian lớn nhất. Thử từng thay đổi riêng, ưu tiên giới hạn scan theo khóa/giờ, tái sử dụng trọng số, giảm commit thừa và tối ưu file nhỏ. Xem xét chia tải theo nguồn nếu một archive lỗi làm các nguồn khác chờ. Chạy lại mục 3–6 sau mỗi thay đổi. Không bỏ audit hoặc cho hai writer cùng ghi một phạm vi khi chưa kiểm xung đột.

~~~bash
docker stats --no-stream
df -h dataset
docker compose --profile live --profile live-grid logs --since 30m \
  grid-weather-collector grid-weather-worker grid-weather-archive
~~~

**Mục tiêu đo thử đề xuất** — p95 từ lúc collector phát hiện file đủ đến khi web hiển thị bản tạm ≤ 60 giây. Báo thêm thời gian từ lúc provider có file đến khi phát hiện nếu đo được. Chu kỳ kiểm GFS 180 giây có thể làm riêng phần chờ vượt 60 giây. Đo riêng độ trễ tới Silver và Gold, không gộp chúng vào mục tiêu bản tạm. Không OOM, không mất dữ liệu, backlog giảm khi hết tải đột biến. Chốt ngân sách vận hành theo số đo thực và thời hạn của từng sản phẩm.

- [x] Kiểm runtime bảo trì Iceberg với bảng Meta thử. Rewrite Parquet giảm 136 xuống 5 file. Khóa, giá trị, snapshot đã ghim và receipt retry đều được kiểm. Kết quả dưới ngưỡng RAM được hoãn đúng lý do. Xem [nhật ký tối ưu](../../pipeline_performance_optimization_log.md).
- [x] Kiểm backfill giữ khóa, writer vừa commit, candidate bị cũ và task maintenance đợi pool Airflow trên stack QA. Spark gộp 133 manifest thành 1 trong 23,455 giây. Cả 140 dòng, 133 file Parquet và dữ liệu đọc theo snapshot cũ đều khớp. Retry trả receipt cũ. [Bằng chứng](../../../dataset/qa/pipeline_review/20261223-final-operations/maintenance/report.md)
- [ ] Đo mức chờ của writer và chi phí bảo trì trên tải vận hành trước khi bật lịch `apply` theo [runbook](../../runbooks/iceberg_weather_maintenance.md).

## 8. Monitoring và xử lý sự cố

- [x] Diễn tập xung đột audit, restart consumer và bản tin Kafka lỗi trên stack thử. Lưu cách đối soát và phục hồi vào `incidents.md`. Giữ mục kiểm kênh nhận cảnh báo và backlog vận hành ở bên dưới.
- [x] Bổ sung công cụ đối soát Weather chỉ đọc. Ca vận hành tìm được 60 pending chưa ACK và ghi kết quả kiểm health/query. Kiểm gửi cảnh báo và đo lag Kafka vẫn theo dõi riêng.
- [x] Chạy bù đúng 60 manifest đã đối soát, gồm 31 GSMaP NOW, 21 PDIR và 8 GFS. Verify sau ghi nhận đủ receipt và hàng đợi gốc về 0. Ca chạy lại giữ snapshot. [Đợt chạy bù Weather](../../../dataset/qa/pipeline_review/20261223-weather-recovery/report.md).
- [x] Bổ sung kiểm lag từng partition của Kafka và TTL Redis cho từng nguồn vào báo cáo chỉ đọc. Ca thử đo được nhóm chưa chốt offset, lag 1 rồi về 0, Redis có bản NOW còn hạn và hai nguồn chưa có bản cache. [Bằng chứng](../../../dataset/qa/pipeline_review/20261223-final-operations/e2e/monitoring.log)

**Hiện có để kiểm** — Airflow UI, healthcheck và log Compose, Spark UI, Meta, Quarantine, Kafka offset, checkpoint, manifest và trạng thái release. Chưa coi hệ thống có cảnh báo chủ động chỉ vì có log. Xác minh nơi nhận và lịch sử cảnh báo trước khi ghi nhận đã có monitoring tự động.

- [ ] Lập bảng theo dõi mỗi nguồn theo thời điểm đến hạn. Ghi giờ mới nhất đủ dữ liệu, giờ thiếu cũ nhất, số slot thiếu, coverage, timeout, retry, số reject, queue age, lag từng group, pending chưa ack, tuổi bản tạm và tuổi release. Tách provider trễ với hệ thống xử lý chậm.
- [ ] Thử mức cảnh báo ban đầu dưới đây bằng lỗi có chủ đích trên stack thử. Đo thời gian phát hiện, khôi phục, backlog sau phục hồi và thông báo đóng sự cố. Nếu chỉ có thể kiểm thủ công, lưu truy vấn hoặc log dùng để phát hiện và ghi phần còn thiếu.
- [ ] Mở mỗi incident với nguồn, phạm vi, giờ bắt đầu, run ID, event/offset, snapshot, release cuối đúng, ảnh hưởng và người xử lý. Lưu bằng chứng đã loại token. Không xóa checkpoint hoặc dùng lệnh reset để xử lý sự cố.

| Mức đề xuất và tín hiệu | Xử lý đầu tiên | Điều kiện đóng |
|---|---|---|
| P0 · trùng khóa, sai thời gian, lộ dữ liệu tương lai, release trộn version | Ngừng công bố phần bị ảnh hưởng, giữ bản tốt đã kiểm và hiển thị tuổi dữ liệu. Khoanh snapshot và chạy lại mẫu sạch | Không còn sai khác, kiểm lại downstream và API |
| P0 · mất receipt hoặc offset đã đi qua dữ liệu chưa lưu | Đối chiếu outbox, receipt, Kafka, checkpoint, Raw và Meta. Phát lại đúng bản còn giữ hoặc bù từ nguồn. Nếu hết retention và không thể tải, ghi khoảng mất | Đối soát hết ID. Khoảng không phục hồi được phải báo rõ và giữ trạng thái thiếu |
| P1 · quá hai lần kiểm sau hạn khả dụng, nguồn timeout, 401/403 hoặc 429 | Kiểm lịch, credential, quyền truy cập, giới hạn và tình trạng provider. Backoff lỗi tạm thời. Chỉ dùng fallback được policy cho phép | Nguồn hồi phục hoặc chế độ suy giảm có bằng chứng. Đối soát lại giờ thiếu |
| P1 · Kafka lag tăng qua ba lần đo, pending quá hai nhịp quét hoặc worker ngừng | Kiểm partition, bridge, pool, Spark, snapshot tổ tiên và receipt đang chặn. Khởi động lại đúng service, giữ checkpoint | Lag giảm về mức nền, slot bị chậm đã được kiểm |
| P1 · OOM, đầy đĩa, mất staging hoặc commit conflict | Tạm giảm tải backfill, kiểm container và dung lượng. Xác định phần đã commit trước khi retry, giữ snapshot được release tham chiếu | Chạy lại lô lỗi thành công, resource ổn định và kết quả không trùng |
| P2 · warning, quarantine tăng hoặc thiếu coverage cục bộ | Nhóm theo rule, nguồn, revision, AOI. Sửa input hoặc policy có version rồi reprocess đúng phạm vi | Có thống kê trước/sau và giải thích được bản ghi còn thiếu |

**Quy trình phục hồi** — Xác định bước cuối có bằng chứng thành công → phân biệt lỗi tạm thời với lỗi dữ liệu → chọn retry, clear task bị lỗi và downstream cần thiết, reprocess hoặc backfill → kiểm khóa, coverage, lineage và release → bật lại lịch → ghi nguyên nhân và test chống tái diễn. Pause DAG không dừng task đang chạy.

## 9. Chạy bộ test, sửa lỗi và bàn giao

- [x] Chạy bộ test có sẵn trong phạm vi đợt này. Python đạt 2.153 ca, skip 42. Playwright đạt 42 ca dùng fixture, skip 2 trong lượt mặc định. Hai ca Replay thật đã chạy riêng và đạt. Bốn fixture Spark/Iceberg và kiểm OIDC/KG cũng đạt.
- [x] Đợt 23/12 · Chạy lại Python sau sửa, 2.100 ca host và 64 ca Serving trong Docker đạt. Chạy riêng 63 ca hợp đồng Airflow, 14 ca Spark Gold/Weather, 47 ca Spark/Sedona còn lại trong đợt này và DQ trên Iceberg QA. Log nhóm ghi cụ thể các ca bỏ qua theo runtime.
- [ ] Phân loại các ca skip còn lại theo điều kiện môi trường và chạy các integration đang chờ. Đọc điều kiện trong test trước khi bật `FLASHFLOOD_RUN_LAKEHOUSE_INTEGRATION` hay `KG_TEST_NEO4J_URI`.
- [ ] Phát cùng bộ receipt thử và đối chiếu hai nhánh. Nhánh cache đi đến Redis/SSE và Live tạm. Nhánh archive đi đến Bronze/Silver rồi đến Assessment hoặc làm bằng chứng đối soát cho Gold Live. Impact cần đồng thời Assessment, graph KG `READY` và đầu vào đủ phiên bản. Chạy độc lập đường sự kiện lịch sử → Replay → web. Thực hiện thêm một lượt có trễ, trùng và restart. Đính kèm ID, log và diff đã kiểm.
- [ ] Với từng lỗi, lưu ca tái hiện thất bại trước khi sửa vào nhóm test tương ứng. Chạy lại ca đó và các nhóm phụ thuộc. Tách thay đổi theo nguyên nhân để có thể hoàn tác riêng.
- [x] Lưu `report.md`, `inventory.csv`, `cases.csv`, `pins.json`, truy vấn đối soát và log kiểm thử của đợt triển khai.
- [x] Chạy lại bộ contract, unit và integration sau các sửa đổi cuối. Có 2.166 test đạt, 44 test bỏ qua theo điều kiện môi trường. Lint, kiểm cấu hình Compose và build Dashboard đạt. [Báo cáo kèm log](../../../dataset/qa/pipeline_review/20261223-final-operations/report.md)
- [ ] Hoàn tất kết luận vận hành theo từng DAG và tiến trình ngoài DAG. Ghi cải thiện hiệu năng vào `docs/pipeline_performance_optimization_log.md` sau khi có số đo trước và sau trên cùng phạm vi.

### Bộ test bắt đầu theo đợt

| Đợt | Mã và điểm bắt đầu | File cần đối chiếu khi ca thất bại |
|---|---|---|
| 1 | `make test`, `make lint`, `docker compose config --quiet`. Trên môi trường thử chạy `make spark-smoke` với cấu hình Compose thử tương ứng | `Makefile`, `compose.yaml`, `infra/docker/`, `tests/unit/test_lakehouse_compose.py` |
| 2 | `.venv/bin/python -m pytest -q tests/unit/storage/test_iceberg_tables.py tests/unit/pipelines/weather_ingest tests/unit/pipelines/silver_weather tests/integration/silver/test_weather_incremental_scope.py` | `storage/iceberg_tables.py`, `pipelines/weather_ingest/changes.py`, `pipelines/silver_weather/incremental_runtime.py` dưới `src/flashflood_data/` |
| 3 | `.venv/bin/python -m pytest -q tests/unit/live tests/unit/pipelines/gold_basin_flood_assessment tests/unit/pipelines/gold_impact tests/unit/pipelines/gold_flood_replay tests/unit/serving` | `src/flashflood_data/live/`, `spark/jobs/tomorrow_stream.py`, các package Gold và Serving, `airflow/dags/gold_live_assessment.py` |
| 4 | `.venv/bin/python -m pytest -q tests/unit/pipelines/weather_maintenance`. Chạy thêm ca inspect và đo backlog theo mục 7–8 | `airflow/dags/iceberg_weather_maintenance.py`, `src/flashflood_data/pipelines/weather_maintenance/`, runbook bảo trì |
| 5 | Build web, Playwright theo fixture rồi kiểm release thật theo lệnh dưới đây | `web/dashboard/tests/`, runbook Live, Replay và phân quyền |

Chạy toàn bộ test để đối chiếu cuối đợt và lấy lý do skip.

~~~bash
.venv/bin/python -m pytest -q -ra tests/contract tests/unit
.venv/bin/python -m pytest -q -ra tests/integration
make lint
(cd web/dashboard && npm run build && npm test)
~~~

Để đối chiếu browser với dữ liệu đã công bố, chạy `published-data.spec.ts` với `DASHBOARD_DATA_SMOKE=1` và `DASHBOARD_TEST_URL` trỏ đến stack có timeline mẫu. [Lệnh và dữ liệu cần có](../../../web/dashboard/README.md#kiểm-thử-local). Báo riêng kết quả trình duyệt dùng fixture và kết quả dùng lakehouse thật.

### Điều kiện công bố và bật lịch

| Phạm vi | Bằng chứng để bật hoặc bàn giao | Khi chưa đạt |
|---|---|---|
| Nạp batch và Silver | Khóa ổn định khi retry/chạy lại, đúng phạm vi, đủ snapshot/DQ/lineage và không mất pending khi restart | Giữ nguyên lịch của nhóm liên quan hoặc giới hạn chạy tay theo nguồn/khoảng giờ đã khoanh |
| Live tạm | Thời điểm trên dashboard tiến đúng thứ tự, trạng thái hết hạn và thiếu dữ liệu rõ ràng, hai nhánh đối chiếu được theo receipt | Hiển thị dữ liệu bền gần nhất kèm tuổi dữ liệu theo khả năng đã kiểm. Khoanh nguồn bị lỗi và giữ biên nhận để xử lý bù |
| Live Gold và Impact | Bộ ngưỡng đúng mùa, source và cửa sổ; READY graph; assessment, impact, accessibility và dashboard dùng cùng release; kiểm được lịch tự động và revision đến muộn | Giữ release tốt đã kiểm và trạng thái Live phù hợp. Tháng 12 kiểm gate `OUT_OF_SEASON`, ghi riêng phần công bố Live Gold chờ dữ liệu trong mùa |
| Historical Replay | Có timeline READY, đủ release tương thích từng slot hoặc ghi rõ slot thiếu theo chế độ, tua mốc giữ đúng version và tuyến | Giữ timeline đang dùng, ghi giờ và nguyên nhân thiếu. Chạy bù đúng slot hoặc tạo lần replay mới với snapshot được ghim |
| Mô phỏng | Bắt đầu phiên, xem bản tạm, chọn mốc công bố và định tuyến được theo quyền; xác minh phạm vi dữ liệu mô phỏng | Giữ hoặc tắt riêng chế độ mô phỏng theo kết quả kiểm. Phiên thử dùng bộ ngưỡng mô phỏng và release có định danh riêng |

- [ ] Bật lịch theo nhóm sau khi đạt điều kiện tương ứng. Kiểm hai lượt thực tế theo lịch hoặc hai lần thay đổi đầu vào, đối chiếu lần tạo run, lần bỏ qua và kết quả ở đích. Ghi người trực và mốc kiểm lại. Khi cần hoàn tác, giữ receipt/checkpoint và bản đã công bố, dừng mở lượt mới cho nhóm lỗi, đợi lượt đang ghi tới điểm có thể đối soát rồi chạy lại đúng phạm vi theo mục 8.
- [ ] Kết thúc đợt khi mọi DAG và tiến trình ngoài DAG có kết luận. Các nhóm cho phép chạy tự động phải sạch lỗi P0 và có bằng chứng chạy lại, phục hồi, kiểm thời điểm và dữ liệu đến trễ. Với mỗi `BLOCKED`, ghi người theo dõi, căn cứ còn thiếu và điều kiện kiểm lại.
