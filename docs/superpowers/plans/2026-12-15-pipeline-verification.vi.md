# Kế hoạch kiểm tra toàn bộ pipeline FloodLakeKG

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Mục tiêu** — Chứng minh dữ liệu của mỗi pipeline đúng nội dung, đủ phạm vi, đúng thời điểm và có thể khôi phục sau lỗi. Truy ngược được một giá trị trên dashboard đến đúng dữ liệu nguồn, kể cả khi bản tin đến trễ hoặc được hiệu chỉnh.

**Kiến trúc** — Đối soát theo hai đường đi của dữ liệu. Đường lưu bền đi từ Raw qua Bronze tới Silver, rồi tách nhánh tính Gold Assessment và đồng bộ KG. Gold Impact dùng cả hai kết quả để công bố release cho API. Đường cập nhật nhanh dùng Kafka, worker hoặc Spark Structured Streaming, Redis và SSE. Hai đường phải đối chiếu được ở cùng phiên bản đầu vào.

**Công nghệ** — Airflow, MinIO, Polaris/Iceberg, Trino, Spark/Sedona, Neo4j, Kafka, Redis, FastAPI, Playwright và pytest.

**Căn cứ** — [Schema](../../schema_contract/data.md) · [DQ từng nguồn](../../data_quality_by_source.vi.md) · [Live grid](../../runbooks/live_grid_weather.md) · [Tomorrow.io](../../adaptive_streaming_status.vi.md) · [Replay](../../runbooks/historical-replay.md) · [Nhật ký hiệu năng](../../pipeline_performance_optimization_log.md).

## Phạm vi và nguyên tắc

Đây là kế hoạch nghiệm thu, chưa phải kết quả chạy kiểm thử. Phạm vi ngày 15/12/2026 gồm **34 entrypoint DAG**, các tiến trình ngoài Airflow, job hiệu chỉnh offline và đường đọc kết quả của dashboard. Lịch bên dưới lấy từ mã nguồn và cấu hình trong repo. Phải đối chiếu lại với cấu hình thật trên máy chạy.

- Đọc hiện trạng trước. Các phép ghi, ngắt tiến trình, phát lại Kafka và mô phỏng lỗi dùng stack thử riêng với catalog, bucket, Neo4j, checkpoint, Redis, topic, consumer group và thư mục state tách biệt. Kiểm tra cả đường dẫn bind mount. Chỉ đổi tên Compose project chưa đủ để cô lập dữ liệu.
- Không reset volume, xóa snapshot, xóa hàng đợi hoặc chạy lại toàn lịch sử để kiểm tra. Dùng dữ liệu mẫu cố định, không gọi lặp API trả phí. Không thay đổi job backfill đang chạy.
- Lưu UTC, biểu diễn khoảng `[start, end)`, ghi rõ giờ Việt Nam khi đối chiếu mùa và UI. Phân biệt giờ quan trắc, giờ chạy mô hình, giờ hiệu lực, lúc nguồn khả dụng, lúc hệ thống nhận và lúc công bố. Không dùng giờ Airflow bắt đầu làm giờ mưa.
- Phân biệt **đủ dòng**, **đủ giá trị hợp lệ**, **đủ điều kiện đưa vào mô hình**. Không tự điền 0 cho ô thiếu. Số basin kỳ vọng lấy từ phiên bản và phạm vi đã ghim. Con số 179 chỉ dùng đối chiếu với bộ Sơn La hiện có.
- Chấm từng ca bằng `PASS`, `FAIL`, `BLOCKED` hoặc `NOT_APPLICABLE` kèm lý do. Test bị skip do không có Spark, dữ liệu, ngưỡng hay Neo4j là `BLOCKED`. DAG xanh chưa đủ chứng minh dữ liệu đúng.
- Tách ba kết luận cuối cùng cho Live tạm thời, Live Gold và Historical Replay. Nếu thiếu bộ ngưỡng Live phù hợp thì vẫn kiểm được luồng dữ liệu, còn đánh giá cảnh báo Live phải ghi rõ phần chưa nghiệm thu.

## Thứ tự thực hiện

| Đợt | Công việc | Điều kiện chuyển bước |
|---|---|---|
| 1 · P0 | 1–2. Kiểm kê DAG, nguồn, lịch, phụ thuộc và chụp số liệu gốc | Xác định được ai tải, ai ghi, khi nào chạy và cách xác nhận mỗi lần công bố |
| 2 · P0 | 3–4. Chạy lại, kiểm tra chất lượng, đối soát thời gian và không gian | Loại trừ trùng khóa, mất dữ liệu và sai đơn vị trước khi kiểm Live |
| 3 · P0 | 5–6. Dữ liệu đến trễ, restart, Gold, KG, API và Replay | Chứng minh được bản nào thay đổi, bản nào giữ nguyên và lý do |
| 4 · P1 | 7–8. Đo tải, tối ưu, giám sát và diễn tập sự cố | Có số liệu trước/sau, phát hiện và phục hồi được lỗi |
| 5 | 9. Kiểm thử xuyên suốt và bàn giao | Mỗi pipeline có bằng chứng và quyết định sử dụng |

**Ca nên chạy đầu tiên** — Dùng fixture của một basin có đủ trọng số. Phát NOW 12:30 trước 12:00, phát lại 12:00 hai lần, rồi bổ sung bản sửa 12:00 khi đã có Gold. Theo dõi đồng thời giờ mới nhất trên web, số bản ghi lưu bền, revision được chọn và phạm vi tính bù. Ca này nối các mục 3, 4, 5 và 6 mà không cần chạy toàn bộ lịch sử.

## 1. Kiểm kê hệ thống và chốt dữ liệu đối chứng

**Đọc** `compose.yaml`, `airflow/dags/`, `config/pipelines/`, `config/quality/`, `src/flashflood_data/pipelines/`, `src/flashflood_data/live/`. Các đường dẫn trong lệnh tính từ thư mục gốc repo.

- [ ] Tạo thư mục kết quả local theo lần kiểm tra. Ghi cả bản code chưa commit, chỉ lưu tên biến và cờ cấu hình cần thiết, loại thông tin đăng nhập.
- [ ] So danh sách DAG dự kiến với DAG thực sự load được. Kiểm import error, paused, lịch đã parse, run đang chạy, active runs, trạng thái pool và service. Ghi chênh lệch giữa máy chạy và repo.
- [ ] Dùng Trino kiểm `SHOW TABLES`, `SHOW COLUMNS` và bảng metadata Iceberg của từng đầu ra. Đối chiếu schema vật lý, khóa, nullable, kiểu timestamp, partition và phiên bản parser với contract. Đánh dấu riêng bảng mới ở mức đề xuất.
- [ ] Chốt mẫu kiểm gồm một bộ static đủ quan hệ, hai ngày weather chứa biên tháng, hai cycle dự báo chồng giờ, một ca mưa dài có đoạn đọc lùi, một đợt lũ giữ riêng và một tuyến cắt nhiều basin. Dùng fixture cho ca lỗi. Ghim snapshot và bản nguồn trước khi so sánh.

~~~bash
QA_DIR="dataset/qa/pipeline_review/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$QA_DIR"
git rev-parse HEAD > "$QA_DIR/commit.txt"
git status --short > "$QA_DIR/worktree.txt"
find airflow/dags -maxdepth 1 -name '*.py' -printf '%f\n' | sed 's/\.py$//' | sort > "$QA_DIR/expected-dags.txt"
docker compose config --quiet
docker compose --profile '*' ps > "$QA_DIR/services.txt"
docker compose exec -T airflow-scheduler airflow dags list -o json > "$QA_DIR/dags.json"
docker compose exec -T airflow-scheduler airflow dags list-import-errors -o json > "$QA_DIR/import-errors.json"
docker compose exec -T airflow-scheduler airflow pools list -o json > "$QA_DIR/pools.json"
docker compose --profile query exec -T trino trino --execute \
  'SELECT job_name, status, started_at, finished_at FROM lakehouse.meta.pipeline_runs ORDER BY started_at DESC LIMIT 100' > "$QA_DIR/runs.csv"
~~~

**Đầu ra dùng chung** trong `$QA_DIR`. ID snapshot và ID lớn lưu dạng chuỗi khi chuyển qua JSON/JavaScript.

| File cần tạo trong đợt kiểm tra | Nội dung tối thiểu |
|---|---|
| `inventory.csv` | DAG/job, owner tải, trigger, nguồn và phạm vi, input/output, khóa, phiên bản, pool, checkpoint, retention |
| `cases.csv` | case_id, pipeline, phạm vi, trạng thái đầu, sự kiện thử, mong đợi, thực tế, verdict, đường dẫn bằng chứng |
| `pins.json` | commit, hash code/config liên quan, checksum, scope, basin/grid, snapshots, policy, cutoff, graph và release |
| `diffs/` | Khóa thiếu/thừa/trùng, giá trị khác, lý do loại, lineage và truy vấn đã chạy |
| `latency.csv`, `incidents.md`, `report.md` | Thời gian từng bước, tài nguyên, xử lý sự cố, kết luận và việc phải sửa |

## 2. Kiểm tra lịch, phụ thuộc và cách trigger

**Đọc** `airflow/dags/*.py`, các file `airflow.py` trong package tương ứng, `config/pipelines/weather/*.yaml`, `config/pipelines/gold/*.yaml`. Lịch tính theo UTC. Các hàng có nhiều DAG cần có kết quả riêng cho từng DAG trong `inventory.csv`.

### 2.1. Nhóm chạy tay hoặc khi đầu vào thay đổi

| DAG theo thứ tự phụ thuộc | Khi nào chạy và kiểm tra gì |
|---|---|
| `static_source_landing` → `static_source_to_bronze` | Tạo AOI trước, chọn một `source_id` khi bổ sung nguồn. Kiểm Raw và Meta trước khi parse. Dựng riêng AOI routing cho OSM. |
| `bronze_quality_backfill` | Chạy tay khi đổi rule hoặc cần audit dữ liệu cũ. Duyệt kết quả audit trước apply. Audit có thể ghi Meta/quarantine. |
| `silver_basin_topology` → `silver_basin_static_features`, `silver_basin_curve_number` | Khi basin hoặc raster liên quan đổi. Hai nhánh sau dùng basin đã audit và bộ raster riêng. |
| `silver_population`, `silver_facilities` | Có WorldPop và địa giới tương ứng, hoặc OSM và AOI exposure, cùng phiên bản basin. |
| `silver_river_network`, `silver_road_network` → `silver_river_crossings` | Cập nhật theo HydroRIVERS, OSM và basin. Chờ cả hai mạng trước khi cập nhật giao cắt. |
| `silver_road_routing_profile`, `silver_road_access_points` | Có road version. Profile cần DEM, lớp núi và cấu hình tốc độ. Điểm nối cần OSM place và facilities. |
| `road_status_ingest` | Có báo cáo mới thì truyền `object_uri` và checksum. Thiếu URI là nhánh ghép lại báo cáo với mạng đường. Kiểm asset `road_status_updated`. |
| `historical_flood_to_bronze` → `flood_event_mentions` → `silver_flood_events` | Workbook hoặc tin đã được `tools/migrations/ingest_flood_news.py` nạp. Chốt bằng chứng trước hợp nhất sự kiện và liên kết basin. |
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

**Các điểm P0 cần xác minh trước khi bật tự động**

- [ ] Kiểm hai chế độ tải loại trừ nhau. Với nguồn nằm trong `WEATHER_GRID_STREAM_SOURCES`, lịch DAG nguồn là `None`. Collector kiểm NOW và PDIR mỗi 60 giây, GFS mỗi 180 giây. Bridge gọi DAG bằng `mode=ingest_manifest` và `grid_receipt_uri`. Thử chuyển quyền tải hai chiều, đảm bảo không bỏ trống hay tải hai lần.
- [ ] Kiểm `emit_bronze_change` khi bật/tắt `WEATHER_INCREMENTAL_ENABLED`. PDIR, `live` và `ingest_manifest` có ngoại lệ. Không có slice mới thì không tạo thay đổi giả. Khi mất asset, kiểm nhịp quét pending và phát hiện riêng trường hợp chưa tạo manifest.
- [ ] Hai file `basin_flood_assessment.yaml` và `impact.yaml` đang đặt `enable_operational_schedule: false` trong repo. Kiểm lịch thực, cờ pause, readiness của ngưỡng và worker trước khi bật trên stack thử.
- [ ] Đối chiếu cả URI và payload. Assessment phát `flood_assessment_published` chứa `sets[]`, còn `gold_road_accessibility/airflow.py` nghe `flood_assessment_updated` và đọc ID ở cấp ngoài. Test một lần publish thật. Nếu vẫn dùng nhánh kịch bản, chốt adapter chọn đúng set. Nếu chỉ dùng Impact cho Live, ghi rõ DAG kịch bản chạy riêng. Không kết luận nhánh này tự chạy chỉ từ tên DAG.
- [ ] Cho hai manifest tới trong cùng run và một manifest tới sau khi lập plan. Pause rồi resume trên môi trường thử. Xác nhận mọi ID được xử lý hoặc có lý do tồn đọng. Kiểm trường hợp máy nghỉ qua nhiều chu kỳ vì `catchup=False` và cơ chế bù của ứng dụng là hai việc riêng.

### 2.3. Cách kích hoạt và kiểm kết quả

Trên Airflow UI, kiểm lịch trước khi unpause vì lịch định kỳ có thể chạy ngay. Chọn **Trigger DAG**, nhập JSON của ca thử, lưu run ID. Ví dụ CLI dưới đây là các ca độc lập trên stack thử. Chờ audit đầu ra trước khi trigger bước phụ thuộc.

~~~bash
docker compose exec -T airflow-scheduler airflow dags trigger static_source_landing \
  --conf '{"source_id":"soilgrids_2_0"}'
docker compose exec -T airflow-scheduler airflow dags trigger static_source_to_bronze \
  --conf '{"source_id":"soilgrids_2_0"}'
docker compose exec -T airflow-scheduler airflow dags trigger gfs_surface_ingest \
  --conf '{"mode":"backfill","start":"2026-12-13T18:00:00Z","end":"2026-12-14T00:00:00Z","object_limit":1}'
docker compose exec -T airflow-scheduler airflow dags trigger silver_weather_incremental
docker compose exec -T airflow-scheduler airflow dags trigger gold_basin_flood_assessment \
  --conf '{"start":"2022-06-24T00:00:00Z","end":"2022-06-24T06:00:00Z","as_of_time":"2026-12-04T00:00:00Z"}'
~~~

GFS chọn một cycle khởi tạo. Silver incremental tự tìm pending, không đảm bảo lấy chính cycle vừa trigger khi còn backlog. Assessment hồi cứu dùng dữ liệu độc lập, kỳ vọng 6 giờ × 3 cửa sổ nếu đủ đầu vào. Đối chiếu task cuối, `meta.pipeline_runs`, snapshot, trạng thái DQ và dữ liệu đích. Ghi `skip` kèm lý do cụ thể.

## 3. Chạy lại, xử lý lỗi giữa chừng và bảo toàn dữ liệu

**Đọc** `src/flashflood_data/pipelines/{static_landing,static_bronze,weather_ingest,silver_weather,gold_impact}/`, `src/flashflood_data/shared/{metadata,quality,spark}/` và [runbook DQ](../../runbooks/data_quality_and_quarantine.md).

- [ ] Chạy A trên mẫu sạch. Lưu khóa nghiệp vụ, nội dung và snapshot trước/sau từng tầng. Chạy B với run ID khác, cùng input, config, thời điểm chốt và policy. Chạy C bằng retry cùng run. So B và C với A.
- [ ] Chạy D thay một yếu tố mỗi lần, gồm checksum payload, bản sửa nguồn, parser, AOI, phiên bản trọng số hoặc ngưỡng. Lập danh sách khóa dự kiến thay đổi và downstream phụ thuộc trước khi chạy. Đối chiếu với một lần tính lại sạch trên cùng tập đầu vào cuối.
- [ ] Gửi hai yêu cầu trùng nhau đồng thời, gồm incremental và backfill cùng tháng. Mô phỏng xung đột commit Iceberg. Kiểm phiên bản mới không bị kết quả cũ ghi đè và retry không nhân đôi dữ liệu.
- [ ] Dừng có kiểm soát sau từng mốc dưới đây trên fixture. Chạy tiếp bằng cùng định danh và so với lần không bị ngắt.

| Điểm ngắt | Bằng chứng bắt buộc sau phục hồi |
|---|---|
| Sau upload Raw, trước đăng ký | Đúng checksum, URI, manifest và một `object_id` hợp lệ. Liệt kê file staging hoặc object mồ côi |
| Sau commit Bronze, trước Meta hoặc phát asset | Khôi phục audit và manifest cần thiết. Không parse trùng hoặc đánh dấu xong khi còn thiếu bằng chứng |
| Sau commit tháng Silver, trước xác nhận pending | Đối chiếu manifest Spark, snapshot và `receipts/<change_id>.json`. Không mất thay đổi khi chạy lại |
| Sau ghi một phần Impact, trước `PUBLISHED` | API vẫn đọc release trước. Chạy tiếp hoàn tất đúng bộ output cùng `release_id` |
| Sau ghi slot Replay, trước run `READY` | Web chưa thấy timeline dở dang. Lần sau dùng đúng snapshot slot |
| Sau ghi Parquet trước biên nhận offline | Kiểm lại checksum, tái sử dụng phần hợp lệ, chỉ tải bù phần chưa lưu. Đầu ra offline không tự đăng ký vào lakehouse |

**Cách so** — Với mỗi bảng, kiểm khóa vật lý và khóa nghiệp vụ theo [schema](../../schema_contract/data.md). Dùng `GROUP BY ... HAVING count(*) > 1` và so hai chiều bằng `EXCEPT ALL` trên các cột nghiệp vụ của hai snapshot đã ghim. Loại cột kỹ thuật như ID lần chạy, giữ nguyên revision, giờ hiệu lực, nguồn và trạng thái chất lượng. So số thực theo sai số đã ghi trong rule/test của từng biến. Nếu không có sai số quy định, báo chênh lệch để duyệt. Với hình học, so CRS và tính tương đương không gian.

**Đạt khi** không có khóa trùng, không mất khóa cũ ngoài phạm vi dự kiến, không khác giá trị không giải thích được. Có thể có thêm log, attempt hoặc snapshot vật lý. Nhiều cycle dự báo cùng giờ và nhiều revision hợp lệ phải phân biệt được. Cùng dữ liệu đầu vào có thể được skip hoặc ghi lại với kết quả tương đương.

## 4. Kiểm tra đầy đủ, chính xác, nhất quán giữa các tầng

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
- [ ] Đối chiếu ba khái niệm độc lập. Watermark ingest dùng theo dõi khoảng đã nạp. Offset/checkpoint theo dõi phần Kafka đã xử lý. TTL Redis giới hạn thời gian hiển thị. `spark/jobs/tomorrow_stream.py` đang dùng `foreachBatch` và checkpoint, chưa khai báo `withWatermark`. Không suy ra có chính sách bỏ bản tin trễ theo event time chỉ vì đã có checkpoint.

### 5.2. Kiểm riêng từng nhánh

| Nhánh và file trong repo | Cơ chế hiện có cần chứng minh |
|---|---|
| Grid · `src/flashflood_data/live/grid_collector.py`, `grid_receipts.py` | NOW nhìn lại 3 giờ, PDIR 4 giờ tính từ biên đủ điều kiện, GFS 12 giờ theo cycle quanh biên kế hoạch. Thử ngay trong và ngoài biên. Đối chiếu ticket, Raw, receipt và SQLite outbox cả khi nguồn sửa file nhưng giữ tên |
| Grid · `grid_services.py`, `grid_worker.py`, `grid_cache.py` | Hai consumer group xử lý cache và archive độc lập. Redis xếp theo mốc cuối hoặc cycle, rồi `available_at` và ID. Mưa hết hạn sau giờ cuối 3 giờ, GFS tại cuối forecast. Khi mất dấu khởi tạo cache, worker tìm lại 14 giờ Kafka. Kiểm riêng archive đầy đủ |
| Tomorrow.io · `spark/jobs/tomorrow_stream.py`, `src/flashflood_data/live/state.py` | Xếp phiên bản theo `issued_at` hoặc `retrieved_at` nếu thiếu, rồi ID phiên bản. Hạn là mốc sớm hơn giữa cuối dự báo và lúc tải cộng tuổi tối đa. Thử thiếu timestamp phát hành và bản cũ tải lại muộn |
| Lưu bền · `pipelines/tomorrow_archive/runtime.py`, `pipelines/weather_ingest/changes.py`, `pipelines/silver_weather/incremental_runtime.py` dưới `src/flashflood_data/` | Archive xử lý theo receipt, Silver xác nhận change sau khi ghi và audit. Đối chiếu từng ID với offset, pending, receipt hoặc lý do loại. Không dùng cache để suy ra lịch sử đã đủ |

### 5.3. Ma trận thử bắt buộc

Mỗi ca bắt đầu từ cùng fixture. Phát theo thứ tự thời gian làm đối chứng, sau đó đổi thứ tự, lặp và ngắt. So trạng thái sau khi xử lý hết backlog với lần đối chứng cho cùng cutoff và cùng tập bản tin.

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

### 5.4. Tính bù sau khi dữ liệu tới muộn

- [ ] Thử đúng biên của `live_targets()` trong `src/flashflood_data/pipelines/gold_basin_flood_assessment/models.py`. Mốc đủ hạn là giờ UTC làm tròn xuống sau khi trừ 15 phút. Lịch định kỳ không mang sự kiện chỉ chọn mốc đủ hạn mới nhất. Với sự kiện, kiểm khoảng 24 giờ đích và 48 giờ đọc lùi phục vụ đầu đợt.
- [ ] Ví dụ lúc 18:20 UTC mới nhận mưa 11:00–12:00 cùng ngày. Kiểm trực tiếp cửa sổ 1 giờ kết thúc 12:00, 3 giờ kết thúc 12:00–14:00, 6 giờ kết thúc 12:00–17:00. Vì trạng thái mưa dư có thể kéo dài, planner còn phải xét đến 18:00. Với GFS có một giờ hiệu lực đổi lúc 12:00, kiểm đích 12:00–17:00 khi cửa sổ lớn nhất là 6 giờ. Phân biệt giờ được xét với giờ thực sự cần ghi lại.
- [ ] Thử mốc kết thúc 12:30. Kiểm có trên Silver và Live tạm, không tự làm tròn thành mưa 12:00 hoặc 13:00 của Gold. Thử mất event sau ack. Nếu timer chỉ tính giờ mới nhất, đối chiếu các giờ cũ bằng danh sách thiếu riêng.
- [ ] Ngoài phạm vi tự động, lập phiếu bù theo nguồn, cycle/window, basin, snapshot và lý do. Kiểm phụ thuộc đầu đợt khi thay đổi nằm trong warm-up. Thiếu object thì backfill nguồn, thiếu cell thì [repair AOI](../../runbooks/aoi_coverage_repair.md), thiếu Silver thì kiểm manifest và tháng cần dựng lại. Tính lại Assessment có giới hạn, sau đó Impact và Replay liên quan nếu cần.
- [ ] So hai cutoff trước và sau khi nhận bản trễ. Lần tái hiện “đã biết tại thời điểm đó” phải loại bản chưa khả dụng. Lần hồi cứu dùng dữ liệu hiệu chỉnh ghi rõ cutoff mới. Không sửa lùi `available_at` để hợp thức hóa kết quả. Nếu không có bằng chứng thời điểm nhận lịch sử, ghi rõ hạn chế.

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

**Đọc** các package `gold_scs_cn_reference`, `gold_basin_flood_assessment`, `knowledge_graph`, `gold_impact`, `gold_road_accessibility`, `gold_flood_replay` trong `src/flashflood_data/pipelines/`, cùng `src/flashflood_data/serving/` và `web/dashboard/tests/`.

- [ ] Tách năm và đợt dùng để hiệu chỉnh khỏi phần giữ riêng. Kiểm P99, Q33/Q67 và Policy A đúng mùa, nguồn, basin, cửa sổ, phiên bản và ngày công bố. Với ca thiếu reference, kiểm cờ fallback hoặc chưa phân loại. Không chuyển sang “không gắn cờ” khi thiếu căn cứ.
- [ ] Dùng chuỗi 6 giờ khô rồi mưa 2, 5, 10 mm. Tại cuối chuỗi, tổng 1/3/6 giờ là 10/17/17 mm. Với CN II = 80 và hệ số 0,2, tính độc lập S = 63,5 mm, tổn thất ban đầu 12,7 mm, mưa dư tích lũy sau 17 mm bằng `4.3² / 67.8` mm. Kiểm hiệu hai mốc liên tiếp, đầu đợt thiếu giờ, mưa kéo dài, trạng thái ẩm trước đợt và ngưỡng coverage ở ngay dưới, bằng, trên mức quy định.
- [ ] Kiểm chọn cycle dự báo khả dụng trước cutoff và đúng loại runoff. So `inputs.py`, `spark_job.py` và bằng chứng chọn nguồn. Với Replay, kiểm cả warm-up chỉ dùng GSMaP Standard hoặc ERA5-Land. Phân biệt cấu hình hồi cứu thông thường có thể cho phép PDIR với policy riêng của Replay.
- [ ] Đối chiếu graph `READY` với đúng snapshot Silver. Chọn vài basin có chung đường, dân cư và cơ sở. So truy vấn Neo4j với phép nối không gian độc lập. Không đếm lặp đối tượng phơi nhiễm do nhiều quan hệ. Kiểm thay đổi cảnh báo → không gắn cờ ở một basin trong khi basin khác vẫn gắn cờ.
- [ ] Chọn set CURRENT 3 giờ đủ phạm vi. Đối chiếu `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility` cùng `meta.risk_release_manifest`. Dựng lại trạng thái mọi chiều đường từ coverage và ngoại lệ. Không tự suy “đường mở” khi thiếu coverage.
- [ ] Thử lệnh đóng đường, mở lại, hết hạn, điểm xuất phát trong vùng cảnh báo, đường vòng và mạng bị chia cắt. So baseline, chính sách đang chọn, tổng chiều dài, ETA, đoạn đi qua cảnh báo và ghim A/B. Đường đóng có bằng chứng phải bị loại đúng chiều. Không trả tuyến không liên thông. Ghi rõ mức mô phỏng và phần thiếu căn cứ.
- [ ] So API và web với cùng `scope_id`, `target_time`, `release_id`, graph và policy. Chuyển liên tục Live ↔ Replay, tua nhanh và làm chậm một response cũ. Không trộn kết quả hai mốc. Thử slot `NO_DATA`, release chưa xuất bản, forecast quá hạn và mất kết nối Redis/Neo4j.

**Đạt khi** tính tay khớp theo độ chính xác lưu trữ, mỗi kết quả có nguồn và phiên bản xác định, API không phục vụ bản dở dang. Đúng kỹ thuật và độ chính xác dự báo là hai tiêu chí riêng. Đánh giá mô hình trên đợt giữ riêng, nêu số đợt đủ nhãn, tỷ lệ phát hiện, thời gian báo trước và khối lượng cảnh báo. Chỉ tính báo sai trên khoảng có nhãn đủ tin cậy.

## 7. Hiệu năng và tài nguyên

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

## 8. Monitoring và xử lý sự cố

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

## 9. Chạy bộ test và bàn giao

- [ ] Chạy test hiện có theo nhóm dưới đây. Ghi số pass/fail/skip và lý do. Dùng môi trường Spark/Sedona và Neo4j thử cho integration cần dịch vụ thật. Đọc điều kiện trong test trước khi bật `FLASHFLOOD_RUN_LAKEHOUSE_INTEGRATION` hay `KG_TEST_NEO4J_URI`.
- [ ] Chạy một đường đầy đủ từ nguồn → Live tạm → archive → Silver → Gold → KG/Impact → API. Chạy độc lập đường sự kiện lịch sử → Replay → web. Thực hiện thêm một lượt có trễ, trùng và restart. Đính kèm ID, log và diff đã kiểm.
- [ ] Với từng lỗi, lưu ca tái hiện thất bại trước khi sửa vào nhóm test tương ứng. Chạy lại ca đó và các nhóm phụ thuộc. Tách thay đổi theo nguyên nhân để có thể hoàn tác riêng.
- [ ] Tổng hợp `report.md` theo DAG và tiến trình ngoài DAG. Mỗi dòng gồm mức sẵn sàng, ca đã thử, thiếu hụt, ảnh hưởng, cách chạy lại và bằng chứng. Ghi các cải tiến đã đo vào `docs/pipeline_performance_optimization_log.md`. Chỉ cập nhật runbook khi cách phục hồi đã được thử.

~~~bash
.venv/bin/python -m pytest -q -ra tests/contract tests/unit
.venv/bin/python -m pytest -q -ra tests/integration
make lint
cd web/dashboard
npm run build
npm test
~~~

Để đối chiếu browser với dữ liệu đã công bố, dùng [bài test dashboard thật](../../../web/dashboard/README.md) sau khi đã có timeline mẫu. Test giao diện bằng fixture và test với lakehouse thật được báo cáo riêng.

**Điều kiện kết thúc** — Mọi DAG và tiến trình ngoài DAG có kết luận theo phạm vi. Không còn lỗi P0, không còn khoảng thiếu chưa phân loại, có bằng chứng chạy lại, phục hồi, kiểm thời điểm và đối soát dữ liệu đến trễ. Mỗi phần bị chặn phải ghi rõ điều kiện để kiểm lại. Chỉ công nhận Live Gold khi đã kiểm đủ bộ ngưỡng đúng nguồn, lịch tự động, audit và release cuối trên web.
