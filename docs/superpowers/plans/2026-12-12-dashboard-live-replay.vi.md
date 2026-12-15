# FloodLakeKG · Kế hoạch hoàn thiện dashboard Live và Historical Replay

> Khi triển khai theo từng bước, dùng kỹ năng `executing-plans`. Các ô dưới đây theo dõi công việc sau đợt rà soát ngày 12/12/2026.

**Mục tiêu** — Trên cùng bản đồ 179 lưu vực Sơn La, người dùng xem được mưa mới, thời điểm và căn cứ của đánh giá, đối tượng có thể phơi nhiễm, khả năng tiếp cận và tuyến thay thế. Có thể phát lại một trận lũ với đúng các phiên bản đã ghim.

**Kiến trúc** — Collector lưu file một lần vào MinIO và phát sự kiện Kafka. Worker Python xử lý PDIR/GSMaP NOW, còn Spark Structured Streaming xử lý forecast OpenWeather. Cả hai ghi Redis để FastAPI cập nhật dashboard qua SSE. Airflow xử lý cùng file để lưu Iceberg. Luồng đánh giá chính công bố release Gold. FastAPI đọc release qua Trino, dùng Neo4j để giải thích và dùng graph đường có hướng để định tuyến. React/TypeScript, Vite, MapLibre và ECharts dùng chung một màn hình cho Live và Replay.

**Tài liệu gốc** — [Web GIS v2.1](../../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2%20%281%29.md) · [Schema](../../schema_contract/data.md) · [Hiệu chỉnh và quyết định](../../FloodLakeKG_Threshold_Calibration_and_Decision_Policy_Plan.md) · [Công bố tác động](2026-12-07-gold-impact-and-publish.vi.md) · [Định tuyến](2026-12-11-routing-surface-va-tuyen-thay-the.vi.md). Khi có khác biệt, phần kiểm kê dưới đây mô tả code hiện tại. Các mốc thời gian mục tiêu là đề xuất để đo.

## 1. Chốt thứ tự triển khai

1. **Dựng ba phần song song.** Đo và giảm độ trễ Raw → Silver (A1–A3), dựng API và web trên release hồi cứu (C1–C2), thử collector, Kafka, Redis và cập nhật mưa PDIR theo basin (E1–E3). B1 kiểm kê lịch sử theo nguồn để sớm biết dữ liệu hiệu chỉnh nào khả dụng.
2. **Đưa một sự kiện thật lên web.** Chuẩn bị timeline Replay (C3), tối ưu Assessment và Impact (A4) và nối Airflow nhận manifest file từ collector (E2). Làm nguồn runoff và hiệu chỉnh Live (B2–B4) song song. Tránh chạy backfill lớn khi đo độ trễ Live trên cùng máy.
3. **Nghiệm thu Live qua hai mốc.** Đo thời gian hiện bản tạm từ Redis và thời gian thay bằng release đã audit từ Gold (E4, D1). Mở tiếp đánh giá nửa giờ và dự phóng (D2) khi đủ đầu vào và bộ ngưỡng.
4. **Thêm OpenWeather theo nhu cầu** trên Kafka, Redis và API đã dùng cho Live (E5). Dùng Spark Structured Streaming để xử lý forecast và đưa lên lớp riêng. Kiểm quota và nguồn trước khi mở giám sát tự động. Đo tài nguyên trước khi cân nhắc chuyển các nguồn mưa chính sang cùng engine.

| Người phụ trách nếu chia hai | Làm trước | Sau khi có phiên bản đầu | Điểm tích hợp |
|---|---|---|---|
| Dữ liệu và mô hình | A1–A3, B1, E1–E2 | B2–B4, Assessment của A4, worker E3 | Bàn giao sự kiện có revision, bản tạm, bộ ngưỡng và các set 1/3/6h |
| Serving và web | C1–C2 trên release thật, phần API của E3–E4 | Impact của A4, C3, giao diện D2 và E5 | Trả cùng release cho map, giải thích và route, thông báo bản mới qua SSE |
| Cả hai | Chốt đồng hồ và ID ở mục 3 | D1, D2, kiểm thử E4–E5 | Đo từ file đến trình duyệt, đối chiếu bản tạm với snapshot ghim |

## 2. Đã có gì và còn thiếu gì

Đối chiếu code, cấu hình, biên bản hiệu chỉnh và log Airflow lưu tại máy. Docker đang tắt khi rà soát. Các release dưới đây có bằng chứng từng công bố, cần kiểm lại retention khi mở stack. Chưa có phép đo từ nhà cung cấp đến trình duyệt Live.

| Khối | Hiện có | Cần hoàn thành |
|---|---|---|
| Raw → Bronze | Hai DAG riêng PDIR-Now và GSMaP NOW, revision, DQ, vòng đời 7 ngày, phát manifest | Giảm chi phí metadata, giữ nhịp khi backfill. Chưa có log GSMaP NOW ở máy này để đo tốc độ hoặc xác nhận nguồn hoạt động |
| Silver | `silver_weather_incremental` nghe asset và đối soát mỗi 15 phút. `.env` bật `WEATHER_INCREMENTAL_ENABLED`. Có lọc theo manifest, trọng số, quarantine và MERGE theo phạm vi | Một change mỗi run, `max_active_runs=1`. Tách hàng đợi Live khỏi ERA5/backfill, rút ngắn thời gian chiếm writer |
| Ngưỡng | DAG `gold_basin_scs_cn_reference` chạy tay. Nhánh thường fit P99 và Q33/Q67. Nhánh mùa nhận artifact ERA5-Land hồi cứu tháng 6–9 | Bộ theo nguồn, mùa và cấu hình Live đã kiểm chứng, runoff bề mặt kịp giờ, bằng chứng đánh giá. Chưa có job đánh giá vận hành hoàn chỉnh |
| Assessment | CURRENT 1/3/6h, SCS–CN, runoff, Policy A 3h, lọc as-of và skip. Có cơ chế nghe Silver và đối soát 30 phút | Lịch tắt, `operational_reference_set_id` và `classification_thresholds_file` đều null. Chỉ nhận giờ tròn. Chưa có PROJECTED |
| KG và Impact | `kg_graph_sync`, `gold_impact_and_publish`, `road_status_ingest`. Neo4j và worker đã có. Impact ghi ba bảng và manifest, nghe đổi assessment, graph hoặc đường khi bật | Lịch Impact tắt. Cần kiểm định độ mới, tối ưu tính toàn mạng và ghim các cửa sổ bổ trợ. KG đồng bộ khi dữ liệu nền đổi |
| Đường | Profile ô tô, mặt đường, cao độ, độ dốc, vùng núi, access point, luật đa basin. Có API Python `release-road-states`, `release-points`, `release-compare` và `web/road_routing` | Đưa vào API chung. Hiện compare nhận hai access point, ưu tiên thời gian, thử khoảng cách nếu thiếu tuyến, có tuyến ít dốc. Cần cho chọn metric, so baseline, giải thích không tìm được đường, xử lý release cũ |
| Serving | Đã có `src/flashflood_data/serving/routing` dùng HTTP server riêng | Thiếu ứng dụng FastAPI chung, discovery release, API mưa/lớp nền, basin, explain, timeline, health và service Compose |
| Web | `web/replay_demo` và `web/road_routing` chạy riêng | Thiếu `web/dashboard` với cùng bộ lọc, phiên bản, bản đồ, biểu đồ, tác động và định tuyến |
| Streaming Live | DAG thời tiết tự kiểm nguồn, Gold Impact đã phát asset khi công bố | Thêm collector, Kafka, Redis riêng, worker Python, cầu nối Airflow và SSE. Thử PDIR trước, GSMaP NOW khi truy cập được |
| Replay | Silver có pipeline hồ sơ lũ, đã có assessment và impact cho một giờ lịch sử | Thiếu DAG `gold_flood_replay`, hai bảng run/slot, API và trình phát theo nhiều slot. Cần kiểm coverage event, mạng đường và dân số theo đúng snapshot |

**DAG cần thêm.** Danh sách gồm `gold_flood_replay` cho timeline đã ghim, `gfs_surface_ingest` nếu pilot mở rộng đạt và `openweather_forecast_archive` cho archive theo batch ở bước E5. PDIR và GSMaP NOW dùng DAG hiện có với lối nhận file đã tải. Chỉ tách thêm consumer Silver cho Live nếu đo thấy chờ scheduler hoặc retry vẫn vượt ngân sách. Collector, cầu nối Kafka–Airflow, worker Live, Spark driver cho OpenWeather, API và web chạy như service. Job đánh giá offline chạy theo phiên bản dữ liệu. Giữ `gold_road_accessibility` cho đối chiếu kịch bản, dùng kết quả tiếp cận từ Impact trong Live.

## 3. Từ một giờ mưa đến dashboard

### Đo lại trên log local

Ba lần PDIR ngày 11/12, mỗi lần có một giờ mới, ghép bằng `change_id` và log `weather_silver_incremental_timing`. Dùng UTC. Mốc đầu là `provider_first_seen_at` lấy từ `available_at` của dòng đã nhận, không chứng minh giờ nhà cung cấp đăng file. Mốc cuối là lúc audit Silver xong, trước phản hồi API. Không trộn run trống, pilot lịch sử, batch nhiều giờ và run gián đoạn nhiều ngày.

| Change (8 ký tự đầu) | Hệ thống thấy file | Audit Silver xong | Khoảng đo | Lifecycle Bronze | Audit cuối Silver |
|---|---|---|---:|---:|---:|
| `b5c3e8cf` | 09:45:44 | 10:04:15 | 18p31 | 244s | 149s |
| `a857c4c2` | 10:27:31 | 10:53:57 | 26p26 | 279s | 108s |
| `22416350` | 11:21:13 | 11:36:37 | 15p24 | 295s | 109s |

Trung vị ba lượt là **18 phút 31 giây**. Ba lượt chưa đủ để công bố p95. Với lượt cuối, có bốn cách tính độ trễ khác nhau.

| Mốc | UTC | Ý nghĩa |
|---|---|---|
| Kết thúc cửa sổ mưa | 11:00:00 | Mưa 10–11h, tuổi dữ liệu lúc Silver xong là 36p37 |
| Bắt đầu DAG | 11:20:01 | DAG → Silver mất 16p36. Lịch PDIR hiện tại chạy phút 20 và 50, trừ lag cấu hình 15 phút |
| Bronze commit | 11:23:30 | Lần ghi dữ liệu đã xong, còn kiểm chứng và phát manifest |
| Phát asset Bronze | 11:30:24 | Trễ khoảng 6p54 sau commit. DAG ingest kết thúc 11:31:08, phần dọn dẹp đã chạy chồng lên thời gian sau event |
| Silver bắt đầu plan | 11:32:42 | Chờ 138s. Run Silver 11:00 xử lý ERA5 đến 11:32:41, có retry sau lỗi MinIO HeadObject ở `meta.dataset_registry` |
| Nhận kết quả Spark | 11:34:48 | Khoảng 117s sau khi vào hàm xử lý, gồm chuẩn bị, audit đầu và chạy Spark. Scan Bronze 19,5s, chọn revision 32,5s, MERGE 9,3s |
| Hoàn tất audit | 11:36:37 | Riêng `finalize_success` mất 108,9s. Còn ghi receipt và phát event Silver |

Trong PDIR, tải 14s, cắt AOI 4s, ghi Raw/Meta 49s, parse raster 0,008s, ghi Bronze 7,4s. Cập nhật lifecycle một object mất 294,6s. Probe chọn 391/1.117 file, đọc ra một dòng trong khoảng 3s. **Chưa xác định phần nào trong upsert chiếm 294,6s.** Cần đo riêng thao tác ghi, catalog, retry và tải đồng thời. [Kết quả probe](../../pipeline_performance_optimization_log.md)

Hai run Gold riêng cho **hồi cứu** cùng target 26/07/2025 19:00 UTC cũng cho thấy chi phí phía sau Silver.

- `seasonal_reference_replay_20250727T0200_exact_pin` mất khoảng 12p22, ghi 537 dòng. Bốn task chạy khoảng 44 + 52 + 35 + 143 giây. Khoảng 468s nằm giữa task, cần đối chiếu slot và lịch. Hai task Spark đang dùng pool `silver_writer`.
- `seasonal_surface_impact_20250727T0200_retry` mất 9p04. Trong đó truy KG và tính toán gộp 270s, commit 96s, publish 126s. Task gộp còn đọc Iceberg, tính road và accessibility. Chưa thể quy 270s cho Neo4j.
- Hai run được kích hoạt riêng. Đo Live thực sự cần cùng chuỗi ID. Không cộng các lượt trên thành một số đo Live.

### Ngân sách thử nghiệm và chính sách hiển thị

| Chỉ số | Mục tiêu p95 ban đầu | Cách xử lý nếu trễ |
|---|---:|---|
| Giờ kết thúc → phát hiện file | Báo cáo riêng từng nguồn, gồm thời gian nguồn chưa sẵn sàng và lịch polling | Hiện mốc cuối thực có, cảnh báo nguồn trễ |
| Lần nhận đầu → asset Bronze đã audit | ≤ 120s | Đo lifecycle, inventory và lần chờ writer |
| Asset Bronze → Silver đã audit | ≤ 150s gồm chờ ≤ 30s | Ưu tiên Live, tách việc lịch sử |
| Silver đã audit → lớp mưa hiện trên web | ≤ 30s | Poll theo phiên bản, dùng ETag, refresh phần đổi |
| Silver đã audit → release Impact | ≤ 300s, chia 120s Assessment và 180s Impact | Giữ release trước kèm giờ hiệu lực và độ mới |
| File đã sẵn sàng tại nguồn → mưa theo basin hiện trên web dưới dạng `PROVISIONAL` | ≤ 60s khi đo được mốc công bố. Báo riêng từ lúc collector phát hiện file | Đo độ trễ phát hiện, tải, xử lý và trình duyệt. Khi thiếu mốc nguồn, công bố kết quả từ lúc phát hiện |
| Lần nhận đầu → web có release `PUBLISHED` mới | ≤ 10 phút, đo trực tiếp | Nếu quá hạn, đánh dấu `STALE` và chặn kết luận đường đã xác minh |
| Manifest `PUBLISHED` → FastAPI phát SSE | Chu kỳ kiểm tra 5s, cộng thời gian truy vấn | Đo riêng từ manifest đến lúc web tải đủ release |

Đây là tiêu chí thử trên máy hiện tại, chưa phải kết quả đạt được. Đo ít nhất 30 cửa sổ **mỗi nguồn khả dụng** ở chế độ chạy riêng và có việc lịch sử. Ghi số slot dự kiến, không có file, lỗi, retry, backlog, CPU/RAM đỉnh và p50/p95 của lượt có dữ liệu. Đo toàn chuỗi bằng timestamp thực, không cộng p95 từng phase.

**Hai mốc trên web.** Hiển thị ngay lớp “Mưa mới nhất” từ Redis, ví dụ mưa tạm tính đến 11h, đồng thời giữ “Đánh giá và đường đến 10h, đang cập nhật”. Khi Silver audit xong, API có thể dùng số liệu Silver đã kiểm nếu bản tạm hết hạn. Khi có release 11h, đổi cùng lúc assessment, tác động, KG và route. Trong Replay luôn ghim slot kể cả biểu đồ mưa. Dùng giờ hiệu lực riêng cho từng lớp.

## 4. Nhánh A · Giảm độ trễ

Đường dẫn `P/` bên dưới là `src/flashflood_data/pipelines/`, `U/` là `tests/unit/pipelines/`. Mỗi nhiệm vụ bắt đầu bằng một ca kiểm thử tái hiện vấn đề trên baseline, áp dụng thay đổi nhỏ nhất, chạy lại cùng dữ liệu rồi ghi số đo vào nhật ký hiệu năng. Mỗi nhiệm vụ có thể review và hoàn tác độc lập.

### A1 · Đo đúng phần tốn thời gian

- [ ] Thêm `tools/smoke/weather_release_latency.py` để ghép log bằng `object_id → change_id → silver_snapshot_id → assessment_set_id → release_id`. Nếu thiếu ID giữ cột trống và lý do. Phân biệt `scheduled_at`, `task_start`, `first_seen`, `commit`, `audit`, `publish`, `served`, `rendered`. Test `tests/unit/test_weather_release_latency.py` với `22416350` phải ra 924s từ nhận đến audit, không cộng hai lần task chồng nhau.
- [ ] Tách timer ở `src/flashflood_data/storage/iceberg_tables.py` trong `_upsert_keyed_rows` và `P/weather_ingest/lifecycle.py`. Ghi tên bảng, số ID, snapshot trước/sau, load, refresh, scan, so khác biệt, chuẩn bị overwrite, commit, số retry và backoff. Nếu cần tách transaction, giữ delete và append cùng commit, thử trên bảng riêng.
- [ ] Trong `src/flashflood_data/shared/spark/audit.py` đo từng lần ghi refs, DQ, lineage, run. Trong `P/silver_weather/incremental_runtime.py` tách prepare, start, submit, Spark, receipt và ACK. Đếm riêng số key đầu ra từ manifest so với tổng dòng snapshot.
- [ ] Đo một file, 12 file, replay cùng change, retry sau commit và run trống. Báo phase cha và con riêng, chẳng hạn `preference_merge_seconds` đã chứa `merge_seconds`. Đối chiếu cùng snapshot với và không có backfill.

### A2 · PDIR và GSMaP NOW, sửa DAG cũ

- [ ] Test `U/weather_ingest/test_lifecycle.py` cho cùng snapshot + DQ + lineage, bằng chứng thay đổi, object đã expired, xung đột và crash giữa ghi Bronze và audit. Duy trì ba chứng cứ trước khi cho phép hết hạn Raw.
- [ ] Nếu scan/upsert chiếm phần lớn thời gian, tránh đọc hai lần bằng cách tái sử dụng kết quả đã đọc trên cùng snapshot, reload và dựng lại nếu có xung đột. Chỉ bỏ write khi trạng thái và nghĩa của thời điểm kiểm tra cho phép. Nếu file nhỏ là nút thắt, benchmark compact/sort theo `object_id` trên bản sao, so số file chạm và chi phí rewrite. Nếu catalog/MinIO chậm, xử lý timeout, tài nguyên và retry trước đổi layout. Không migrate bảng đang phục vụ trong thử nghiệm.
- [ ] Trong `P/weather_ingest/{runtime,grids,airflow}.py` dùng chứng cứ grid còn hiệu lực theo source, grid version, AOI digest, snapshot và selection version. Ưu tiên object mới cùng danh sách chưa có bằng chứng. Giữ đối soát cửa sổ 24h của PDIR để khôi phục file tải xong nhưng chưa parse. Run rỗng không phát change. Dọn Raw sau event chỉ tối ưu nếu tranh writer.
- [ ] PDIR chạy độc lập để luôn có dữ liệu dự phòng. Đo giờ có file trước khi đổi lịch `config/pipelines/weather/pdir_now.yaml`. Thử probe nhẹ quanh mốc ra file, chưa thấy file thì reschedule, không dựng lại grid cho mỗi probe. Tránh để khoảng chờ từ phút 20 đến 50 làm chậm file đến phút 21.
- [ ] GSMaP NOW thử `mode=live` có kiểm soát. Compose mặc định `GSMAP_NOW_LIVE_ENABLED=false`. Chế độ Live dùng phút 03/33, sensor 180s, kiểm đến khoảng phút 15 sau slot. Cấu hình trễ 60 phút của catchup không đại diện cho Live. Dùng listing có revision, ưu tiên slot mới rồi bù lỗ. Kiểm mất kết nối, không có file, file đến muộn và phục hồi trong `U/weather_ingest/test_gsmap_live.py`, `test_live_planning.py`, `test_pdir_now.py`. Đo thật khi nguồn khả dụng.

### A3 · Silver nhận Live trước lịch sử

- [ ] Trong `U/weather_ingest/test_changes.py` và `U/silver_weather/test_incremental_runtime.py`, tạo hàng đợi ERA5 cũ, PDIR backfill 2025 và NOW mới. NOW mới phải được xử lý trước, clock đối soát vẫn làm hết lịch sử. Gán ưu tiên theo product **và thời gian hiệu lực**, không theo tên source đơn thuần.
- [ ] Sửa `P/weather_ingest/changes.py`, `P/silver_weather/{incremental_airflow,incremental_runtime}.py`. Đọc ID do asset gửi trước khi list toàn pending, thêm con trỏ pending cho Live và xử lý công bằng phần cũ. Tách batch lịch sử thành phần có giới hạn trước khi giữ writer. Nếu run lịch sử retry còn chặn Live, tách DAG tiêu thụ phần lịch sử với hàng đợi riêng, khóa theo change, chống xử lý đôi. Hai consumer vẫn ghi tuần tự vào cùng bảng. Pool ưu tiên không ngắt được một task đang chạy.
- [ ] Tách chuẩn bị registry khỏi đường chạy lặp bằng kiểm phiên bản schema/config và bootstrap khi thiếu trong `P/silver_weather/runtime.py`. Đo từng bảng audit theo A1. Điều tra lỗi đọc MinIO khi chạy chồng trước khi tăng số writer.
- [ ] Trong `P/silver_weather/{spark_job,incremental,revisions}.py`, kiểm Spark plan và số file thật đã đọc. Đã có lọc delta, ưu tiên đẩy điều kiện source/product/time xuống scan và tái dùng dữ liệu đã materialize khi hai action lặp. Giữ revision thay thế nằm ngoài giờ đích, dependency ERA5, trọng số đã xác minh và DQ. Chỉ thử Spark session chạy lâu nếu khởi tạo còn chiếm tỷ lệ đáng kể.
- [ ] Đối chiếu tập khóa, giá trị, coverage, source refs và quarantine với batch chuẩn. Retry sau commit phải hoàn tất audit/ACK và phát lại event đúng ID, không nhân dòng, không bỏ sót khi nhiều asset đến cùng lúc.

### A4 · Rút ngắn Assessment và Impact, giữ đúng phiên bản

- [ ] Trong `P/gold_basin_flood_assessment/{airflow,runtime,spark_job}.py`, đo khoảng chờ pool và gateway riêng. Tách hai task stage/compute ra khỏi `silver_writer` nếu xác nhận chúng chỉ ghi staging. Dùng pool Spark giới hạn theo tài nguyên worker, giữ `gold_writer` khi công bố. Benchmark gộp hai stage vào một application, giữ receipt phục hồi và so hash 537 kết quả.
- [ ] Khi nhận event, ưu tiên target mới nhất đã đến hạn. Tách đối soát thay đổi muộn sang lượt ngắn có giới hạn, giữ dependency của mưa dư từ đầu đợt, kiểm soát lại trong 24h và có lệnh recompute khi vượt phạm vi. `live_targets` đang trừ 15 phút rồi làm tròn giờ. Nếu tối ưu Silver xong trước phút 15, event mới có thể chưa đủ điều kiện. Thử đánh giá ngay khi đủ dữ liệu, dùng timer cho slot thiếu và late data, kiểm event đến trước và sau hạn.
- [ ] Trong `P/gold_impact/{runtime,accessibility,publish}.py` đo đọc snapshot, `road_context`, truy vấn basin gắn cờ, tính trạng thái đường, tiếp cận, artifact coverage và audit. Hiện đọc ngữ cảnh toàn bộ road ID theo batch 500. Cache hữu hạn ở worker cho ngữ cảnh tĩnh theo graph, scope, road, access, profile, snapshot và phiên bản thuật toán. Xác nhận graph READY trước tái dùng. Tái sử dụng baseline, tính lại ảnh hưởng khi tập cạnh có hướng hoặc chi phí thay đổi. Luôn kiểm được trạng thái toàn mạng kể cả khi một basin hết cờ.
- [ ] Sửa `P/gold_impact/inputs.py` và contract release để ghim set 1h/6h cùng đợt tính với 3h, hoặc lưu một bundle ID trỏ tới bộ set đã audit. Hiện `assessment_set_ids=[set_id]` chỉ ghim 3h và `current_assessment()` từ chối cửa sổ khác. Tách refs bổ trợ khỏi danh sách quyết định. Cùng target, cutoff, snapshot, policy và scope. Thiếu set bổ trợ thì trả lý do, cấm chọn latest riêng. Kiểm trường hợp 1h thay đổi nhưng 3h giữ nguyên, dùng lại kết quả Impact còn hợp lệ khi tạo bundle mới.
- [ ] Test `tests/integration/pipelines/test_gold_{basin_flood_assessment,impact_inputs,impact_publish}.py` và `U/gold_impact/test_release_road_states.py`. B chuyển hết cờ, C còn cờ trên cùng đường, chiều đó vẫn phải né. Báo đóng hết hạn phải kích hoạt tính lại. Lỗi giữa commit và manifest không đưa release dở lên bản đồ.

## 5. Nhánh B · Chọn ngưỡng Live có thể kiểm chứng

### B1 · Chốt sản phẩm, phạm vi và mẫu trước khi tính

Bản [nghiên cứu mùa đã sửa](../../calibration/seasonal-threshold-study-repaired/README.md) dùng ERA5-Land tháng 6–9, CN II, khởi tạo 7 ngày. Đủ P99 cả ba cửa sổ ở 179 basin, P95 mưa dư ở 178 và P95 runoff ở 179. Trên tập 2025 có 89,19% basin–giờ đủ hai tín hiệu. **89,19% là độ phủ đầu vào**, chưa đo được độ chính xác phát hiện lũ. Không lấy một mức mm chung cho cả tỉnh.

| Thành phần Live | Đề xuất đầu tiên | Khi thiếu |
|---|---|---|
| Mưa CURRENT | GSMaP Gauge NOW ưu tiên, PDIR-Now dự phòng ở giờ khớp. Khi chưa truy cập được JAXA, chạy thử riêng PDIR trước | Hiện nguồn thực dùng, giờ hiệu lực, coverage và cờ thiếu. PDIR chỉ hỗ trợ giờ tròn |
| P99 mưa | Phân vị của **tổng mưa** đúng 1/3/6h, từng basin, mùa, sản phẩm và grid. Dùng hiển thị tỷ số, đối chứng với Policy A | Hiện mm nếu có, để trống tỷ số thiếu ngưỡng |
| P95 mưa dư | Tính lại chuỗi SCS–CN từ mưa đúng nguồn, tích lũy theo đợt, lấy hiệu mưa dư rồi cộng 3h. V1 dùng CN II như replay | Mất khởi tạo, thiếu CN hoặc nguồn trộn chưa kiểm chứng thì thiếu tín hiệu tương ứng |
| P95 runoff bề mặt | Dùng thử GFS SSRUN đã chuẩn hóa, cùng cách chọn cycle và lead khi fit và suy luận. Ghi rõ nguồn mô hình | ERA5-Land phù hợp hồi cứu nhưng đến trễ. IFS `runoff` tổng không thế trực tiếp `surface_runoff` |
| Q33/Q67 | Bản CN động dùng mẫu độ ẩm có trước đợt, cùng sản phẩm, độ sâu, mùa và cutoff. Khóa CN trong đợt | Ghi lý do nếu quay về CN II. Chỉ dùng bộ mưa dư CN II tương thích khi có |

- [ ] Tạo `tools/calibration/live_inventory.py` và `tests/unit/test_live_inventory.py`. Xuất CSV các cột `basin_id,product,grid,year,month,slot_phase,expected,received,usable,complete_3h,warmup_ok,as_of_proven`. Bao cả giờ trống, lỗi và ngày giao tháng. Kiểm snapshot Silver và Bronze trước khi tải bổ sung.
- [ ] Lấy mẫu mùa mưa nhiều năm theo batch lịch sử có giới hạn, tách PDIR, NOW và GFS. Pilot PDIR 12h có 2.148 dòng/179 basin và mẫu GFS một target xác nhận kỹ thuật ban đầu. [Biên bản và code pilot](../../calibration/live-source-readiness.md). Chỉ tải tiếp lịch sử khi đo được dung lượng, thời gian và quyền truy cập từng nguồn.
- [ ] Tách rõ dữ liệu lịch sử của sản phẩm dùng fit phân phối và dữ liệu đủ bằng chứng thời điểm phát hành/ingest để kiểm as-of. Không ghi lùi `available_at` của backfill. Khi chỉ có lịch phát hành ước tính, ghi rõ mô phỏng. Không báo thời gian báo trước thực đo từ dữ liệu đó.

### B2 · Nguồn runoff và độ ẩm kịp giờ

Trên mẫu khô 14/12/2026, hai cycle GFS đều phủ 179 basin cho cửa sổ 3 giờ.
Cycle 18Z ngày trước kịp hạn `03:15Z` theo mốc index NOAA. Cycle mới hơn
00Z trễ hạn. [Chi tiết phép thử và cách chạy lại](../../calibration/live-source-readiness.md#đối-chiếu-gfs-cho-cùng-cửa-sổ-3-giờ).

Luồng SSRUN từ nguồn đến Silver đã chạy thử với cycle 18Z ngày 13/12/2026.
Bronze ghi 12 slice và Silver xử lý một manifest, ghi đủ runoff theo giờ
cho 179 basin. Gold Operational v3 đã kiểm tra ở staging và chọn được cycle
này cho cả ba cửa sổ. Công cụ kiểm kê và hiệu chỉnh P95 đã chạy với snapshot
thật, nhưng một cycle chưa đủ để tạo bộ ngưỡng. [Runbook GFS](../../runbooks/gfs_surface_runoff.md) · [Kết quả Gold và hiệu chỉnh](../../calibration/gfs-runoff-live.md)

- [ ] Mở rộng `tools/calibration/{probe_noaa_surface_flux,pilot_gfs_basin_runoff}.py` cho nhiều cycle mưa và khô. Kiểm archive, độ trễ, đổi lưới, coverage, reset tích lũy, sai số và chi phí tải. Chốt quy tắc chọn cycle có đủ các bước cho cửa sổ, đã phát hành và nhận trước cutoff, ưu tiên cycle mới nhất đủ điều kiện. Không trừ hai cycle khác nhau.
- [ ] Khi đạt, tạo `config/pipelines/weather/gfs_surface.yaml`, `P/weather_ingest/providers/gfs_surface.py`, `airflow/dags/gfs_surface_ingest.py`. Mở rộng `P/weather_ingest/{models,runtime,grids,subset,parsers,quality}.py` và đăng ký metadata. Đọc theo byte range, xác minh record, giữ cycle, lead, stepRange, phiên bản lưới và thời điểm khả dụng. Cắt theo AOI thủy văn Sơn La. Lưới Gaussian dùng biên cell theo vĩ độ thực.
- [ ] Sửa `P/silver_weather/{normalize,incremental,weights,quality}.py` và cấu hình Silver. SSRUN theo giờ bằng hiệu hai tích lũy cùng gốc hoặc dùng thẳng record một giờ. Thiếu bước trước hoặc hiệu âm ngoài dung sai thì giữ thiếu kèm DQ. SOILW 0–10 cm có mã level riêng. Giữ provenance `model_run_time` khi đưa dự báo đã có trước cutoff vào đánh giá hiện tại.
- [ ] Sửa `P/gold_basin_flood_assessment/{inputs,scoring,runtime,models}.py` cho nguồn và selector mới. Hiện `operational_sources()` chỉ chọn ERA5-Land cho surface runoff và bộ lọc độ ẩm hardcode ERA5 layer 1. Test `U/weather_ingest/test_gfs_surface.py`, `U/silver_weather/test_normalize.py`, `U/gold_basin_flood_assessment/test_inputs.py` với f006 → f007 reset, cycle đến muộn và 179 basin. Nếu pilot không đạt, giữ kết quả thiếu runoff, theo dõi mưa riêng.

### B3 · Hiệu chỉnh offline và kiểm chứng độc lập

- [ ] Tạo `tools/calibration/live_profiles.py` và `config/pipelines/gold/assessment_evaluation.yaml`. Dùng lại `tools/calibration/{policy_a_signals,select_policy_a,compare_seasons}.py`. Định danh profile bằng nguồn, sản phẩm, lưới, chính sách revision/cycle, pha thời gian, cách tách đợt, CN, mùa, basin version, đơn vị và thuật toán. Đối với mưa dư phải kiểm cả nguồn trong warm-up. Chưa đủ mẫu cho chuỗi trộn thì đánh dấu thiếu tham chiếu, không ghép các ngưỡng đơn nguồn.
- [ ] So sánh khởi tạo 48h hiện tại với 168h và điều kiện khô nghiêm ngặt với ứng viên hồi cứu ≤ 0,20 mm mỗi giờ, ≤ 0,80 mm trong 6h. Live hiện dùng sáu giờ bằng 0 và không áp dụng `retrospective_dry_gap`. Không biến giờ thiếu thành khô. Chọn theo độ phủ, độ ổn định và kết quả trên tập chọn mô hình. Dùng cùng cấu hình khi vận hành.
- [ ] Ban đầu thử gộp 6–9 theo giờ Việt Nam, so chia đầu/giữa/cuối mùa. **Muốn chạy cả năm** phải lấy thêm mẫu các tháng còn lại, thử gộp/nhóm riêng và kiểm định tương tự. Ngoài thời gian được phê duyệt, trả `OUT_OF_SEASON` hoặc thiếu reference. Ví dụ tháng 12 không áp ngưỡng 6–9. Chọn năm sau B1, ưu tiên fit ít nhất hai mùa, một mùa chọn cấu hình, một mùa giữ riêng. Nếu dùng lại 2022–2025 để đối chiếu, ghi rõ 2025 đã từng được xem. Dành đợt chưa dùng cho xác nhận cuối. Tách nguyên trận trên toàn bộ basin và giữ khoảng đệm để tránh rò rỉ.
- [ ] Dùng gate khởi đầu của `select_policy_a.py` để so thử nghiệm. Tối thiểu 240 cửa sổ, 10 đợt độc lập, 10 mẫu đuôi từ ít nhất 3 đợt, coverage 75%, phân vị dương hữu hạn. Đây là gate mẫu tham chiếu. Kiểm cả độ ổn định giữa các năm và tỷ lệ mẫu bằng ngưỡng. Lúc đánh giá hiện hành yêu cầu coverage thời tiết ≥ 80% và CN ≥ 95% theo YAML. Không hạ gate nhằm đủ 179 dòng đẹp.
- [ ] Xuất `live-inventory.csv`, `live-selection.json`, `live-frozen-thresholds.json`, `live-held-out.json` và báo cáo theo profile. Ghi hash, snapshot, nhãn, số mẫu, đợt, tỷ lệ đủ 2/1/0 tín hiệu, tải cảnh báo, số đợt bắt được và thứ hạng basin. Với nhãn đủ tin cậy so P99, CN II, CN động, CN + runoff. Gộp tin trùng trận, giờ không có tin để chưa gán nhãn. Không tính lỗi báo giả trên toàn bộ khoảng chưa có nhãn.
- [ ] Trước khi mở tập giữ riêng, chốt tiêu chí chấp nhận và phạm vi áp dụng trên tập chọn. Lưu biên bản quyết định kèm phiên bản. Thiếu nhãn, mất ổn định hoặc nguồn chưa qua kiểm chứng thì giữ `experimental`, chạy đối chiếu nội bộ. Dự kiến ghi `gold.model_evaluation` khi chuẩn hóa job đánh giá. [Chi tiết job](2026-12-07-gold-assessment-evaluation.vi.md).

### B4 · Công bố và ghim trong DAG hiện có

- [ ] Mở rộng `P/gold_scs_cn_reference/{models,seasonal,runtime,airflow}.py`, `src/flashflood_data/shared/gold_scs_cn_reference_tables.py` và `docs/schema_contract/data.md` cho loại `operational_v1`. Giữ nguyên cách đọc `seasonal_era5_v1`. Chế độ mới kiểm checksum, thời điểm fit/chọn/kiểm chứng, cấu hình vận hành và profile. Một set có thể chứa nhiều profile với khóa rõ ràng. Dùng DAG reference chạy khi chốt phiên bản, không fit lại mỗi lần mưa đến.
- [ ] Mở rộng `P/gold_basin_flood_assessment/{runtime,seasonal,config,policy_a,scoring}.py` để đọc bộ operational đã audit từ `gold.basin_scs_cn_reference`. Hiện có chặn rõ `retrospective` và ERA5 ở cả reader, writer. Giữ chặn cho bộ cũ. Ghim ID mới trong `config/pipelines/gold/basin_flood_assessment.yaml` sau nghiệm thu. Không kết hợp hai bộ từ JSON và Iceberg trong cùng lần đánh giá.
- [ ] Kiểm `published_at ≤ as_of_time`, kỳ lựa chọn kết thúc trước dữ liệu dùng tính, mùa địa phương, phiên bản CN và profile chính xác. Lưu ref ID, tỷ số, phiên bản, lý do thiếu, cutoff và nguồn. Không thay thế bản cũ tại chỗ. Khi rollback, ghim lại ID đã duyệt còn tương thích hoặc tắt lịch.
- [ ] Test `U/gold_scs_cn_reference/test_seasonal.py` và `U/gold_basin_flood_assessment/{test_policy_a,test_storm_scoring}.py`. Có đủ hai tỷ số 3h thì 0/1/2 tín hiệu ≥ 1 tương ứng `NOT_FLAGGED`, `MONITOR`, `PRIORITY_REVIEW`. Một tín hiệu giữ `PARTIAL`. Thiếu cả hai tín hiệu giữ `NO_DATA`. P99 là chỉ báo đối chiếu. Impact dùng một quyết định CURRENT 3h. Policy mô phỏng của đồ án cho phép dùng ngưỡng `experimental` khi dữ liệu gốc và phân loại đều `OK`. Policy nghiêm ngặt yêu cầu thêm `validated`. Báo đóng đường hiện trường có căn cứ riêng.

## 6. Nhánh C · Từ release thật tới web

### C1 · Serving và hợp đồng đọc

**Tiến độ 13/12/2026.** FastAPI đã đọc được release thật qua Trino, trả GeoJSON
179 basin và chi tiết theo cùng `release_id`. Đã triển khai discovery Live có
`NO_DATA` và bắt đầu dùng pin của release khi đọc dữ liệu hồi cứu.
[Cách chạy và kết quả kiểm](../../runbooks/dashboard-release-smoke.md).

Bắt đầu với target `2025-07-26T19:00:00Z` (02:00 ngày 27/07 tại Sơn La). Log `publish_release` ghi generation 2, release `risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51`. Chỉ dùng làm fixture hồi cứu sau khi kiểm các pin. Nếu mất snapshot thì tái tạo có kiểm soát, ghi release mới và lưu nguyên lý do thay đổi.

```sql
SELECT release_id, run_mode, product_view, target_times, generation,
       graph_version, input_snapshot_refs, output_snapshot_refs, coverage_summary
FROM lakehouse.meta.risk_release_manifest
WHERE status = 'PUBLISHED'
  AND release_id = 'risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51';
```

- [ ] Kiểm từng snapshot được tham chiếu, graph READY, checksum coverage, 179 khóa basin duy nhất và từng chiều đường. Báo theo version số basin có CN, dân số, mapping facility, đường, crossing, điểm nối và tuyến cơ sở tới từng nhóm đích. Thiếu coverage để unknown. Ghi lại kết quả thành `docs/runbooks/dashboard-release-smoke.md`.
- [ ] Tạo `src/flashflood_data/serving/app.py`, `serving/impact/{repository,api}.py`, `serving/weather/{repository,api}.py` trong cùng package, `infra/docker/serving/Dockerfile` và service API trong `compose.yaml`. Dùng FastAPI/Uvicorn, Pydantic, Trino client và driver Neo4j nội bộ. Health/readiness, timeouts, phân trang, truy vấn tham số hóa và giới hạn kích thước. Không chuyển credential xuống browser.
- [x] API discovery chọn theo scope, mode và product, ưu tiên target mới nhất rồi generation mới nhất của **cùng target**. Release sửa giờ cũ không làm lùi màn hình. Phản hồi kèm ID, target, cutoff, versions, thời điểm công bố, hạn dùng, coverage và trạng thái. Có thể truy vấn một release cụ thể theo ID.
- [ ] Dùng `src/flashflood_data/serving/routing/release.py` làm adapter cho API tuyến. Bổ sung lựa chọn thời gian/khoảng cách, baseline, giải thích vì sao né, trạng thái hết hạn và điểm chọn trên bản đồ có khoảng cách snap rõ. Quá xa điểm nối thì yêu cầu chọn lại. Hiện compare trả `OK` hoặc `NO_VERIFIED_ROUTE` kèm `is_stale`. Phân biệt chưa biết phạm vi, thiếu xác minh và không có đường trong phạm vi. Route dùng toàn mạng, filter bản đồ không giới hạn đường tìm.
- [ ] Viết `tests/integration/pipelines/test_dashboard_release.py` và `test_release_routing.py`. Mở release A, công bố B giữa chừng, kiểm mọi request ghim A vẫn trả A. Trường hợp snapshot thiếu, KG lỗi, checksum sai hoặc hết hạn không tự thay bằng dữ liệu hiện tại. [Plan API](2026-12-07-serving-release-dashboard.vi.md)

| API dự kiến | Dữ liệu trả về |
|---|---|
| `GET /api/v1/impact/releases/latest` | Discovery, `NO_DATA` hoặc `STALE` khi thích hợp |
| `GET /api/v1/weather/latest` | Mưa Silver theo sản phẩm/giờ/coverage, ID snapshot đã audit, thời điểm nhận. Dùng evidence chọn slice/revision trong manifest, tránh lấy MAX trên các bản song song |
| `GET /api/v1/live/provisional` | Kết quả tạm còn hiệu lực trong Redis theo scope, sản phẩm, target và ID |
| `GET /api/v1/live/events` | SSE báo `provisional.updated` hoặc `release.published`, kèm ID và ngữ cảnh để web tải đúng bản |
| `GET /api/v1/map/layers/{layer}` | GeoJSON theo phiên bản, bbox và mức zoom. Bắt đầu bằng 179 basin, tải sông, đường, cầu và công trình theo vùng nhìn |
| `GET /api/v1/impact/basins/{basin_id}` | 1/3/6h đã ghim, trạng thái đợt, CN và nguồn, ngưỡng, dân cư, công trình, tiếp cận, cờ thiếu |
| `GET /api/v1/impact/explain` | Đường dẫn evidence và quan hệ Neo4j theo đúng graph_version, giới hạn hop. Khi graph tạm lỗi trả refs đã lưu và gắn nhãn thiếu giải thích |
| `POST /api/v1/routes` | Điểm đầu, đích hoặc nhóm đích, release, target, profile, metric, chặng có hướng, chi phí, route thay thế, địa hình, cảnh báo |
| `GET /api/v1/replays`, `GET /api/v1/replays/{run_id}/slots` | Sự kiện đã chuẩn bị, timeline, release và độ phủ từng slot |

### C2 · Dashboard dùng chung

**Tiến độ.** `dashboard-web` đã có bản đồ 179 basin, chọn giờ trong release,
chú giải, đánh giá 1/3/6 giờ theo snapshot đã ghim, chi tiết phơi nhiễm và
discovery Live mỗi 30 giây. Mốc demo hiện là một release hồi cứu. Các phần mở
rộng gồm catalog/timeline Replay, lớp địa danh và mạng sông, giải thích KG,
định tuyến trên bản đồ và cập nhật qua SSE. [Cách chạy web](../../../web/dashboard/README.md).

- [ ] Tạo `web/dashboard/package.json`, `src/api/client.ts`, `src/state/context.ts` và `src/App.tsx` trong thư mục dashboard. Context bao gồm mode, scope, target, release, product, slot và ID mưa mới. Khi đổi mode hoặc target, hủy request cũ và bỏ phản hồi trễ. Cache hình học theo phiên bản. Thử discovery với polling và ETag trước khi nối SSE theo E4. Chỉ đổi release sau khi đã tải đủ phần bắt buộc.
- [ ] Tạo `src/features/{overview,basins,impact,routing,replay}/`. Overview có bản đồ, địa danh, chú giải và số basin theo mức, gồm nhóm thiếu dữ liệu. Basin có chuỗi mưa, CN, runoff, tỷ số P99, 2 tín hiệu Policy A và giải thích mức. Impact có quan hệ thượng/hạ lưu, cơ sở, dân cư, đường, cầu và tiếp cận trước/sau. Routing có đường cơ sở, đường tránh, tuyến ít dốc khi có, thời gian, quãng đường, tỷ lệ vùng núi và coverage DEM. Phân biệt né theo mô hình, đóng đã xác nhận và giả lập.
- [ ] Thêm `web/dashboard/tests/release.spec.ts` kiểm 179 basin, hai đồng hồ, map và chart cùng release, đổi mode khi request còn chạy, dòng partial, mất mạng, lỗi Neo4j và hủy tuyến cũ sau khi đổi target. Hiện rõ công cụ nghiên cứu, phơi nhiễm tiềm năng và giới hạn dữ liệu.
- [ ] Đóng gói frontend thành service web. Bổ sung profile Compose cho API/web, healthcheck, lệnh up/down tương ứng và tài liệu cấu hình. Đo lần mở đầu và lần đọc cache cho map, chi tiết, explain và route. Mục tiêu thử p95 khi cache nóng ≤ 2s cho map/chi tiết và ≤ 5s cho route. Benchmark trước khi thêm kho phục vụ khác.

### C3 · Historical Replay nhiều slot

- [x] Thêm `src/flashflood_data/shared/gold_replay_tables.py`, đăng ký trong `storage/iceberg_schemas.py` cùng package. Tạo `P/gold_flood_replay/{models,runtime,airflow}.py` và `airflow/dags/gold_flood_replay.py`. Ghi `gold.flood_replay_run` và `gold.flood_replay_slot` theo [contract](../../schema_contract/data.md). Run ID xác định từ event revision, khoảng, bước, policy và các phiên bản nguồn.
- [ ] Chọn một event Silver có bằng chứng, ưu tiên đợt 26–27/07/2025 nếu đủ chuỗi và mapping. Chọn khoảng trước, trong và sau trận. Tách giờ báo cáo, giờ sự kiện và giờ mưa. Chuẩn bị warm-up trước slot đầu. Dùng runtime Assessment/Impact theo batch, reuse set và release tương thích, ghi refs từng slot. Lưu thời hạn giữ snapshot/graph và kiểm lại trước khi đánh dấu READY.
- [ ] Mở `src/flashflood_data/serving/replay/{repository,api}.py`. Khi Play chỉ đọc slot đã vật chất hóa. Slot thiếu trả `PARTIAL` hoặc `NO_DATA`. Không lấy lại tuyến của giờ trước. Hạ tầng hiện đại dùng minh họa cho quá khứ phải ghi rõ năm. Hồi cứu và mô phỏng as-of phân biệt trong cả URL và dữ liệu.
- [ ] Test `tests/integration/pipelines/test_gold_flood_replay.py` và `web/dashboard/tests/replay.spec.ts`. Tua, dừng, đổi vận tốc và mở lại slot sau khi Live có bản mới. Mọi ID và kết quả trên slot cũ phải giữ nguyên. [Plan Replay](2026-12-07-gold-flood-replay.vi.md)

Đã nối DAG công bố timeline hồi cứu, API đọc snapshot và bộ điều khiển phát lại trên web. Chế độ `fill_missing` dùng release mốc để chọn cấu hình, tìm release tương thích và gọi lại Assessment/Impact cho giờ thiếu theo batch. Replay dùng GSMaP Standard ưu tiên, ERA5-Land dự phòng cho cả cửa sổ và đoạn khởi tạo. PDIR-Now dành cho Live. Giờ không đủ tín hiệu hiển thị thiếu dữ liệu. Các phần còn lại của C3 gồm mô phỏng operational as-of và chính sách giữ snapshot. [Runbook Historical Replay](../../runbooks/historical-replay.md)

## 7. Nhánh D · Nghiệm thu vận hành

### D1 · Chạy thử theo giờ

Lượt shadow 10:00 ngày 14/12/2026 đã tính xong 537 dòng trong staging.
GSMaP NOW đủ mưa cho 179 basin, còn thiếu runoff bề mặt tại giờ đích và bộ
ngưỡng operational. [Kết quả, snapshot và lệnh chạy lại](../../calibration/live-source-readiness.md#phép-thử-live-ngày-14122026).

- [ ] Chạy Shadow bằng request operational có cutoff tường minh và mã phạm vi thử riêng. Không đưa release thử vào discovery Live. Kiểm 179 basin × 3 cửa sổ tại một target, đối chiếu profile và ref ID, trạng thái thiếu, đường theo chiều, version graph và evidence. Kiểm cả mưa chính quay lại sau dự phòng, mưa đến muộn, sửa giờ cũ và Live không đủ mẫu ngoài mùa.
- [ ] Chỉ sau B4, kiểm tra các file `config/pipelines/gold/{basin_flood_assessment,impact}.yaml` và các cờ môi trường thực tế trong container. Bật Assessment trước, đối chiếu nhiều lượt, sau đó bật Impact. Xác nhận Airflow đã parse lịch, DAG được unpause và đăng ký asset. Reconcile Impact hiện là 15 phút, hạn mặc định 120 phút hoặc sớm hơn khi evidence đường đổi. Khi mất event, chạy đối soát và kiểm không tạo trùng release.
- [ ] Kiểm khôi phục sau dừng Docker, timeout MinIO, xung đột commit, mất JAXA, PDIR đến chậm, đổi graph và báo đóng đường hết hạn. Tắt hai lịch nếu phát hiện sai profile hoặc thiếu lineage. Giữ release trước có nhãn tuổi dữ liệu, không tự mở đường. Kiểm số liệu mục 3, lưu báo cáo trước/sau.

### D2 · Hoàn thiện nhịp 30 phút và dự phóng

**GSMaP NOW** cung cấp cửa sổ 60 phút dịch 30 phút theo adapter hiện tại. Gold chỉ nhận `:00`. Các chỗ chặn nằm ở `live_targets`, `AssessmentRequest`, `operational_weather_rows` và `_weather_by_hour`. Tăng tần suất chạy DAG không tạo thêm mốc đủ điều kiện.

- [ ] Giữ nhịp NOW nửa giờ ở Silver. Đối với mưa 3h kết thúc 11:30, cộng ba khoảng 08:30–09:30, 09:30–10:30, 10:30–11:30. Duy trì hai chuỗi `:00` và `:30` độc lập cho SCS–CN. Cấm cộng sáu quan sát 1h chồng nhau. Đánh giá lại ngưỡng theo pha hoặc chứng minh có thể gộp. PDIR theo giờ không lấp được `:30`.
- [ ] Chỉ phát mức đầy đủ cho `:30` khi có runoff đúng khoảng hoặc một mô hình thay thế đã hiệu chỉnh riêng. Khi thiếu, cho xem mưa nửa giờ và chỉ báo đủ điều kiện, ghi giờ đánh giá đầy đủ gần nhất. Không dịch runoff giờ tròn 30 phút hoặc chia đôi một cách ngầm định. Test đối chiếu hai chuỗi trong `U/gold_basin_flood_assessment/test_half_hour.py`.
- [ ] Mở nhánh PROJECTED trong `P/gold_basin_flood_assessment` và cấu hình IFS. Ghim cycle đã có ở cutoff, lead, nguồn và giờ hiệu lực. Không trộn các cycle để đủ cửa sổ. Chọn riêng profile mưa dự báo, chỉ dùng biến có đúng nghĩa và đã kiểm chứng. Khi mới đủ mưa, hiện biểu đồ dự phóng với giới hạn. Đánh giá thêm theo lead và khóa phiên bản trước khi mở Impact dự phóng có context riêng. Test `test_projected.py` với cycle mới chưa phát hành và khi xem lại forecast cũ.
- [ ] Đóng phạm vi cuối bằng kiểm thử tách CURRENT, PROJECTED, Replay và What-if. Kịch bản đóng cầu do người xem giả lập không ghi đè báo cáo thực địa. Nếu thêm nút báo đường thật, xác thực người gửi, giữ evidence và lịch sử duyệt, đẩy vào `road_status_ingest`. Chỉ coi là thay đổi chung sau khi publish.

## 8. Nhánh E · Streaming cho Live

Kafka là kênh chung cho sự kiện thời tiết. Redis chạy **container riêng** trong Compose, trên mạng nội bộ với worker và FastAPI. Redis giữ trạng thái tính nhanh và bản tạm có TTL. PDIR và GSMaP NOW dùng worker Python. OpenWeather dùng Spark Structured Streaming và có ledger SQLite riêng cho các phiên và quota. MinIO giữ payload, Kafka giữ sự kiện để đọc lại và Iceberg giữ kết quả đã audit phục vụ truy vấn và Replay.

```mermaid
flowchart LR
    Sources["PDIR-Now · GSMaP NOW"] --> Collector["Collector"]
    OpenWeather["OpenWeather khi có phiên theo dõi"] --> Collector
    Collector --> MinIO["MinIO · payload và receipt"]
    Collector --> Kafka["Kafka · sự kiện có tham chiếu file"]
    Kafka --> Worker["PDIR và NOW · worker Python"]
    Kafka --> Spark["OpenWeather · Spark Structured Streaming"]
    Kafka --> Bridge["Cầu nối · yêu cầu xử lý theo lô"]
    Bridge --> Airflow["Airflow · Raw → Bronze → Silver → Gold cho nguồn đánh giá"]
    Bridge --> Archive["Airflow · OpenWeather archive Raw → Bronze và Meta"]
    Worker --> Redis["Redis · kết quả PROVISIONAL"]
    Spark --> Redis
    Airflow --> Iceberg["Iceberg · manifest PUBLISHED"]
    Archive --> ArchiveTables["Iceberg · Bronze và Meta OpenWeather"]
    Redis --> API["FastAPI · đọc kết quả và phát SSE"]
    Iceberg --> API
    API --> Dashboard["Dashboard Live"]
```

| Bước | File dự kiến | Trách nhiệm |
|---|---|---|
| E1 | `compose.yaml`, `infra/docker/live/Dockerfile`, `config/pipelines/weather/live_streaming.yaml`, `src/flashflood_data/live/events.py`, `collector.py` cùng package | Chạy collector, Kafka và Redis riêng. Kiểm file, trả receipt và phát sự kiện |
| E2 | `src/flashflood_data/live/airflow_bridge.py`, `P/weather_ingest/{airflow,runtime}.py` | Đưa đúng file vào DAG nguồn hiện có, chạy lại được khi gửi event trùng |
| E3 | `src/flashflood_data/live/{worker,state}.py`, `src/flashflood_data/serving/live/{repository,api}.py` | Tổng hợp theo basin, kiểm coverage, lưu bản tạm, trả kết quả qua API |
| E4 | `src/flashflood_data/serving/live/notifications.py`, `src/flashflood_data/serving/app.py`, `web/dashboard/src/state/context.ts` | Thông báo bản tạm và release, đồng bộ map, chart, tác động và route |
| E5 | `src/flashflood_data/live/{openweather,monitoring,openweather_stream}.py`, `config/pipelines/weather/openweather.yaml`, `airflow/dags/openweather_forecast_archive.py` | Mở phiên, giữ quota, xử lý forecast bằng Spark, cập nhật web qua Redis và lưu Bronze/Meta theo batch |

### E1 · Thu thập một lần và phát sự kiện

- [ ] Dựng Compose profile `live` có Kafka với volume, Redis riêng có TTL và giới hạn bộ nhớ, các service Python, healthcheck và kết nối qua tên service. Dùng fixture PDIR để chạy thử, sau đó dùng provider sẵn có trong `P/weather_ingest/providers/` cho PDIR và GSMaP NOW. Chọn nhịp phát hiện dựa trên mốc file thực sự sẵn sàng và giới hạn truy cập nguồn.
- [ ] Lưu payload đã cắt AOI và kiểm checksum vào MinIO. Giữ định danh, dấu vết nguồn và phiên bản bố cục để DAG xử lý theo cùng contract Raw. Ghi receipt bền vững rồi phát sự kiện Kafka. Trường hợp ghi MinIO xong nhưng Kafka lỗi, gửi lại từ receipt khi khôi phục. Payload còn được giữ khi Airflow chưa xác nhận tiếp nhận. Quy trình hết hạn Raw tiếp tục dựa trên lifecycle.
- [ ] Sự kiện `weather.payload.ready.v1` mang `event_id`, `source_id`, `product`, `scope_id`, `window_start`, `window_end`, `provider_revision`, `available_at`, `asset_id`, `payload_uri`, `payload_format` và `sha256`. Với forecast giữ thêm cycle hoặc giờ phát hành. Có thể dùng `event_id = SHA256(canonical_json([source_id, product, scope_id, asset_id, provider_revision, sha256]))` với schema v1. Khóa Kafka theo source/product/scope. Xử lý revision theo quy tắc từng nguồn và đối chiếu checksum, timestamp Kafka chỉ dùng để đo.
- [ ] Test `tests/unit/live/test_collector.py` với cùng file đến hai lần, cùng slot có revision mới, checksum sai và lỗi Kafka sau upload. Cùng nội dung và phiên bản dùng lại event ID, revision mới có thể phát event mới, receipt đã có phải gửi lại được.

### E2 · Nối Kafka với Airflow

- [ ] Tạo hai consumer group độc lập cho worker Live và cầu nối Airflow. Cầu nối trigger DAG hiện có với `run_id` xác định từ event hoặc danh sách event đã sắp xếp. Truyền URI manifest trong `conf`. Nếu lệnh trigger timeout, kiểm đúng run ID trước khi thử lại. Xác nhận offset sau khi Airflow nhận run. Đối soát receipt với trạng thái run để phục hồi lần xử lý lỗi sau khi đã nhận.
- [ ] Thêm chế độ `ingest_manifest` trong factory DAG để kiểm checksum và đăng ký cùng payload. Dùng lại Raw inventory, Bronze parser, DQ, quarantine, event Bronze → Silver và các writer hiện có. Khi collector sở hữu cửa sổ Live của nguồn, cấu hình lịch ingest của nguồn để cùng cửa sổ chỉ có một nơi tải. Giữ trigger lịch sử, repair, đối soát lỗ và khả năng chuyển quyền thu thập về lịch cũ qua cấu hình.
- [ ] Xác nhận tính tương đương với lối tải hiện có trên một fixture PDIR và một fixture NOW. Kiểm tập cell, DQ, revision, amount theo từng basin và sự kiện Silver. `tests/integration/pipelines/test_live_weather_handoff.py` kiểm trigger trùng, retry sau ghi Raw và catchup gặp slot vừa ingest.

### E3 · Tính nhanh và ghi Redis

- [ ] Nạp trọng số grid–basin đã xác minh theo grid version, basin version và AOI. Dùng lại quy tắc chuẩn hóa và coverage hiện có. Tổng hợp bằng trọng số hợp lệ và xuất tỷ lệ diện tích hợp lệ. Khi thiếu trọng số tương thích hoặc coverage dưới ngưỡng chất lượng thì ghi trạng thái thiếu. Kiểm giá trị và coverage với Spark trên cùng input, gồm ô thiếu, đổi lưới và hai pha NOW.
- [ ] Công bố đầu tiên bản `PROVISIONAL` của mưa theo basin. Mỗi bản có ID xác định, scope, product, target, refs tới event và revision, checksum, phiên bản trọng số, coverage, `generated_at` và `expires_at`. Worker ghi bản đầy đủ và cập nhật con trỏ latest theo target/revision trong một thao tác nguyên tử. Ghi xong mới gửi tín hiệu cho FastAPI. Khi Redis bị mất, khôi phục từ sự kiện còn giữ và bản công bố gần nhất.
- [ ] Bổ sung mưa dư, runoff và Policy A khi có đầu vào cùng bộ ngưỡng khớp B4. Dùng chung scoring của Gold và khôi phục trạng thái đợt mưa khi revision cũ thay đổi. Giữ IFS/GFS theo cycle, giữ các pha NOW riêng theo D2. Chỉ thêm Impact nhanh nếu đo đạt và đối chiếu đúng với Gold. Route sơ tán sử dụng release đã công bố còn hiệu lực, với trạng thái và coverage của đúng chiều đường.
- [ ] Test `tests/unit/live/test_worker.py` với revision cũ đến sau revision mới, thiếu ô, hết TTL, restart và công bố cùng event hai lần. Sau khi cache hụt, API trả bản đã audit gần nhất có nhãn tuổi dữ liệu hoặc trạng thái thiếu dữ liệu.

### E4 · Phát thông báo và đối soát với Gold

- [ ] FastAPI gửi SSE `provisional.updated` sau khi bản tạm đã đọc được qua API. Một tác vụ nền kiểm `meta.risk_release_manifest` qua Trino theo chu kỳ 5s và phát `release.published` khi thấy manifest `PUBLISHED` mới. Kiểm theo nhóm scope/mode/product, dùng `release_id` để chống thông báo trùng, chạy kiểm tra lại khi khởi động. Asset `impact_release_published` đã có trong Airflow và có thể làm tín hiệu đánh thức sớm. Manifest xác nhận bản đã công bố.
- [ ] SSE gửi ID, target và context. Khi kết nối lại, frontend gọi API discovery và tải lại con trỏ mới. Khi xem Live, chỉ thay bằng release phù hợp mode, scope, product và target. Kiểm input refs để phân biệt release đã xử lý revision đang xem với release cũ. Nếu một revision mới còn chờ, hiển thị mưa tạm song song với giờ đánh giá đã kiểm. Web tải đủ map, assessment và impact theo cùng release rồi đổi context một lượt. Kết quả sửa giờ cũ cập nhật đúng giờ đó. Replay và What-if giữ ID đã ghim.
- [ ] Test `web/dashboard/tests/live.spec.ts` và `tests/integration/pipelines/test_live_release_notifications.py` với file mới, Gold công bố sau worker, hai revision cùng giờ, release giờ cũ đến muộn, SSE reconnect, Redis restart và Gold publish lỗi. Đo `provider_ready_at → detected_at → kafka_at → cached_at → rendered_at`, cùng `published_at → sse_sent_at → rendered_at`. Mục tiêu 60s áp dụng trước hết cho lớp mưa tạm, với hay không có backfill đều đo riêng theo mục 3.

### E5 · OpenWeather theo nhu cầu

- [ ] Bật thủ công cho basin cần theo dõi trước. Sau thử nghiệm, chỉ tự mở phiên dựa trên mức ưu tiên từ release đủ điều kiện. Giữ ngân sách, lịch gọi và phiên theo dõi trong SQLite. Mỗi forecast revision theo điểm được lưu Raw và phát receipt Kafka trỏ đến JSON trong MinIO. Lịch gọi theo cadence thực tế và quota đã xác minh.
- [ ] Dùng Spark Structured Streaming kiểm và chuẩn hóa forecast rồi ghi Redis có TTL. FastAPI phát SSE sau khi Redis ghi xong. Web hiện dự báo tại điểm, giờ phát hành nếu có, giờ hiệu lực và hạn dùng. Các lớp nguy cơ, tác động và định tuyến tiếp tục theo release Gold.
- [ ] Gom Raw receipt và audit vào DAG `openweather_forecast_archive` để ghi Bronze/Meta theo batch. Chỉ mở Silver theo basin sau khi sampling và coverage đạt. Gold forecasting thử nghiệm cần hiệu chỉnh riêng. Kiểm quota, chia sẻ điểm, hết hạn, phát lại và thứ tự revision. [Plan OpenWeather](../../FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md) · [Schema](../../schema_contract/data.md)

## 9. Kiểm thử và bằng chứng bàn giao

Đã chạy ngày 12/12 trên môi trường Python local, chưa khởi động lại Docker.

| Lệnh | Kết quả |
|---|---|
| `.venv/bin/python -m pytest tests/unit -q -rs --disable-warnings` | 1.580 đạt, 5 bỏ qua do thiếu PySpark, 1 lỗi ở `tests/unit/test_makefile.py:62` |
| `.venv/bin/python -m pytest tests/contract -q --disable-warnings` | 227 đạt, 11 bỏ qua |

- [ ] Sửa test Makefile so tập profile của `lakehouse-all-up` và `lakehouse-all-down` thay vì bắt chuỗi cũ thiếu `--profile kg`. Giữ kiểm tra down không xóa volume/image. Bổ sung profile web khi có. Chạy lại unit, contract, các test bỏ qua trong môi trường Spark/Airflow phù hợp và test tích hợp với stack tách biệt.
- [ ] Mỗi bước lưu kết quả bằng commit riêng theo phạm vi khi triển khai. Đính kèm mốc đo, dữ liệu đầu vào, snapshot, output, diff chỉ số và cách quay lại. Giữ log mẫu đã lọc thông tin nhạy cảm. Không thay đổi cấu hình thực để chỉ đo thử.
- [ ] Bàn giao khi có ít nhất một timeline hồi cứu mở lại đúng, luồng Live từ sản phẩm đến trình duyệt có log xuyên suốt, profile hoạt động được kiểm chứng trong phạm vi áp dụng, giao diện báo được lúc thiếu nguồn, và tuyến không sử dụng nhầm trạng thái của giờ hay basin khác.

Đo lại các lượt PDIR → Silver một giờ từ log JSON local bằng lệnh chỉ đọc sau. Cột cuối là giây từ lần hệ thống ghi nhận đến audit Silver. Cần đối chiếu các run ngắt máy riêng.

```bash
.venv/bin/python - <<'PY'
import ast, json, re
from datetime import datetime
from pathlib import Path

root = Path("dataset/lakehouse/airflow/logs/dag_id=silver_weather_incremental")
for file in sorted(root.glob("run_id=asset*/task_id=publish_changed_windows/attempt*.log")):
    events = [json.loads(line)["event"] for line in file.open()]
    for event in events:
        if not event.startswith("Done. Returned value was: {"):
            continue
        row = ast.literal_eval(event.split("was: ", 1)[1])
        if row.get("source_id") != "pdir_now" or len(row["valid_times"]) != 1:
            continue
        for timing in events:
            if not timing.startswith("weather_silver_incremental_timing change_id=" + row["change_id"]):
                continue
            def stamp(key):
                return datetime.fromisoformat(re.search(key + r"=([0-9T :+.-]+)", timing)[1].strip())
            seen = stamp("provider_first_seen_at")
            end = stamp("audit_completed_at")
            print(row["change_id"][:8], seen, end, round((end - seen).total_seconds()))
PY
```
