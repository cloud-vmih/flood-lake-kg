<<<<<<< HEAD
# FloodLakeKG — Kế hoạch triển khai Adaptive Streaming với OpenWeather

**Phiên bản 1.2 · 13/12/2026 · Kế hoạch triển khai**

OpenWeather One Call bổ sung dự báo mưa từng phút cho các điểm đang được theo dõi tại Sơn La. Giai đoạn đầu mở phiên thủ công cho một hoặc hai lưu vực, xác minh chất lượng dữ liệu và đưa forecast lên dashboard Live. Sau pilot mới mở kích hoạt tự động và tổng hợp theo lưu vực. [Kế hoạch Live, mục E5](superpowers/plans/2026-12-12-dashboard-live-replay.vi.md#e5--openweather-theo-nhu-cầu) · [Schema lakehouse](schema_contract/data.md)

Chọn **Spark Structured Streaming** cho luồng OpenWeather vì dự án đã có Spark 4.1.3 và Scala 2.13. Collector và controller dùng Python. Kafka và Redis dùng chung hạ tầng với Live. Redis chạy service riêng trong Compose. Profile và dịch vụ mới đều ở mức thiết kế đến khi hoàn thành các bước nghiệm thu bên dưới.
=======
# FloodLakeKG — Kế hoạch triển khai Adaptive Streaming với Tomorrow.io

**Phiên bản 1.4 · 13/12/2026 · Kế hoạch triển khai**

Tomorrow.io Timelines bổ sung dự báo mưa theo khoảng 1 phút cho các điểm đang được theo dõi tại Sơn La. Giai đoạn đầu mở phiên thủ công cho một hoặc hai lưu vực, xác minh chất lượng dữ liệu và đưa forecast lên dashboard Live. Sau pilot mới mở kích hoạt tự động và tổng hợp theo lưu vực. [Kế hoạch dashboard](FloodLakeKG_Web_Dashboard_Implementation_Plan_v2%20%281%29.md) · [Schema lakehouse](schema_contract/data.md)

Chọn **Spark Structured Streaming** cho luồng Tomorrow.io vì dự án đã có Spark 4.1.3 và Scala 2.13. Collector và controller dùng Python. Kafka và Redis dùng chung hạ tầng với Live. Redis chạy service riêng trong Compose. Profile và dịch vụ mới đều ở mức thiết kế đến khi hoàn thành các bước nghiệm thu bên dưới.
>>>>>>> origin/feature/adaptive-streaming

## 1. Luồng dữ liệu và trách nhiệm

```mermaid
flowchart LR
    U["Người dùng chọn theo dõi"] --> C["Python controller và collector"]
    L["Release Live đủ điều kiện"] -. "sau pilot" .-> C
    C <--> B["SQLite · phiên, quota, lịch gọi, outbox"]
<<<<<<< HEAD
    C <--> O["OpenWeather One Call"]
=======
    C <--> O["Tomorrow.io Timelines"]
>>>>>>> origin/feature/adaptive-streaming
    C --> R["MinIO Raw · JSON và manifest"]
    C --> K["Kafka · sự kiện trỏ tới Raw"]
    K --> S["Spark Structured Streaming · DQ và chuẩn hóa"]
    R --> S
    S --> RED["Redis · forecast tạm có TTL"]
    S --> N["Kafka · thông báo sau khi Redis ghi xong"]
    RED --> A["FastAPI"]
    N --> A
    K --> F["Cầu nối Airflow · gom receipt theo batch"]
    R --> F
    F --> I["Iceberg · Bronze và Meta"]
    I -. "sau khi xác minh sampling" .-> SI["Silver · điểm lấy mẫu và dự báo theo basin"]
    SI -. "sau hiệu chỉnh riêng" .-> G["Gold · lưu tín hiệu dự phóng thử nghiệm"]
    A --> W["Dashboard Live · dự báo tại điểm"]
    P["Release Gold CURRENT hoặc PROJECTED qua Trino"] --> W
```

| Thành phần | Trách nhiệm |
| --- | --- |
| Python controller và collector | Mở/đóng phiên, lên lịch theo điểm, giữ quota, gọi API, ghi Raw một lần và phát sự kiện. Các lịch theo dõi cùng điểm chia sẻ một lượt gọi. |
| SQLite trên volume bền vững | Giữ phiên, lệnh, lease, quota, từng lần gọi và outbox. Một process chịu trách nhiệm ghi. Dashboard nhận trạng thái qua API. |
| Kafka | Giữ sự kiện để đọc lại. Spark và cầu nối Airflow dùng các nhóm consumer độc lập. |
| Spark Structured Streaming | Đọc payload qua URI, kiểm checksum, dùng cùng quy tắc chuẩn hóa với parser Bronze, chọn revision và xuất forecast đủ điều kiện vào Redis. Checkpoint nằm trên volume bền vững, mỗi query một đường dẫn riêng. |
| Redis | Giữ forecast theo revision và con trỏ mới nhất theo phạm vi và điểm. Có TTL, giới hạn bộ nhớ và healthcheck. Dựng lại từ Kafka và MinIO khi cache mất. |
| Airflow | Đăng ký Raw, parse và ghi Bronze, DQ, quarantine và lineage theo batch. Gom receipt theo khoảng thời gian hoặc theo phiên. |
| FastAPI, Trino và web | FastAPI đọc forecast tạm từ Redis và phát SSE. Trino đọc lịch sử đã audit và release chính thức. Dashboard ghim kết quả tác động, KG và định tuyến theo release Gold. |

<<<<<<< HEAD
Luồng PDIR/GSMaP NOW tiếp tục theo E1–E4 của kế hoạch Live, dùng Python worker. OpenWeather dùng Spark để xử lý riêng forecast theo điểm và tái sử dụng Kafka, Redis, API, SSE. Đo tài nguyên và độ trễ của Spark khi chạy cùng Airflow backfill trước khi cân nhắc chuyển các nguồn khác.
=======
Luồng PDIR/GSMaP NOW tiếp tục theo E1–E4 của kế hoạch Live, dùng Python worker. Tomorrow.io dùng Spark để xử lý riêng forecast theo điểm và tái sử dụng Kafka, Redis, API, SSE. Đo tài nguyên và độ trễ của Spark khi chạy cùng Airflow backfill trước khi cân nhắc chuyển các nguồn khác.
>>>>>>> origin/feature/adaptive-streaming

## 2. Phiên theo dõi, sampling và quota

- **Pilot thủ công.** Người dùng có quyền mở phiên cho basin và các điểm đã cấu hình. API trả trạng thái phiên. Collector lần lượt xử lý `QUEUED`, `ACTIVE`, `WAITING_FOR_QUOTA`, `DEGRADED` và `CLOSED`. Khi hết thời lượng hoặc người dùng đóng phiên, ngừng lên lịch poll mới. Lượt gọi đã gửi vẫn ghi lịch sử; phiên đóng không nhận bản cập nhật mới trên web.
- **Kích hoạt tự động sau pilot.** Controller chỉ xét release Live đã công bố, còn hiệu lực và đúng scope, window, policy. Bắt đầu với `CURRENT` 3 giờ và mức `PRIORITY_REVIEW`. Chỉ bổ sung `PROJECTED` khi có policy đã kiểm chứng. Dùng `release_id` và policy version cho quyết định idempotent. Hạ ưu tiên hoặc chuyển cooldown dựa trên các lượt primary đủ dữ liệu. `NO_DATA` và `STALE` giữ ý nghĩa thiếu dữ liệu.
- **Điểm và độ phủ.** Pilot 1–2 basin với điểm cố định từ config. Mỗi forecast gắn tọa độ và `location_id`. Khi mở rộng, ghim một mapping theo `basin_version` và `sampling_version`, đánh giá vị trí, trọng số và độ phủ. Cùng `location_id` dùng chung poll giữa nhiều basin. Chỉ công bố trung bình basin khi điểm hợp lệ đáp ứng coverage và độ lệch thời gian cho phép.
<<<<<<< HEAD
- **Quota.** One Call 4.0 là ứng viên cho pilot. Xác minh endpoint, quyền truy cập, chu kỳ reset, hard cap, cadence thực tế và đơn vị mưa trên tài khoản trước khi mở gọi thật. Reserve quota bằng transaction SQLite trước mỗi lần gửi HTTP, gồm cả retry. Timeout sau send giữ phần đã reserve cho đến khi có bằng chứng đối chiếu. Khi gặp `429`, tôn trọng `Retry-After` hoặc chờ reset. Ledger hỏng hoặc mất thì dừng poll và đối chiếu trước khi tiếp tục.
- **Ước tính tải.** Poll thử 10 phút/lần tương đương 6 lượt/giờ/điểm. Năm basin, ba điểm riêng mỗi basin, theo dõi ba giờ cần tối đa 270 lượt trước retry. Nếu gọi 1 điểm cho cả 179 basin suốt ngày ở nhịp này thì cần 25.776 lượt. Giới hạn phiên theo **số điểm thực sự gọi** và quota đã xác minh. Thời lượng từng interval dự báo và tần suất mô hình phát bản mới được đo riêng.

## 3. Raw, sự kiện Kafka và định danh revision

Collector kiểm JSON đọc được, nhận dạng điểm, phạm vi thời gian và checksum. Mỗi forecast revision hợp lệ có một JSON bất biến và manifest trong MinIO Raw. Manifest giữ provider/product version, lựa chọn điểm, checksum, size, `retrieved_at`, mốc phát hành khi có, URI đã che query chứa secret và phiên bản parser/envelope. Dùng contract định danh Raw hiện tại của `meta.source_objects`.

`forecast_revision_id` được tạo từ source version, điểm và nội dung forecast chuẩn hóa, gồm các khoảng hiệu lực, giá trị/đơn vị và mốc phát hành đáng tin cậy nếu nguồn cung cấp. Trùng revision thì giữ `retrieved_at` đầu tiên và ghi riêng lần poll vào ledger. Thay đổi ở valid times hoặc giá trị tạo revision mới. Chuỗi dự báo dịch theo giờ thu nhận có thể đổi revision dù chưa có bằng chứng mô hình chạy lại.

Ghi payload, manifest và receipt bền vững trước khi phát Kafka. Outbox gửi lại cùng `event_id` nếu publish lỗi. Spark và Airflow cùng đọc URI đã lưu. Cầu nối Airflow xác nhận handoff bằng mã run xác định rồi đối soát các run thất bại từ receipt. Payload đang chờ archive được giữ. Sau khi archive, retention theo policy của nguồn và bằng chứng Bronze/DQ/lineage trong `meta.object_lifecycle`.

| Contract sự kiện | Khóa Kafka | Nội dung |
| --- | --- | --- |
| `weather.payload.ready.v1` | `source_id/product/location_id` với OpenWeather | Dùng contract E1, bổ sung `location_id`, `issued_at` nullable, `retrieved_at` và `forecast_revision_id`. `provider_revision` nhận cùng ID revision. `window_start/end` bao toàn khoảng forecast. Có `asset_id`, `object_id`, `payload_uri`, `manifest_uri`, `payload_format`, `sha256` và `scope_id`. |
| `provisional.updated` | `scope_id/product/location_id` | Thông báo nội bộ khi Redis đọc được forecast. Gửi `provisional_id`, `forecast_revision_id`, `location_id`, khoảng hiệu lực, `generated_at` và `expires_at`. FastAPI chuyển thông báo thành SSE. |
| `release.published` | `scope_id/run_mode/product_view` | Thông báo chỉ tới từ release chính thức có manifest `PUBLISHED`. Luồng OpenWeather pilot không phát sự kiện này. |

Với OpenWeather, ID sự kiện Raw tính từ source, product, scope, điểm, asset, revision và checksum theo contract v1. Lượt gửi lại có cùng ID. Delivery có thể lặp ở bất kỳ bước nào, nên writer Iceberg và Redis đều xác minh ID/revision trước khi ghi.

## 4. Xử lý gần thời gian thực và Serving

Spark chạy một query Kafka lâu dài trong service riêng, dùng image Spark hiện tại với connector Kafka khớp Spark/Scala. Xử lý mỗi micro-batch bằng `foreachBatch`. Với mỗi receipt, đọc đúng Raw URI, xác minh checksum, gọi parser dùng chung và chọn dữ liệu đủ điều kiện hiển thị. Thử trigger 5 giây, đặt giới hạn mỗi micro-batch theo pilot rồi đo khi chạy cùng backfill. Theo dõi thời gian chờ Spark và thời gian xử lý riêng.

- **DQ.** Checksum sai, thiếu định danh hoặc payload hỏng thì chặn cả object. Dòng có interval sai, giá trị âm/vô hạn hoặc khóa trùng mâu thuẫn bị loại. `null` biểu thị thiếu dữ liệu, còn `0` chỉ được giữ khi nguồn xác nhận không mưa. Mốc phát hành thiếu được gắn cờ và giữ null. Parser giữ `rain_raw` và `raw_unit`; chỉ công bố giá trị chuẩn hóa khi xác minh được semantics. Nếu native unit là rate mm/h thì lượng mưa phút bằng rate chia 60. Nếu native unit là lượng mưa của phút thì giữ nguyên lượng mưa và suy ra rate tương ứng.
- **Thứ tự và phát lại.** So revision trong cùng sản phẩm và điểm bằng mốc phát hành đáng tin cậy hoặc `retrieved_at` đầu tiên. Revision trễ vẫn vào archive nếu qua DQ. Bản mới hơn trong Redis giữ ưu tiên, và lượt phát lại revision cũ giữ nguyên hạn dùng gốc. Bước pilot dùng so sánh version khi ghi Redis. Chỉ thêm watermark khi có phép tính stateful thực sự cần, dùng thời gian revision đã kiểm làm event time. Các phút tương lai là valid time.
- **Redis.** Lưu bản bất biến theo `provisional_id`, TTL tới mốc nhỏ hơn giữa cuối horizon và `retrieved_at + max_age`. Con trỏ latest theo `scope_id/product/location_id`. Ghi bản đầy đủ và đổi con trỏ trong một thao tác nguyên tử nếu revision còn mới và còn hiệu lực. Phát thông báo sau khi ghi. Khi một lần gửi thông báo bị retry, chỉ gửi cho revision vẫn đang hiện hành. Nếu mất Redis, khởi tạo lại từ receipt/Kafka còn giữ, tính TTL từ mốc cũ rồi mới mở lại Serving. Reconnect SSE luôn gọi discovery để bù sự kiện bị lỡ.
- **API và dashboard.** `GET /api/v1/live/provisional` dùng `source_id=openweather_onecall`, `product=minutely_precipitation`, scope và `location_id` hoặc `provisional_id`. Trả giá trị forecast theo phút, thời gian nguồn phát hành nếu có, giờ thu nhận, khoảng hiệu lực, chất lượng và hạn dùng. `GET /api/v1/live/events` gửi SSE `provisional.updated` kèm ID và context để web tải đúng bản. Khi thiếu forecast hợp lệ, UI hiển thị `NO_DATA` hoặc `STALE` theo bằng chứng đang có. Overlay OpenWeather độc lập với màu nguy cơ, tác động và tuyến đường của release.
- **Đo độ trễ.** Ghi `detected_at`, `kafka_at`, `cached_at` và `rendered_at`. Thử mục tiêu hiển thị forecast trong 60 giây từ khi collector nhận được response mới. Báo riêng phần độ trễ do nhịp gọi và phần xử lý từ response tới web. Lưu chỉ số khi máy rảnh và khi backfill.

## 5. Schema theo tầng

Các tên bảng đề xuất dưới đây dùng chung namespace hiện có. [Data dictionary](schema_contract/data.md) quy định khóa và kiểu dữ liệu.

| Tầng | Bảng hoặc nơi lưu | Grain và phạm vi |
| --- | --- | --- |
| Raw | MinIO JSON và manifest OpenWeather | Một forecast revision tại một điểm. URI, checksum, mốc thu nhận và metadata sạch. Pilot lưu cho các điểm có phiên. |
| Meta hiện có | `meta.source_registry`, `meta.source_objects`, `meta.object_lifecycle` | Đăng ký nguồn, mỗi object Raw và vòng đời. Giữ checksum và URI theo contract chung. |
| Meta hiện có | `meta.ingest_attempts`, `meta.pipeline_runs`, `meta.table_snapshot_ref`, `meta.quality_results`, `meta.lineage_edges` | Mỗi lần poll/retry và audit theo batch. Airflow đồng bộ audit từ ledger SQLite sang Iceberg, liên kết bằng fingerprint và run ID. |
| Meta đề xuất | `meta.monitoring_sessions`, `meta.api_usage` | Một phiên × revision trạng thái và một dòng cho mỗi HTTP `request_id`. Lưu trigger, timestamps, trạng thái, ngân sách và số lần gọi theo batch. SQLite giữ quyền quyết định quota. |
| Quarantine hiện có | `quarantine.rejected_objects`, `quarantine.rejected_rows` | Evidence object bị chặn và dòng bị loại. Revision đến trễ hợp lệ vẫn vào archive. |
| Bronze đề xuất, pilot | `bronze.openweather_minutely_forecast` | `(location_id, forecast_revision_id, valid_start)`. Một giá trị forecast theo điểm và phút, kèm unit gốc, trường chuẩn hóa, Raw object, parser và DQ. |
| Silver đề xuất, sau pilot | `silver.basin_monitoring_point` | `(basin_id, basin_version, location_id, sampling_version)`. Mapping điểm, tọa độ, trọng số kế hoạch và độ phủ không gian. |
| Silver đề xuất, sau pilot | `silver.basin_minutely_forecast` | `(basin_id, basin_version, forecast_set_id, valid_start, sampling_version)`. Forecast theo basin/phút với refs của revision thành phần, coverage và timestamps. Các bảng Silver weather hiện hành tiếp tục ghi chuỗi chính. |
| Gold đề xuất, sau hiệu chỉnh | `gold.basin_streaming_assessment` | Một đánh giá thử nghiệm theo basin/version, as-of, target, window, cấu hình và revision. Giữ base assessment, forecast set, tín hiệu tính được, DQ, hạn dùng. Chỉ mở khi đủ dữ liệu và policy đã kiểm. |
| Redis phục vụ Live | Forecast `PROVISIONAL` | Một điểm × revision trong scope, có `provisional_id` và TTL. Dữ liệu có thể dựng lại từ Raw/Kafka. |

Airflow có DAG mới dự kiến `openweather_forecast_archive`. Task nhận manifest và các sự kiện audit đã gom, đăng ký Raw/Meta, dùng cùng parser với Spark Streaming để ghi Bronze và quarantine, sau đó commit snapshot refs và lineage. Gom theo phiên hoặc thời gian, khóa batch và business key xác định. Một writer sở hữu bảng OpenWeather. Với record đã ghi đủ bằng chứng thì dùng lại khi retry. Chỉ thêm job tổng hợp Silver khi mapping điểm được nghiệm thu.

## 6. Phạm vi tính toán sau pilot

Forecast theo điểm là sản phẩm đầu tiên. Khi có đủ sampling và coverage, mới thử forecast theo basin và đối chiếu trên các interval có quan trắc phù hợp. IFS tiếp tục cung cấp các biến đã được xác minh trong contract khí tượng. OpenWeather bổ sung riêng mưa dự báo.

Khi thử SCS–CN, lấy base assessment và trạng thái đợt đã ghim tại cutoff, giữ CN theo cấu hình đã khóa, tính trên bản sao trạng thái. Với từng interval chọn một nguồn mưa dự báo. Giữ runoff và độ ẩm từ đầu vào đã xác minh. Trường hợp thiếu interval, nguồn đến trễ hoặc forecast lệch cutoff phải trả coverage tương ứng. Tính lại dự phóng khi base đổi hoặc forecast hết hạn. Lưu kết quả đối chiếu theo cùng interval/footprint và các phiên bản đầu vào.

Prototype Gold phục vụ kiểm chứng. Assessment, Impact, KG và routing trên web đọc release Gold chính thức. Việc dùng OpenWeather để thay đổi cấp cảnh báo hoặc trạng thái đường cần một quyết định triển khai riêng sau hiệu chỉnh. Replay có thể đọc forecast đã archive với cutoff phù hợp khi chức năng này được triển khai. Replay và What-if không mở phiên gọi API.

## 7. File và thứ tự triển khai

| Bước | File dự kiến và nhiệm vụ | Tiêu chí nghiệm thu |
| --- | --- | --- |
| S0 · Xác minh provider | `config/pipelines/weather/openweather.yaml` giữ product, cadence, timezone reset, hard cap và policy thời hạn sau pilot. `src/flashflood_data/live/openweather.py` bao HTTP adapter, che secret và parse metadata; `tests/unit/live/test_openweather.py` dùng fixture đã loại thông tin nhạy cảm. | Thử 1–2 basin. Xác minh unit, số phút, issued time có hay thiếu, cadence thực tế và quota. Fixture được gắn nhãn khi chưa có sample thật. |
| S1 · Phiên và Raw | `src/flashflood_data/live/monitoring.py` giữ trạng thái, schedule và SQLite quota/outbox; `live/collector.py` và `live/events.py` lưu Raw/receipt và phát envelope chung. Kiểm ở `tests/unit/live/test_monitoring.py` và `test_collector.py` cùng thư mục. | Test reserve đồng thời tại cap−1, timeout sau gửi, hai phiên dùng chung điểm, Kafka lỗi sau upload, restart và lệnh cũ sau đóng phiên. Cùng revision chỉ có một object/event nghiệp vụ. |
| S2 · Spark và Redis | `compose.yaml` thêm Spark driver service theo profile Live, dùng Redis/Kafka chung của E1. `infra/docker/spark/Dockerfile` cài connector Kafka tương thích. `src/flashflood_data/live/openweather_stream.py` giữ query, `openweather_normalize.py` giữ parser/DQ chung và `live/state.py` giữ ghi Redis theo revision. | `tests/integration/live/test_openweather_stream.py` kiểm V2 tới trước V1, retry một batch, checksum sai, thiếu phút, Redis restart và TTL. Đo response → Redis. |
| S3 · API và dashboard | `src/flashflood_data/serving/live/{repository,api,notifications}.py` nối Redis/SSE và các thao tác mở/đóng phiên theo quyền. `web/dashboard/src/features/live/OpenWeatherPanel.tsx` hiện điểm, hạn dùng, dữ liệu thiếu và biểu đồ từng phút. | `web/dashboard/tests/live-openweather.spec.ts` kiểm SSE đến sau khi Redis ghi, reconnect tải latest, hết TTL, chuyển sang Replay, giữ nguyên context release khi forecast mới tới. Đo response → web. |
| S4 · Archive và audit | `airflow/dags/openweather_forecast_archive.py` nạp entrypoint từ `src/flashflood_data/pipelines/openweather_archive/airflow.py`. `runtime.py` cùng package ghi Bronze/Meta/quarantine theo batch. `src/flashflood_data/shared/openweather_tables.py` khai báo các bảng đề xuất, đăng ký theo `storage/iceberg_schemas.py`. | `tests/integration/pipelines/test_openweather_forecast_archive.py` kiểm replay cùng receipt, bắt kịp sau outage, audit từng HTTP request, object/row reject, và tính tương đương giá trị giữa Spark và Bronze. |
| S5 · Tổng hợp và đánh giá | `src/flashflood_data/pipelines/silver_openweather/` giữ mapping, tổ hợp revision và coverage. Tận dụng hàm scoring hiện có trong `pipelines/gold_basin_flood_assessment/` cho kiểm thử offline. Sau đó mới mở tự kích hoạt theo policy từ release Live. | So forecast theo điểm/basin, đánh giá sai số theo lead, coverage, chi phí và tần suất bản mới. Ghi riêng kết quả holdout nếu đủ nhãn. Bước Gold thử nghiệm cần đầu vào và ngưỡng đã xác minh. |

S2 và S4 có thể thực hiện song song sau khi contract S1 ổn định. S3 cần S2 và API Live chung. Pilot hoàn tất khi mở được phiên theo dõi, ghi forecast vào Redis, xem được trên dashboard, lưu được Bronze và audit theo batch, thử qua restart và chứng minh cùng revision không tạo trùng. Kết quả fixture và kết quả gọi nguồn thật ghi riêng. Airflow báo lỗi làm chậm archive, còn dashboard tiếp tục hiển thị bản tạm đang hợp lệ. Khi Redis lỗi, dashboard vẫn dùng được release chính thức.

## 8. Theo dõi vận hành

=======
- **Quota.** Pilot dùng Tomorrow.io Timelines v4. Gói Free công bố 500 lượt/ngày, 25 lượt/giờ và 3 lượt/giây. Reset ngày lúc 00:00 UTC (07:00 giờ Việt Nam). Xác minh giới hạn trên tài khoản, cadence thực tế và quyền truy cập trường mưa trước khi bật lịch. [Giới hạn gói Free](https://support.tomorrow.io/hc/en-us/articles/20273728362644-Free-API-Plan-Rate-Limits) Reserve quota bằng transaction SQLite trước mỗi lần gửi HTTP, gồm cả retry. Timeout sau send giữ phần đã reserve cho đến khi có bằng chứng đối chiếu. Khi gặp `429`, tôn trọng `Retry-After` hoặc chờ reset. Ledger hỏng hoặc mất thì dừng poll và đối chiếu trước khi tiếp tục.
- **Ước tính tải.** Poll thử 10 phút/lần tương đương 6 lượt/giờ/điểm. Năm basin, ba điểm riêng mỗi basin, theo dõi ba giờ cần tối đa 270 lượt trước retry. Nếu gọi 1 điểm cho cả 179 basin suốt ngày ở nhịp này thì cần 25.776 lượt. Với 25 lượt/giờ, nhịp 10 phút cho phép tối đa bốn điểm chạy đều trước retry. Giới hạn phiên theo **số điểm thực sự gọi** và cả ba giới hạn đã xác minh. Thời lượng từng interval dự báo và tần suất mô hình phát bản mới được đo riêng.

### Request pilot

Gọi `POST https://api.tomorrow.io/v4/timelines` với `timesteps=["1m"]`,
`fields=["rainIntensity","precipitationProbability"]`, `units="metric"`
và cửa sổ dự báo ngắn (ví dụ `now` tới `nowPlus1h`). Điểm đầu tiên là
`sonla-pilot-01` tại `[21.563180, 103.602509]`, thuộc basin `4120068000`.
Đọc `data.timelines[].intervals[].startTime` và `values` của timeline `1m`.
Kiểm tra warning từ API, bước thời gian 60 giây, tỷ lệ giá trị hợp lệ và độ phủ thực tế.
Pilot ngày 13/12/2026 tại điểm này nhận 60 mốc liên tiếp, tất cả có `rainIntensity=0`,
và response không có warning. Cần thêm mẫu có mưa và các thời điểm khác để đánh giá độ phủ.
Dùng `source_id=tomorrow_io`, `source_version=v4` và `product=precipitation_1min`.
Đọc key từ `TOMORROW_API_KEY`, gửi qua header `apikey` và lọc thông tin
xác thực khỏi log, manifest và lỗi.
[Tài liệu Timelines](https://docs.tomorrow.io/reference/post-timelines) ·
[Định nghĩa trường mưa](https://docs.tomorrow.io/reference/data-layers-core)

## 3. Raw, sự kiện Kafka và định danh revision

Collector kiểm JSON đọc được, nhận dạng điểm, phạm vi thời gian và checksum. Mỗi forecast revision hợp lệ có một JSON bất biến và manifest trong MinIO Raw. Manifest giữ provider/product version, lựa chọn điểm, checksum, size, `retrieved_at`, mốc phát hành khi có, URI đã che query chứa secret và phiên bản parser/envelope. Dùng contract định danh Raw hiện tại của `meta.source_objects`.

`forecast_revision_id` được tạo từ source version, điểm và nội dung forecast chuẩn hóa, gồm các khoảng hiệu lực, giá trị/đơn vị và mốc phát hành đáng tin cậy nếu nguồn cung cấp. Trùng revision thì giữ `retrieved_at` đầu tiên và ghi riêng lần poll vào ledger. Thay đổi ở valid times hoặc giá trị tạo revision mới. Chuỗi dự báo dịch theo giờ thu nhận có thể đổi revision dù chưa có bằng chứng mô hình chạy lại.

Ghi payload, manifest và receipt bền vững trước khi phát Kafka. Outbox gửi lại cùng `event_id` nếu publish lỗi. Spark và Airflow cùng đọc URI đã lưu. Cầu nối Airflow xác nhận handoff bằng mã run xác định rồi đối soát các run thất bại từ receipt. Payload đang chờ archive được giữ. Sau khi archive, retention theo policy của nguồn và bằng chứng Bronze/DQ/lineage trong `meta.object_lifecycle`.

| Contract sự kiện | Khóa Kafka | Nội dung |
| --- | --- | --- |
| `weather.payload.ready.v1` | `source_id/product/location_id` với Tomorrow.io | Dùng contract E1, bổ sung `location_id`, `issued_at` nullable, `retrieved_at` và `forecast_revision_id`. `provider_revision` nhận cùng ID revision. `window_start/end` bao toàn khoảng forecast. Có `asset_id`, `object_id`, `payload_uri`, `manifest_uri`, `payload_format`, `sha256` và `scope_id`. |
| `provisional.updated` | `scope_id/product/location_id` | Thông báo nội bộ khi Redis đọc được forecast. Gửi `provisional_id`, `forecast_revision_id`, `location_id`, khoảng hiệu lực, `generated_at` và `expires_at`. FastAPI chuyển thông báo thành SSE. |
| `release.published` | `scope_id/run_mode/product_view` | Thông báo chỉ tới từ release chính thức có manifest `PUBLISHED`. Luồng Tomorrow.io pilot không phát sự kiện này. |

Với Tomorrow.io, ID sự kiện Raw tính từ source, product, scope, điểm, asset, revision và checksum theo contract v1. Lượt gửi lại có cùng ID. Delivery có thể lặp ở bất kỳ bước nào, nên writer Iceberg và Redis đều xác minh ID/revision trước khi ghi.

## 4. Xử lý gần thời gian thực và Serving

Spark chạy một query Kafka lâu dài trong service riêng, dùng image Spark hiện tại với connector Kafka khớp Spark/Scala. Xử lý mỗi micro-batch bằng `foreachBatch`. Với mỗi receipt, đọc đúng Raw URI, xác minh checksum, gọi parser dùng chung và chọn dữ liệu đủ điều kiện hiển thị. Thử trigger 5 giây, đặt giới hạn mỗi micro-batch theo pilot rồi đo khi chạy cùng backfill. Theo dõi thời gian chờ Spark và thời gian xử lý riêng.

- **DQ.** Checksum sai, thiếu định danh hoặc payload hỏng thì chặn cả object. Dòng có interval sai, giá trị âm/vô hạn hoặc khóa trùng mâu thuẫn bị loại. `null` biểu thị thiếu dữ liệu, còn `0` chỉ được giữ khi nguồn xác nhận không mưa. Mốc phát hành thiếu được gắn cờ và giữ null. Parser giữ `rain_raw` và `raw_unit`; chỉ công bố giá trị chuẩn hóa khi xác minh được semantics. Dùng `rainIntensity` (mm/h) làm cường độ mưa. `precipitationProbability` là xác suất theo phần trăm. Chỉ ghi `rainfall_mm` sau khi xác minh cách dùng rate cho khoảng 1 phút. Nếu áp dụng giả định rate đại diện cho cả khoảng, lượng mưa ước tính là `rate / 60` mm. Lưu ý nghĩa phép ước tính trong contract và để null khi chưa xác minh.
- **Thứ tự và phát lại.** So revision trong cùng sản phẩm và điểm bằng mốc phát hành đáng tin cậy hoặc `retrieved_at` đầu tiên. Revision trễ vẫn vào archive nếu qua DQ. Bản mới hơn trong Redis giữ ưu tiên, và lượt phát lại revision cũ giữ nguyên hạn dùng gốc. Bước pilot dùng so sánh version khi ghi Redis. Chỉ thêm watermark khi có phép tính stateful thực sự cần, dùng thời gian revision đã kiểm làm event time. Các khoảng dự báo tương lai là valid time.
- **Redis.** Lưu bản bất biến theo `provisional_id`, TTL tới mốc nhỏ hơn giữa cuối horizon và `retrieved_at + max_age`. Con trỏ latest theo `scope_id/product/location_id`. Ghi bản đầy đủ và đổi con trỏ trong một thao tác nguyên tử nếu revision còn mới và còn hiệu lực. Phát thông báo sau khi ghi. Khi một lần gửi thông báo bị retry, chỉ gửi cho revision vẫn đang hiện hành. Nếu mất Redis, khởi tạo lại từ receipt/Kafka còn giữ, tính TTL từ mốc cũ rồi mới mở lại Serving. Reconnect SSE luôn gọi discovery để bù sự kiện bị lỡ.
- **API và dashboard.** `GET /api/v1/live/provisional` dùng `source_id=tomorrow_io`, `product=precipitation_1min`, scope và `location_id` hoặc `provisional_id`. Trả giá trị forecast theo khoảng 1 phút, thời gian nguồn phát hành nếu có, giờ thu nhận, khoảng hiệu lực, chất lượng và hạn dùng. `GET /api/v1/live/events` gửi SSE `provisional.updated` kèm ID và context để web tải đúng bản. Khi thiếu forecast hợp lệ, UI hiển thị `NO_DATA` hoặc `STALE` theo bằng chứng đang có. Overlay Tomorrow.io độc lập với màu nguy cơ, tác động và tuyến đường của release.
- **Đo độ trễ.** Ghi `detected_at`, `kafka_at`, `cached_at` và `rendered_at`. Thử mục tiêu hiển thị forecast trong 60 giây từ khi collector nhận được response mới. Báo riêng phần độ trễ do nhịp gọi và phần xử lý từ response tới web. Lưu chỉ số khi máy rảnh và khi backfill.

## 5. Schema theo tầng

Các tên bảng đề xuất dưới đây dùng chung namespace hiện có. [Data dictionary](schema_contract/data.md) quy định khóa và kiểu dữ liệu.

| Tầng | Bảng hoặc nơi lưu | Grain và phạm vi |
| --- | --- | --- |
| Raw | MinIO JSON và manifest Tomorrow.io | Một forecast revision tại một điểm. URI, checksum, mốc thu nhận và metadata sạch. Pilot lưu cho các điểm có phiên. |
| Meta hiện có | `meta.source_registry`, `meta.source_objects`, `meta.object_lifecycle` | Đăng ký nguồn, mỗi object Raw và vòng đời. Giữ checksum và URI theo contract chung. |
| Meta hiện có | `meta.ingest_attempts`, `meta.pipeline_runs`, `meta.table_snapshot_ref`, `meta.quality_results`, `meta.lineage_edges` | Mỗi lần poll/retry và audit theo batch. Airflow đồng bộ audit từ ledger SQLite sang Iceberg, liên kết bằng fingerprint và run ID. |
| Meta đề xuất | `meta.monitoring_sessions`, `meta.api_usage` | Một phiên × revision trạng thái và một dòng cho mỗi HTTP `request_id`. Lưu trigger, timestamps, trạng thái, ngân sách và số lần gọi theo batch. SQLite giữ quyền quyết định quota. |
| Quarantine hiện có | `quarantine.rejected_objects`, `quarantine.rejected_rows` | Evidence object bị chặn và dòng bị loại. Revision đến trễ hợp lệ vẫn vào archive. |
| Bronze đề xuất, pilot | `bronze.tomorrow_1min_forecast` | `(location_id, forecast_revision_id, valid_start)`. Một giá trị forecast theo điểm và khoảng 1 phút, kèm unit gốc, trường chuẩn hóa, Raw object, parser và DQ. |
| Silver đề xuất, sau pilot | `silver.basin_monitoring_point` | `(basin_id, basin_version, location_id, sampling_version)`. Mapping điểm, tọa độ, trọng số kế hoạch và độ phủ không gian. |
| Silver đề xuất, sau pilot | `silver.basin_1min_forecast` | `(basin_id, basin_version, forecast_set_id, valid_start, sampling_version)`. Forecast theo basin và khoảng 1 phút với refs của revision thành phần, coverage và timestamps. Các bảng Silver weather hiện hành tiếp tục ghi chuỗi chính. |
| Gold đề xuất, sau hiệu chỉnh | `gold.basin_streaming_assessment` | Một đánh giá thử nghiệm theo basin/version, as-of, target, window, cấu hình và revision. Giữ base assessment, forecast set, tín hiệu tính được, DQ, hạn dùng. Chỉ mở khi đủ dữ liệu và policy đã kiểm. |
| Redis phục vụ Live | Forecast `PROVISIONAL` | Một điểm × revision trong scope, có `provisional_id` và TTL. Dữ liệu có thể dựng lại từ Raw/Kafka. |

Airflow có DAG mới dự kiến `tomorrow_forecast_archive`. Task nhận manifest và các sự kiện audit đã gom, đăng ký Raw/Meta, dùng cùng parser với Spark Streaming để ghi Bronze và quarantine, sau đó commit snapshot refs và lineage. Gom theo phiên hoặc thời gian, khóa batch và business key xác định. Một writer sở hữu bảng Tomorrow.io. Với record đã ghi đủ bằng chứng thì dùng lại khi retry. Chỉ thêm job tổng hợp Silver khi mapping điểm được nghiệm thu.

## 6. Phạm vi tính toán sau pilot

Forecast theo điểm là sản phẩm đầu tiên. Khi có đủ sampling và coverage, mới thử forecast theo basin và đối chiếu trên các interval có quan trắc phù hợp. IFS tiếp tục cung cấp các biến đã được xác minh trong contract khí tượng. Tomorrow.io bổ sung riêng mưa dự báo.

Khi thử SCS–CN, lấy base assessment và trạng thái đợt đã ghim tại cutoff, giữ CN theo cấu hình đã khóa, tính trên bản sao trạng thái. Với từng interval chọn một nguồn mưa dự báo. Giữ runoff và độ ẩm từ đầu vào đã xác minh. Trường hợp thiếu interval, nguồn đến trễ hoặc forecast lệch cutoff phải trả coverage tương ứng. Tính lại dự phóng khi base đổi hoặc forecast hết hạn. Lưu kết quả đối chiếu theo cùng interval/footprint và các phiên bản đầu vào.

Prototype Gold phục vụ kiểm chứng. Assessment, Impact, KG và routing trên web đọc release Gold chính thức. Việc dùng Tomorrow.io để thay đổi cấp cảnh báo hoặc trạng thái đường cần một quyết định triển khai riêng sau hiệu chỉnh. Replay có thể đọc forecast đã archive với cutoff phù hợp khi chức năng này được triển khai. Replay và What-if không mở phiên gọi API.

## 7. File và thứ tự triển khai

### Kiểm thử batch với mẫu thật

Lệnh `fetch-tomorrow-forecast` thực hiện một request thủ công và lưu
`response.json` cùng `metadata.txt`. Ví dụ tại điểm pilot:

```bash
.venv/bin/flashflood-data fetch-tomorrow-forecast \
  --location-id sonla-pilot-01 --latitude 21.563180 --longitude 103.602509 \
  --output-dir /tmp
```

`bronze preview-point-forecast <raw_dir>` kiểm tra parser từ file đã lưu.
`process-point-forecast` nhận các thư mục Raw, mapping và cửa sổ UTC.
Thêm `--publish --smoke-namespace <smoke_namespace>` để ghi thử vào lakehouse.
Kiểm thử Docker với một điểm và mapping trọng số 1 đã ghi 60 dòng Bronze,
60 dòng Silver và một record inventory. Chạy lại cùng capture giữ nguyên
snapshot dữ liệu. Mẫu có cường độ 0. Phép quy đổi trong batch thử nghiệm
dùng giả định cường độ đại diện cho cả phút. Cần xác minh giả định với mẫu
có mưa trước khi dùng cho đánh giá.

Đường batch này kiểm tra parser, lưu Raw và ghi Iceberg. Các mục S1–S5 bên
dưới vẫn quy định phiên, quota, outbox, streaming, serving và hợp đồng audit
đầy đủ cho triển khai Live.

### Kiểm thử controller thủ công

[Hướng dẫn tự chạy pilot từng chặng](tomorrow_pilot_manual.vi.md)

DAG `tomorrow_forecast_archive` nhận partition/offset cho replay thủ công
hoặc đọc theo lô với consumer group riêng theo scope và namespace. DAG
xác minh manifest và checksum, ghi Bronze, Meta và quarantine trước khi
xác nhận offset. Lịch 5 phút bật qua `TOMORROW_ARCHIVE_ENABLED`. Ledger
SQLite có thể đồng bộ quota audit qua `TOMORROW_PILOT_LEDGER`.

Giữ một ledger SQLite trên ổ đĩa cục bộ cho cùng tài khoản. Khởi tạo ledger
một lần, mở phiên cho điểm pilot, rồi chạy worker:

```bash
.venv/bin/flashflood-data monitor-tomorrow init --ledger /path/to/pilot.sqlite
.venv/bin/flashflood-data monitor-tomorrow start --ledger /path/to/pilot.sqlite \
  --basin-id 4120068000 --location-id sonla-pilot-01 \
  --latitude 21.563180 --longitude 103.602509 --poll-minutes 10 --duration-minutes 60
.venv/bin/flashflood-data monitor-tomorrow run --ledger /path/to/pilot.sqlite \
  --output-dir /path/to/raw-captures
```

`status` xem giờ poll và hạn phiên theo UTC. `stop <session_id>` đóng một
phiên. `tick` kiểm và xử lý tối đa một điểm đang tới lịch. Lượt gọi của
worker dùng chung ledger và được reserve trước HTTP.

Khi MinIO đã sẵn sàng, thêm `--archive-scope sonla-pilot` vào lệnh `run`
để đưa capture đã lưu lên MinIO và ghi receipt vào SQLite outbox. Dùng cùng
scope cho một đợt pilot. Có thể chạy riêng `monitor-tomorrow archive --ledger
<ledger> --scope-id sonla-pilot` để đẩy lại các capture đang chờ.
`monitor-tomorrow outbox --ledger <ledger>` in các receipt đang chờ ACK.
Giữ thư mục capture cục bộ tới khi archive hoàn tất. Nếu worker dừng sau
khi Raw và manifest đã lên MinIO, chạy lại `archive` để khôi phục cùng
receipt. Để gửi các receipt đến broker Kafka của pilot:

```bash
docker compose --profile live up -d --wait kafka
docker compose --profile live run --rm kafka-topic-init
.venv/bin/python -m pip install -e '.[live]'
.venv/bin/flashflood-data monitor-tomorrow send --ledger /path/to/pilot.sqlite
```

Sender dùng `127.0.0.1:9092` trên máy host. Consumer trong mạng Compose dùng
`kafka:29092`. Topic `weather.payload.ready.v1` giữ receipt trong bảy ngày
với cấu hình pilot một broker. Nếu Kafka chưa xác nhận, receipt vẫn nằm
trong outbox và có thể chạy lại `send` với cùng `event_id`. Consumer phải
dedup theo ID vì worker có thể dừng sau ACK và trước khi ghi SQLite.
Spark pilot đọc receipt, tải Raw qua S3A, kiểm checksum và dùng chung parser
Tomorrow.io. Khởi động dịch vụ riêng với `docker compose --profile live up -d
tomorrow-stream`. Dịch vụ đọc scope `sonla-pilot` và dùng connector Kafka
4.1.3 cho Scala 2.13. Khi muốn xử lý hết receipt hiện có rồi dừng, chạy:

```bash
docker compose --profile live run --rm tomorrow-stream --once \
  --scope-id sonla-pilot --state-dir /opt/flashflood/stream-state/tomorrow-pilot \
  --redis-host redis
```

Trong pilot, thư mục state chứa `checkpoint/`, `normalized/` theo
`event_id` và `rejected/` cho receipt sai. Ghim state directory riêng cho
mỗi scope và chỉ chạy một query trên mỗi directory. Khi bật Redis cho một
checkpoint từng chỉ ghi file, dùng state directory mới để phát lại receipt.
Nếu MinIO hoặc Redis tạm lỗi, Spark đọc lại micro-batch từ checkpoint.

Spark ghi forecast và con trỏ latest cùng một thao tác Redis. Hạn dùng
là mốc sớm hơn giữa cuối horizon và `retrieved_at` cộng
`--cache-max-age-seconds` (mặc định thử nghiệm 1.200 giây). Cache bỏ qua
bản hết hạn, bản cũ và forecast thiếu dữ liệu mưa hợp lệ. Cường độ mưa bằng 0
vẫn hợp lệ. Redis chỉ mở trong mạng Compose.

Chạy API pilot với `docker compose --profile live up -d --build live-api`.
Từ máy host, dùng `http://127.0.0.1:8092/api/v1/live/provisional?scope_id=sonla-pilot&location_id=sonla-pilot-01`
để lấy forecast. Có thể thay `location_id` bằng `provisional_id` do SSE cung
cấp. `GET /api/v1/live/events` nhận `scope_id` và `location_id` để báo bản
hiện hành khi kết nối, thay đổi revision và trạng thái thiếu/hết hạn.
Spark chạy với `--notify-kafka` phát `provisional.updated` khi revision
vẫn là bản hiện hành trong Redis. API dùng thông báo để đánh thức SSE và
định kỳ kiểm lại Redis để bù thông báo bị lỡ. Khi chuyển từ checkpoint
chưa phát thông báo, dùng đường dẫn mới `tomorrow-pilot-notify`.
Màn hình pilot tại
`http://127.0.0.1:8092/live/` dùng cùng API để hiển thị mưa theo phút,
giờ Việt Nam và trạng thái hết hạn. Có thể truyền `scope_id` và
`location_id` qua URL. Có thể mở phiên từ CLI controller hoặc từ màn
hình pilot khi cấu hình mã điều khiển. Bài thử Sơn La đã xác nhận Live
tiếp tục nhận dự báo sau khi khởi động lại Spark và relay. Kết quả và
giới hạn bài thử được ghi trong [hướng dẫn pilot](tomorrow_pilot_manual.vi.md).
Một phiên Sơn La với Tomorrow.io thật đã chạy hai lượt tự động cách đúng
120 giây, cập nhật Live và lưu Bronze cùng Meta. Tích hợp vào dashboard
Live đầy đủ và xác minh đầu vào Silver thuộc phần còn lại.

| Bước | File dự kiến và nhiệm vụ | Tiêu chí nghiệm thu |
| --- | --- | --- |
| S0 · Xác minh provider | `config/pipelines/weather/tomorrow.yaml` giữ product, cadence, timezone reset, hard cap và policy thời hạn sau pilot. `src/flashflood_data/live/tomorrow.py` bao HTTP adapter, che secret và parse metadata; `tests/unit/live/test_tomorrow.py` dùng fixture đã loại thông tin nhạy cảm. | Thử 1–2 basin. Xác minh unit, số interval 1 phút, issued time có hay thiếu, cadence thực tế và quota. Fixture được gắn nhãn khi chưa có sample thật. |
| S1 · Phiên và Raw | `src/flashflood_data/live/monitoring.py` giữ trạng thái, schedule và SQLite quota/outbox; `live/collector.py` và `live/events.py` lưu Raw/receipt và phát envelope chung. Kiểm ở `tests/unit/live/test_monitoring.py` và `test_collector.py` cùng thư mục. | Test reserve đồng thời tại cap−1, timeout sau gửi, hai phiên dùng chung điểm, Kafka lỗi sau upload, restart và lệnh cũ sau đóng phiên. Cùng revision chỉ có một object/event nghiệp vụ. |
| S2 · Spark và Redis | `compose.yaml` thêm Spark driver service theo profile Live, dùng Redis/Kafka chung của E1. `infra/docker/spark/Dockerfile` cài connector Kafka tương thích. `src/flashflood_data/live/tomorrow_stream.py` giữ query, `tomorrow_normalize.py` giữ parser/DQ chung và `live/state.py` giữ ghi Redis theo revision. | `tests/integration/live/test_tomorrow_stream.py` kiểm V2 tới trước V1, retry một batch, checksum sai, thiếu interval, Redis restart và TTL. Đo response → Redis. |
| S3 · API và dashboard | `src/flashflood_data/serving/live/{repository,api,notifications}.py` nối Redis/SSE và các thao tác mở/đóng phiên theo quyền. `web/dashboard/src/features/live/TomorrowForecastPanel.tsx` hiện điểm, hạn dùng, dữ liệu thiếu và biểu đồ theo khoảng 1 phút. | `web/dashboard/tests/live-tomorrow.spec.ts` kiểm SSE đến sau khi Redis ghi, reconnect tải latest, hết TTL, chuyển sang Replay, giữ nguyên context release khi forecast mới tới. Đo response → web. |
| S4 · Archive và audit | `airflow/dags/tomorrow_forecast_archive.py` nạp entrypoint từ `src/flashflood_data/pipelines/tomorrow_archive/airflow.py`. `runtime.py` cùng package ghi Bronze/Meta/quarantine theo batch. `src/flashflood_data/shared/tomorrow_tables.py` khai báo các bảng đề xuất, đăng ký theo `storage/iceberg_schemas.py`. | `tests/integration/pipelines/test_tomorrow_forecast_archive.py` kiểm replay cùng receipt, bắt kịp sau outage, audit từng HTTP request, object/row reject, và tính tương đương giá trị giữa Spark và Bronze. |
| S5 · Tổng hợp và đánh giá | `src/flashflood_data/pipelines/silver_tomorrow/` giữ mapping, tổ hợp revision và coverage. Tận dụng hàm scoring hiện có trong `pipelines/gold_basin_flood_assessment/` cho kiểm thử offline. Sau đó mới mở tự kích hoạt theo policy từ release Live. | So forecast theo điểm/basin, đánh giá sai số theo lead, coverage, chi phí và tần suất bản mới. Ghi riêng kết quả holdout nếu đủ nhãn. Bước Gold thử nghiệm cần đầu vào và ngưỡng đã xác minh. |

S2 và S4 có thể thực hiện song song sau khi contract S1 ổn định. S3 cần S2 và API Live chung. Pilot hoàn tất khi mở được phiên theo dõi, ghi forecast vào Redis, xem được trên dashboard, lưu được Bronze và audit theo batch, thử qua restart và chứng minh cùng revision không tạo trùng. Kết quả fixture và kết quả gọi nguồn thật ghi riêng. Airflow báo lỗi làm chậm archive, còn dashboard tiếp tục hiển thị bản tạm đang hợp lệ. Khi Redis lỗi, dashboard vẫn dùng được release chính thức.

### Kiểm tra kỹ thuật và nghiệm thu vận hành

Bài thử lặp lại đợt lũ Sơn La 26–27/07/2025 dùng kết quả đánh giá đã lưu
và phản hồi Tomorrow.io giả lập. Bài thử xác nhận bộ điều khiển đọc bản công
bố đã ghim, mở phiên một lần cho mốc đủ điều kiện, xử lý hạn phiên và đưa
dự báo qua bước chuẩn hóa tới cache, Bronze và Silver. Có thể chạy bài thử
này khi chưa có trường hợp ưu tiên từ Live.
[Lệnh chạy và kết quả mong đợi](tomorrow_pilot_manual.vi.md#kiểm-tra-kỹ-thuật-bằng-đợt-lũ-đã-lưu)

Nghiệm thu vận hành nối một lần công bố Gold Live đủ điều kiện với phiên
tự động và lượt lấy Tomorrow.io thực tế. Ghi độ trễ đến khi trình duyệt
hiển thị. Đánh giá độ chính xác của dự báo và độ đại diện của lấy mẫu lưu
vực cần thêm số liệu mưa độc lập trước bước Gold thử nghiệm.

## 8. Theo dõi vận hành

>>>>>>> origin/feature/adaptive-streaming
Theo dõi số phiên/điểm đang chạy, quota đã reserve và đã gửi, HTTP status, forecast age, tỷ lệ response trùng, Kafka lag, thời gian micro-batch, Redis timeout/TTL, backlog archive, số object/row reject và dung lượng Raw. Log và metadata dùng fingerprint thay cho URL có query secret. Khi mất sự kiện, tra receipt và gửi lại đúng ID. Khi Bronze lỗi, chạy lại batch theo manifest. Khi mất provider hoặc hết quota, giữ trạng thái phiên tương ứng và hiển thị rõ thời điểm forecast cuối.
