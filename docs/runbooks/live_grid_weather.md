# Live cho GFS, PDIR‑Now và GSMaP NOW

Collector kiểm nguồn theo giờ hoặc cycle, cắt AOI Sơn La và lưu payload
cùng manifest Raw. Kafka gửi receipt đến hai nhóm đọc độc lập. Worker Python
dùng cùng parser và kiểm tra Bronze, rồi dùng trọng số ở Silver để tính giá
trị theo basin. Redis giữ bản tạm và dashboard Live nhận thay đổi qua SSE.
Nhóm archive chuyển receipt cho các DAG nguồn để ghi Iceberg và phát sang Silver.

| Nguồn | Tần suất kiểm | Dữ liệu hiển thị |
| --- | --- | --- |
| GSMaP NOW | 60 giây | Mưa một giờ, giữ mốc kết thúc ở phút 00 và 30 |
| PDIR‑Now | 60 giây | Mưa theo giờ tròn |
| NOAA GFS | 180 giây | Runoff bề mặt theo giờ hiệu lực và cycle, tối đa 12 lead |

## Bật luồng

Stack cơ sở cần có AOI thủy văn Sơn La, `silver.dim_basin` và
`silver.grid_basin_weight` cho từng lưới. Với GSMaP NOW, dùng cấu hình truy
cập nguồn đang hoạt động. Unpause các DAG nguồn để nhận receipt và
`silver_weather_incremental` để nhận thay đổi từ Bronze.
Chỉ cấu hình các nguồn muốn chuyển quyền tải cho collector.

Khi FTP của GSMaP NOW không truy cập được, collector có thể đọc danh sách
`now/latest/` từ máy chủ HTTPS tạm của JAXA và lấy gzip thật ở
`now/half_hour_G/YYYY/MM/DD/`. Tên file ở thư mục ngày dùng giờ bắt đầu của
cửa sổ. Các request đến máy chủ tạm dùng quyền truy cập công khai.

```dotenv
WEATHER_GRID_STREAM_SOURCES=gfs_surface,pdir_now,gsmap_now
WEATHER_INCREMENTAL_ENABLED=true
DASHBOARD_LIVE_TRIAL_ENABLED=true
```

Nếu `WEATHER_INCREMENTAL_ENABLED=true` đã được nạp trong scheduler, chỉ
cần cập nhật DAG processor để thay đổi lịch của DAG nguồn. Nếu vừa đổi cờ
incremental, đợi các job trong scheduler hoàn tất hoặc chuyển backfill ngoại
tuyến sang container riêng rồi mới recreate scheduler. Hai profile `live`
và `live-grid` dùng chung Kafka và Redis với pilot Tomorrow.io.

```bash
make lakehouse-airflow-build
docker compose up -d --no-deps airflow-dag-processor
docker compose --profile live --profile live-grid up -d \
  grid-weather-collector grid-weather-worker grid-weather-archive
docker compose --profile query up -d --build dashboard-api dashboard-web
```

Các DAG thuộc danh sách collector tắt lịch tải định kỳ để tránh tải trùng.
Chế độ backfill và repair vẫn chạy thủ công. Muốn quay về lịch cũ, dừng ba
service `grid-weather-*`, xóa các nguồn khỏi `WEATHER_GRID_STREAM_SOURCES`
rồi recreate Airflow. Receipt đang chờ sẽ được đọc lại khi bật bridge.

## Kiểm tra

```bash
docker compose --profile live --profile live-grid logs -f \
  grid-weather-collector grid-weather-worker grid-weather-archive
```

Bản tin Kafka của Grid sai định dạng, khác receipt bất biến hoặc mang receipt
sai lưới hay AOI hiện hành được lưu vào
`weather.grid.rejected.v1` trước khi consumer cập nhật offset. Cả worker và
archive kiểm receipt cùng manifest Raw. Kiểm log `grid event quarantined` rồi
đối chiếu theo topic, partition và offset gốc. Hai consumer có thể lưu cùng một
receipt vào topic này. Dùng khóa Kafka để đối chiếu các bản trùng. Nếu Kafka
chưa xác nhận ghi bản cách ly, worker dừng để lần chạy sau đọc lại offset đó.
Topic giữ dữ liệu 7 ngày. Lỗi đọc kho, lỗi đọc cấu hình lưới hoặc lỗi ghi
quarantine giữ offset để đọc lại sau khi xử lý. Nếu offset đã chốt nằm ngoài
khoảng Kafka còn giữ, consumer dừng với `offset out of range`. Đối chiếu
partition, khoảng bị mất, Raw và receipt trước khi bù hoặc quyết định vị trí
đọc mới. Nhóm chưa từng có offset bắt đầu tại bản tin cũ nhất Kafka còn giữ.
Khi nâng cấp stack đang có Kafka, chạy
`docker compose --profile live run --rm --no-deps kafka-topic-init` trước khi
nạp lại worker và archive. Bản tin Tomorrow.io được consumer riêng xử lý.

Công cụ đối soát đọc lag theo partition và hạn của bản Grid đang hiển thị.
Chạy từ môi trường Python có quyền đọc Trino, MinIO, Kafka và Redis. Dùng
địa chỉ mà môi trường đó kết nối được và mã phạm vi lưu vực của dashboard.

```bash
python -m tools.smoke.pipeline_health_review --trino-url "$TRINO_URL" --pending \
  --kafka-bootstrap "$KAFKA_BOOTSTRAP" --redis-url "$REDIS_URL" --scope-id "$SCOPE_ID"
```

Mặc định báo cáo kiểm nhóm `live-grid-basin-v1` và `live-grid-archive-v1`
trên topic `weather.payload.ready.v1`. Có thể lặp `--kafka-group` để đo nhóm
khác. Kafka báo offset kế tiếp đã chốt và khoảng broker còn giữ. Redis báo
tuổi bản tạm và TTL còn lại. Công cụ chỉ đọc và in kết quả JSON.

Hai receipt khác nhau cho cùng cửa sổ hoặc cycle và cùng `available_at`
được ghi log `CONFLICT`. Redis giữ giá trị hiện hành. Đối chiếu cả hai bản
Raw và lịch sử Bronze trước khi dùng dữ liệu đó để tính bù.

Trong chế độ Trực tiếp, chọn basin để xem lượng mưa, runoff, giờ hiệu lực
và độ phủ. Mốc `grid_receipt_ready` ghi thời điểm tải xong, còn
`grid_receipt_sent` ghi lúc Kafka xác nhận. API trả mốc `generated_at`,
`expires_at` và ID của bản tạm. Khi Redis thiếu nguồn hoặc thiếu lưu vực
đang chọn, API tra snapshot Silver gần nhất có audit thành công, kể cả khi
chưa có release Gold. API đọc theo toàn phạm vi, xếp hạng từng nguồn, lượt
dự báo và phiên bản riêng cho từng lưu vực. Mỗi tiến trình API tái sử dụng
kết quả tối đa 30 giây và chỉ trả số liệu của lưu vực được chọn.

Silver giới hạn giờ hiệu lực trong 24 giờ qua và thêm tối đa 12 giờ tới
cho dự báo. Khi không còn dự báo cho giờ chọn, kiểm tra giờ cuối trong
thẻ GFS hoặc IFS. Nếu mưa đã cũ, kiểm tra thời điểm kết thúc cửa sổ, tình
trạng collector, worker và lịch DAG nguồn cùng `silver_weather_incremental`.

Trong **Mưa dự báo**, phần **Sàng lọc dự phóng IFS** so tổng mưa của một
lượt IFS với ngưỡng mưa PDIR tham chiếu theo lưu vực và cửa sổ 1, 3 hoặc 6
giờ. Viền nét đứt đánh dấu lưu vực chạm hoặc vượt ngưỡng. Phép so thử
nghiệm dùng bộ tháng 6–9 trên đúng phiên bản lưu vực và kiểm tra độ phủ.
Thẻ **Dự báo mưa theo phút** của KTTV dùng đủ 60 phút hợp lệ của một bản
Tomorrow.io để tính lượng mưa tại điểm. Khi điểm ghim và bộ tham chiếu
cùng phiên bản lưu vực, thẻ mới so với ngưỡng 1 giờ theo mùa. Thiếu phút,
sai phiên bản hoặc ngoài mùa thì giao diện báo rõ và giữ tín hiệu trống.
Hai thẻ đọc dữ liệu hiện có, không yêu cầu một lượt gọi nhà cung cấp bổ
sung. Cả hai phép so là tín hiệu mưa thử nghiệm, không tạo release Gold
hay thay đổi đánh giá CURRENT, KG và định tuyến.

### Lưu kết quả dự phóng để đối chiếu

DAG `gold_forecast_rainfall_outlook` lưu đầu ra thử nghiệm vào
`gold.forecast_rainfall_outlook`. IFS đọc snapshot Silver đã audit và tính
các cửa sổ liên tục 1, 3 và 6 giờ từ một cycle. Tomorrow.io đọc forecast
đã archive trong Bronze và lưu kết quả tại từng điểm theo revision. Chạy
lại cùng dữ liệu và cấu hình giữ nguyên khóa và không nạp trùng.
Mốc biết dự báo Tomorrow.io dùng thời điểm thu nhận từ nhà cung cấp.
Revision có thể vào Bronze sau mốc đó khi tác vụ archive chạy bù.

Có thể chạy DAG thủ công với cấu hình rỗng hoặc truyền
`{"as_of":"2026-12-14T03:00:00Z"}` để đọc các bản đã có tại mốc đã chọn.
Để chạy theo lịch mỗi 30 phút, bật `FORECAST_OUTLOOK_ARCHIVE_ENABLED=true`
trong `.env`, nạp lại Airflow rồi unpause DAG. Trino cần đang chạy. Với
Tomorrow.io, chạy `tomorrow_forecast_archive` để nhận revision mới vào Bronze.
Có thể chạy riêng job trong mạng Docker khi dashboard đang chạy.

```bash
docker compose run --rm --no-deps -T --entrypoint python airflow-scheduler \
  -m flashflood_data.pipelines.forecast_outlook --trino-url http://trino:8080
```

Khi đối chiếu một mốc, lọc theo giờ biết dự báo `available_at` và cửa sổ
hiệu lực. Ví dụ truy vấn riêng IFS cho mốc dự phóng 15:00 giờ Việt Nam,
giả sử người dùng đang xem từ 10:00 cùng ngày.

```sql
SELECT basin_id, model_run_time, available_at, window_hours,
       rainfall_mm, threshold_mm, exceeds, status
FROM lakehouse.gold.forecast_rainfall_outlook
WHERE source_id = 'ifs_openmeteo'
  AND window_end = from_iso8601_timestamp('2026-07-27T08:00:00Z')
  AND available_at <= from_iso8601_timestamp('2026-07-27T03:00:00Z')
ORDER BY basin_id, window_hours, model_run_time DESC, available_at DESC;
```

Khi đổi lưu vực, trạng thái đang tải, lỗi truy vấn và không có số liệu là
ba trường hợp riêng. Với cờ `DASHBOARD_LIVE_TRIAL_ENABLED=true`, thẻ Live
thử nghiệm dùng P99 mưa 1/3/6 giờ và P95 mưa dư SCS–CN 3 giờ của
PDIR‑Now trong tháng 6–9 theo giờ Việt Nam. Worker giữ chuỗi mưa khoảng
54 giờ trong Redis, bù giờ còn thiếu từ Silver đã audit và bổ sung bằng
chứng P99 ở các lưu vực thượng nguồn trực tiếp từ Neo4j. Kết quả tạm hết
hạn sau 3 giờ tính từ mốc hiệu lực. Thay đổi kết quả phát qua SSE
`live_assessment.updated`. Nếu Redis chưa có kết quả tạm, API có thể
trả phép đối chiếu từ Silver. Khi phiên bản Live có bộ ngưỡng đã audit và
đồ thị `READY`, Dashboard có thể xem tác động và tìm tuyến tạm trước khi
Gold công bố. Historical Replay dùng timeline đã ghim.

Sau khi đổi cờ thử nghiệm hoặc cập nhật bộ ngưỡng, nạp lại grid worker
và build lại API để hai tiến trình dùng cùng một phiên bản tham chiếu.
Log worker có dòng `Live threshold` với ID receipt, trạng thái và thời
gian xử lý. Ngoài mùa, API trả `OUT_OF_SEASON` và các thẻ thời tiết
tiếp tục hiển thị số liệu gần nhất.

### Ngưỡng đã công bố và release tác động

Đặt `LIVE_PDIR_REFERENCE_SET_ID` trong `.env` bằng ID do DAG
`gold_basin_scs_cn_reference` trả về ở chế độ `publish_live_pdir_trial`.
Grid worker kiểm tra audit và cache ngưỡng từ snapshot Gold khi gặp cửa
sổ trong mùa. Kết quả Redis trả kèm ID bộ ngưỡng và snapshot. Sau khi đổi
ID, recreate grid worker và dashboard API để nạp cùng cấu hình.

Để công bố tác động thử nghiệm, đặt thêm `LIVE_PDIR_GOLD_ENABLED=true`,
nạp lại cấu hình Airflow và unpause `gold_live_assessment` cùng
`gold_impact_and_publish`. DAG đầu kiểm Redis mỗi 5 phút trong tháng 6–9
theo giờ Việt Nam. Nó dùng pool `gold_writer` và ghi một bộ `CURRENT`
3 giờ đủ phạm vi, kèm kết quả so P99 ở 1/3/6 giờ và P95 mưa dư 3 giờ.
Bộ đã có audit được bỏ qua. Asset truyền đúng `assessment_set_id` và
`graph_version` cho Impact. KG, tác động và định tuyến dùng cả tập lưu
vực tại cùng mốc giờ. Dashboard đọc màu thử nghiệm qua Redis và nạp
release tác động sau khi Gold công bố.

### Tác động và định tuyến tạm

Ở góc nhìn Chuyên viên hoặc Cán bộ điều phối, Dashboard nhận sự kiện
`live_assessment.updated` rồi đọc tóm tắt tác động của phiên bản mới.
Lượt đọc đầu tính phơi nhiễm qua Neo4j và cache tóm tắt trong Redis.
Bản tạm ghim giờ hiệu lực, revision đánh giá, phiên bản đồ thị và snapshot
trạng thái đường. Áp dụng cùng bộ lọc theo phạm vi với các chức năng Gold.

Tab Định tuyến dùng đúng định danh của bản tác động tạm. Khi chọn A/B,
dịch vụ dùng mạng đường đã nạp và tính trạng thái các chiều từ mọi lưu vực
trong cùng mốc. Đường đóng theo bằng chứng đã ghim được loại đúng chiều.
Nếu revision đổi hoặc bản tạm hết hạn trong lúc tính, API yêu cầu tải lại.
Lượt xem tạm chỉ tính cho giờ đang chọn. Lưu kịch bản, báo cáo đường và xét
thêm các giờ tương lai dùng release Gold.

Khi Gold công bố cùng giờ, `assessment_set_id` và `graph_version`, web giữ
điểm A/B và tự tính lại theo release. Tóm tắt và tuyến tạm không ghi vào
các bảng Gold. Tháng ngoài mùa tiếp tục dùng hành vi Live đã cấu hình.

Với lịch vận hành của `gold_basin_flood_assessment`, lượt quét 30 phút còn
đọc audit Silver Weather Incremental đã hoàn tất trong 24 giờ gần nhất.
Gold xác nhận ID manifest và snapshot qua receipt trước khi tính các giờ
đích bị ảnh hưởng. Mốc đã có cùng đầu vào được bỏ qua. Cơ chế này xử lý
trường hợp Silver đã ghi và ACK nhưng thiếu sự kiện Airflow. Lịch bật bằng
`enable_operational_schedule` trong cấu hình Assessment. DAG
`gold_live_assessment` đọc cache PDIR theo lịch mùa riêng.

### Kiểm thử đợt 26–28/07/2025

Gán `REFERENCE_SET_ID` bằng ID từ lần publish trên môi trường đang dùng.
Lệnh phát lại dùng Parquet đã đối soát, chạy trên khóa Redis tách riêng
và xuất 72 mốc cho dashboard.

```bash
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.replay_live_trial \
  --reference-set-id "$REFERENCE_SET_ID" \
  --parquet dataset/qa/weather_calibration/live-event-20250726/weather/pdir_now/2025/live_event_review_pdir_20250723T1700.parquet \
  --labels - --output dataset/qa/weather_calibration/live-trial-dashboard \
  < docs/calibration/son-la-flood-labels-2025-07-25-28.json
```

Mở <http://127.0.0.1:8097/?mode=live&threshold_demo=2025-07> và đổi mốc giờ
trong lớp **Nguy cơ thử nghiệm**. Ca này kiểm tra receipt đến muộn, chống
lặp và khả năng chuẩn bị bộ Gold đủ lưu vực. Giờ nhận được mô phỏng sau
giờ hiệu lực 5 phút. Báo cáo thời gian xử lý đo riêng độ trễ của worker.

Lượt nghiệm thu ngày 21/12/2026 dùng đợt mưa tháng 7/2025, xử lý 72 mốc cho
179 lưu vực, kiểm tra thông báo trùng và đến muộn, đọc 150 quan hệ dòng chảy
từ KG và chuẩn bị một bộ Gold đủ 179 lưu vực. Báo cáo nằm trong
`dataset/lakehouse/staging/live-final-acceptance-2026-12-21/report.json`.
Trong 12.888 cặp lưu vực và giờ, có 6.491 cặp ở trạng thái `PARTIAL` chưa có
mức cảnh báo vì thiếu giá trị hoặc ngưỡng mưa dư. Bốn mốc có nhãn được đối
chiếu đều ở mức Theo dõi. Độ trễ p95 của worker trong ca phát lại là 0,144 giây.
Công bố Gold vận hành
và độ trễ từ lúc nguồn phát hành đến dashboard cần nghiệm thu bằng dữ liệu
Live mới trong mùa đã hiệu chỉnh.

GFS giữ từng cycle và chỉ trừ hai lead cùng gốc tích lũy. Thiếu lead trước,
thiếu trọng số hoặc độ phủ thấp thì giá trị là null. Bảng ngưỡng operational
cần khớp nguồn, mùa và cửa sổ trước khi dùng giá trị mới để công bố cảnh báo.
