# Chạy streaming Tomorrow.io

## Chạy trên dashboard chính

Từ gốc repo, đặt hai giá trị trong `.env`:

```dotenv
TOMORROW_API_KEY=<API key Tomorrow.io>
LIVE_MONITOR_OPERATOR_TOKEN=<mã điều khiển do bạn đặt>
```

Nếu máy chưa có image Airflow của project, chạy `make lakehouse-airflow-build`.
Tạo thư mục Raw và ledger trên volume chung. Lệnh giữ ledger hiện có để
giữ lịch sử quota và phiên theo dõi.

```bash
docker compose --profile live --profile live-worker run --rm --no-deps \
  --entrypoint sh tomorrow-collector -ec '
    mkdir -p /opt/flashflood/pilot/raw
    if [ ! -e /opt/flashflood/pilot/controller.sqlite ]; then
      flashflood-data monitor-tomorrow init --ledger /opt/flashflood/pilot/controller.sqlite
    fi'

docker compose --profile live --profile live-worker up -d --wait \
  live-api tomorrow-collector tomorrow-relay tomorrow-stream
docker compose --profile query up -d --build --wait dashboard-routing dashboard-api dashboard-web
```

Mở [dashboard Trực tiếp](http://127.0.0.1:8097/?mode=live), vào **Tổng quan**
hoặc **Bản đồ** và tìm **Dự báo mưa theo phút** ở khung bên phải. Chọn lưu
vực `4120068000`, điểm `sonla-pilot-01`, nhập mã điều khiển và bấm **Xem dự
báo**. Collector bắt đầu gọi API khi có phiên còn hiệu lực. Phiên từ web
kéo dài 30 phút. Biểu đồ tự nhận bản mới qua SSE khi Spark đã cập nhật Redis.

```bash
docker compose --profile live --profile live-worker logs -f --tail=50 \
  tomorrow-collector tomorrow-relay tomorrow-stream live-api
```

Để dừng phiên sớm, dùng phần điều khiển trên [trang pilot](http://127.0.0.1:8092/live/?scope_id=sonla-pilot&location_id=sonla-pilot-01).
Luồng hiển thị chạy với các service Compose. Xem các mục dưới đây nếu muốn
ghi lịch sử vào Iceberg bằng Airflow hoặc tự mở phiên theo release Gold.

## Chạy từng bước để kiểm tra

Chạy các lệnh từ thư mục gốc `flood-lake-kg` trong Bash, có
`.venv` và `TOMORROW_API_KEY` trong `.env`. Dùng cùng một ledger cho
tài khoản trong suốt pilot để giữ lịch sử quota. Nếu môi trường chưa cài
Kafka client, chạy `.venv/bin/python -m pip install -e '.[live]'`.

## 1. Bật hạ tầng

```bash
docker compose --profile live up -d --wait minio kafka redis live-api
docker compose --profile live run --rm kafka-topic-init
```

MinIO giữ JSON gốc. Kafka giữ địa chỉ file để Spark biết cần đọc gì.
Redis giữ dự báo còn hiệu lực và FastAPI đưa dự báo lên màn hình.
Khởi động các dịch vụ này chưa gọi Tomorrow.io.

## 2. Mở phiên và gọi đúng một lượt

```bash
PILOT_DIR="$PWD/dataset/lakehouse/staging/tomorrow-pilot"
mkdir -p "$PILOT_DIR/raw"
LEDGER="$PILOT_DIR/controller.sqlite"
pilot() { .venv/bin/flashflood-data monitor-tomorrow "$@"; }

if [ ! -e "$LEDGER" ]; then
  pilot init --ledger "$LEDGER"
fi

pilot start --ledger "$LEDGER" --basin-id 4120068000 \
  --location-id sonla-pilot-01 --latitude 21.563180 --longitude 103.602509 \
  --poll-minutes 2 --duration-minutes 10
pilot tick --ledger "$LEDGER" --output-dir "$PILOT_DIR/raw"
```

`start` in `session_id`; giữ lại ID để đóng phiên. `tick` kiểm lịch và
quota rồi gọi tối đa một lần. Khi thấy `SAVED`, mở thư mục `raw_dir` in ra
để xem `response.json` và `metadata.txt`. Nếu thấy `NO_POLL`, dùng
`pilot status --ledger "$LEDGER"` để xem `next_poll` và hạn phiên.
Mốc trong trạng thái controller dùng UTC; dashboard hiển thị UTC+7.

## 3. Theo dấu forecast qua MinIO và Kafka

```bash
pilot archive --ledger "$LEDGER" --scope-id sonla-pilot
pilot outbox --ledger "$LEDGER"
pilot send --ledger "$LEDGER"
pilot outbox --ledger "$LEDGER"
```

Sau `archive`, receipt trong outbox có `event_id` và `payload_uri`.
`send` in `{"sent": 1}` khi có một receipt mới được xác nhận. Sau đó
`outbox` trống nếu không còn receipt nào khác. Nếu lần poll trả cùng
revision đã xử lý, bước gửi có thể in `{"sent": 0}`.

Có thể thay `archive` và `send` bằng một lệnh:

```bash
pilot relay --ledger "$LEDGER" --scope-id sonla-pilot
```

Thêm `--watch` nếu muốn một terminal riêng xử lý receipt liên tục. Relay
chỉ dùng capture đã lưu nên không gọi API và không tiêu quota.

## 4. Cho Spark xử lý rồi xem dashboard

Chạy Spark một lượt. Nếu dịch vụ `tomorrow-stream` đang chạy liên tục với
cùng state directory, để nó xử lý và bỏ qua lệnh chạy một lượt bên dưới.

```bash
docker compose --profile live run --rm tomorrow-stream --once \
  --scope-id sonla-pilot --state-dir /opt/flashflood/stream-state/tomorrow-pilot \
  --redis-host redis
```

Mở [Live pilot Sơn La](http://127.0.0.1:8092/live/?scope_id=sonla-pilot&location_id=sonla-pilot-01).
Nếu Spark in `CACHED`, màn hình có thể hiển thị forecast còn hiệu lực.
Biểu đồ nằm ở 0 khi nguồn trả mưa 0 mm/h. Nếu Spark in `EXPIRED`, mẫu đã
quá hạn cache. Dự báo hợp lệ không cần giá trị mưa dương.

## 5. Tự kiểm chứng lượt cập nhật thứ hai

1. Đợi qua mốc `next_poll` trong `status`, thường là khoảng 2 phút sau lượt
   đầu với cấu hình trên. Giữ trang dashboard mở.
2. Chạy lại `tick`, sau đó dùng `relay` và cho Spark xử lý như bước 4.
   Đối chiếu `event_id` hoặc giờ **Thu nhận** trên trang. Nếu nguồn trả cùng
   revision, hệ thống giữ bản hiện hành và không làm mới TTL.
3. Chạy lại `relay` với cùng ledger để thấy không còn receipt cần gửi.
   Chạy lại Spark với cùng checkpoint để kiểm tra không xử lý lại offset cũ.
4. Đóng phiên bằng `pilot stop SESSION_ID --ledger "$LEDGER"`. Có thể mở
   một phiên khác sau đó trên cùng ledger. Forecast đang xem vẫn hiển thị
   tới hạn dùng; đóng phiên dừng các lượt poll mới.

Để thử retry Kafka mà không dừng broker thật, trước khi gửi một receipt mới
hãy chạy `pilot send --ledger "$LEDGER" --bootstrap-servers 127.0.0.1:1`.
Lệnh sẽ lỗi kết nối. Dùng `outbox` để xem receipt vẫn đang chờ rồi gửi lại
với broker mặc định. Thử lại sender không gọi Tomorrow.io.

## Chạy liên tục sau bài thử thủ công

Khi đã nhìn rõ từng bước, có thể mở một phiên mới và dùng ba worker:

- Collector: `pilot run --ledger "$LEDGER" --output-dir "$PILOT_DIR/raw"`.
- Relay: `pilot relay --ledger "$LEDGER" --scope-id sonla-pilot --watch`.
- Spark: `docker compose --profile live up -d tomorrow-stream`.

Trong terminal mới, khai báo lại các biến và hàm `pilot` ở bước 2.
Collector gọi theo lịch tới khi phiên đóng hoặc hết hạn. Relay tiếp tục
xử lý capture còn chờ sau khi collector dừng. Dừng relay bằng Ctrl+C.

Có thể chạy collector và relay bằng Compose sau khi đã tạo ledger và thư
mục Raw ở bước 2. Dừng các worker CLI đang chạy trước khi chuyển qua Compose.

```bash
docker compose --profile live --profile live-worker up -d \
  tomorrow-collector tomorrow-relay tomorrow-stream live-api
```

Collector chờ phiên mở rồi mới gọi Tomorrow.io. Để mở và đóng phiên ở
dashboard, đặt `LIVE_MONITOR_OPERATOR_TOKEN` trong `.env` và tạo lại
`live-api`. Mở màn hình pilot, nhập mã điều khiển rồi chọn **Mở phiên
30 phút**. Mọi thao tác mở/đóng phiên đều cần mã. Dashboard đọc dữ liệu
bình thường khi chưa cấu hình mã. Dịch vụ Spark mặc định dùng thư mục
checkpoint `tomorrow-pilot-notify` và phát thông báo Kafka khi Redis đã
ghi phiên bản hiện hành.

### Dựng lại bộ nhớ dự báo khi mất Redis

Dừng dịch vụ Spark đang đọc luồng rồi chạy lại với một thư mục checkpoint
mới. Spark đọc từ đầu phần Kafka còn lưu và kiểm tra lại dữ liệu gốc trên
MinIO. Các bản đã hết hạn bị bỏ qua. Bản được dựng lại giữ thời hạn tính
từ lần thu nhận gốc.

```bash
docker compose --profile live stop tomorrow-stream
docker compose --profile live run --rm --no-deps tomorrow-stream \
  --once --state-dir "/opt/flashflood/stream-state/recovery-$(date +%s)" \
  --scope-id sonla-pilot --redis-host redis --notify-kafka
docker compose --profile live up -d tomorrow-stream
```

Kiểm tra API trả về dự báo mới nhất còn hiệu lực sau lần chạy. Nếu
không còn bản nào hợp lệ, API chờ dữ liệu mới từ collector.

Bài thử trong phạm vi riêng gửi bản giả lập 12 mm/h trước bản cũ hơn
6 mm/h. Spark ghi bản 12 mm/h và giữ nguyên khi đọc bản đến muộn.
Đọc lại Kafka và MinIO vào một Redis trống khôi phục cùng revision
với lượng mưa 0,2 mm và cùng hạn dùng.

## Lưu lịch sử bằng Airflow

DAG `tomorrow_forecast_archive` chạy theo yêu cầu. Cấu hình cần
`partition`, `offset` và `scope_id` của receipt trong
`weather.payload.ready.v1`. Có thể gửi kèm `event_id` để kiểm tra chắc
chắn đúng receipt. Ví dụ dùng receipt Sơn La đã gửi trong pilot:

```bash
docker compose build airflow-scheduler
docker compose run --rm --no-deps airflow-scheduler airflow dags test \
  --conf '{"partition":1,"offset":5,"scope_id":"sonla-pilot","event_id":"9ae265aefc9bfd7f879f4fb1e3a6454cc8d846130fba1a6001747917722ea516","smoke_namespace":"smoke_tomorrow_airflow"}' \
  tomorrow_forecast_archive
```

Trước khi chạy, PostgreSQL, MinIO, Polaris và Kafka cần sẵn sàng.
`smoke_namespace` tách bảng thử nghiệm. Bỏ trường này khi chủ định ghi
`bronze.tomorrow_1min_forecast` và `meta`. DAG đọc receipt ở đúng vị trí,
xác minh manifest và kiểm tra checksum của file Raw. Sau khi ghi, output
task có `rows`, `bronze_snapshot_id` và `pipeline_run_id`.
Lặp lại cùng cấu hình để đối chiếu snapshot Bronze và truy lineage.
DAG không gọi Tomorrow.io và không thay đổi offset của Spark.

### Chạy theo lô

Để thử consumer riêng trong namespace cách ly:

```bash
docker compose run --rm --no-deps airflow-scheduler airflow dags test \
  --conf '{"mode":"batch","scope_id":"sonla-pilot","smoke_namespace":"smoke_tomorrow_batch"}' \
  tomorrow_forecast_archive
```

Lặp lại với cùng scope và namespace để tiếp tục từ offset đã xác nhận.
DAG chỉ commit offset Kafka sau khi đã ghi Bronze, Meta hoặc bằng chứng
quarantine. Nếu MinIO hoặc Iceberg chưa sẵn sàng, lô được đọc lại từ offset
cũ. Consumer mới đọc từ đầu phần topic còn được Kafka lưu.

Để lên lịch mỗi 5 phút, đặt `TOMORROW_ARCHIVE_ENABLED=true` trong `.env`,
tải lại DAG processor, rồi unpause riêng DAG này trong Airflow. Lịch được
đọc khi DAG processor nạp DAG. Nếu đổi đường dẫn ledger hoặc namespace
smoke qua biến môi trường, tải lại scheduler khi các task đang chạy đã xong.
Khi thử lịch tự động, đặt thêm
`TOMORROW_ARCHIVE_SMOKE_NAMESPACE=smoke_tomorrow_schedule` để lượt tự chạy
dùng bảng và nhóm đọc Kafka riêng. Giữ nguyên tên này giữa các lần chạy
để DAG tiếp tục từ offset đã xác nhận. Khi chuyển sang ghi chính thức,
xóa giá trị cấu hình này rồi tải lại các dịch vụ Airflow.
Archive chính thức tự tìm `tomorrow-pilot/controller.sqlite` trong staging
chung và đồng bộ audit của các lượt gọi trong bảy ngày gần nhất. Dùng
`TOMORROW_PILOT_LEDGER` nếu ledger nằm ở đường dẫn tùy chỉnh hoặc muốn đồng
bộ audit trong namespace smoke. Những ledger cũ giữ các trường thời điểm gửi và
HTTP status là null cho lượt gọi đã xảy ra trước khi bổ sung audit.

Lượt do scheduler tự tạo lúc 09:50 UTC ngày 14/12/2026 trong Airflow
cách ly đã ghi 360 dòng Bronze từ sáu revision và đồng bộ audit của
năm lượt gọi. Bài thử lưu bù riêng dùng cùng nhóm đọc Kafka lần thứ hai
ghi thêm 0 dòng.

## Kết quả kiểm thử pilot ngày 14/12/2026

Hai request thật tại `sonla-pilot-01` đều trả HTTP 200. Mỗi mẫu có đủ 60
mốc dự báo một phút. Cả hai mẫu đều có cường độ mưa 0 mm/h ở mọi mốc.

| Thu nhận theo giờ Việt Nam | Từ response đến Redis | Từ response đến SSE |
| --- | ---: | ---: |
| 10:19:00 | 5,81 giây | 6,04 giây |
| 10:28:43 | 16,32 giây | 16,95 giây |

Spark và relay được khởi động lại giữa hai lượt. Lượt đầu do collector
chạy theo lịch. Tiến trình kiểm thử dừng trước lượt kế tiếp, nên lượt thứ
hai dùng một phiên ngắn mới và gọi `tick` đúng một lần sau khi restart.
Bài thử này xác nhận Live nhận được dự báo ở cả hai lượt. Kết quả đo SSE
là thời điểm client nhận thông báo, chưa đo thời điểm trình duyệt vẽ biểu đồ.

Airflow chạy tay trong namespace `smoke_tomorrow_acceptance_20261214`.
Đối chiếu theo ID của hai request cho kết quả 120 dòng Bronze, gồm 60 mốc
duy nhất mỗi revision. Mỗi request có bản ghi HTTP 200 và dấu vết từ
object Raw đến snapshot Bronze trong Meta. Sau khi batch bắt kịp đến
offset kế tiếp 9 của partition 1, chạy lại cùng consumer group ghi thêm
0 dòng. Lịch Airflow định kỳ vẫn tắt.

Bài test tự động dùng HTTP giả lập và đồng hồ mô phỏng xác nhận collector
lưu hai capture trong cùng một phiên, lúc mở và sau 120 giây. Ledger ghi
cùng mã phiên cho cả hai lượt. Collector tự thoát khi phiên hết hạn ở
giây 240. Bài test dùng 0 request Tomorrow.io.

### Xác nhận lịch với Tomorrow.io thật

Collector tự gọi hai lượt trong cùng phiên ba phút vào 10:37:06 và
10:39:06 giờ Việt Nam ngày 14/12/2026, cách nhau đúng 120 giây theo ledger.
Cả hai lượt trả HTTP 200 và mỗi lượt tạo một bản forecast 60 mốc. Live
API hiển thị lần lượt cả hai bản. Phiên tự hết hạn sau hai lượt.

DAG chạy thủ công trong namespace thử nghiệm ở trên, ghi 120 dòng Bronze
và truy được từng dòng về Raw qua Meta. Audit ghi đủ hai HTTP request
cùng mã phiên. Chạy lại cùng consumer group ghi thêm 0 dòng, với offset
kế tiếp của partition 1 là 11 sau lô có dữ liệu. Lịch Airflow vẫn tắt.
Cả hai bản đều có đủ trường cường độ mưa và tất cả đều là 0 mm/h. Vẫn
cần mẫu thật có mưa dương để kiểm chứng đầu vào Silver.

### Kiểm thử đầu vào Silver

Rà lại năm response thật đã lưu tại Sơn La. Cả 300 mốc đều có trường
cường độ mưa và đều bằng 0 mm/h. Bài kiểm thử tổng hợp dùng hai điểm
giả lập có cường độ 6 và 18 mm/h, trọng số 25% và 75%. Kết quả là
15 mm/h, tương đương 0,25 mm trong một phút. Ở phút kế tiếp, điểm chiếm
75% thiếu cường độ mưa và điểm còn lại báo 0. Độ phủ giảm xuống 25%,
thấp hơn ngưỡng thử 75%, nên lượng mưa basin để null với trạng thái
`PARTIAL`. Bộ trọng số và ngưỡng này chỉ phục vụ bài test.

### Chạy Bronze → Silver từ dữ liệu đã lưu

Trong môi trường CLI đã kết nối Polaris, chạy lệnh dưới đây để tái tạo
dự báo cho phiên Sơn La ở trên. Lệnh ghim snapshot Bronze tại lúc chạy,
chọn revision mới nhất còn trong cửa sổ thu nhận một giờ tính đến
`--as-of`, rồi ghi mapping và forecast basin trong namespace thử nghiệm.
Lệnh không đọc lại file Raw hoặc gọi Tomorrow.io.

```bash
.venv/bin/flashflood-data process-tomorrow-silver \
  --mapping config/pipelines/weather/tomorrow_sonla_pilot_points.json \
  --smoke-namespace smoke_tomorrow_acceptance_20261214 \
  --as-of 2026-12-14T03:39:08Z \
  --start 2026-12-14T03:40:00Z --end 2026-12-14T04:40:00Z \
  --min-coverage 1
```

Mapping thử nghiệm gắn điểm `sonla-pilot-01` với basin `4120068000`.
Trọng số 1 và ngưỡng 1 yêu cầu điểm duy nhất có giá trị mưa. Độ phủ
100% ở đây là độ phủ của các điểm có trong mapping. Cần xác minh
độ phủ địa lý và trọng số trước khi dùng mapping cho cả basin.

Mapping `sonla-pilot-single-point-v2` ghim phiên bản
`basin-ab344014e22c8b59` của `silver.dim_basin`, kiểm tra tại snapshot
`983238050649911121`. Tọa độ 21.563180°B, 103.602509°Đ nằm trong đúng
polygon HydroBASINS level 12 của basin `4120068000` ở cả shapefile và
bảng Silver. Khoảng cách gần nhất tới biên shapefile là khoảng 2,9 km
khi đo trong UTM 48N. Bản ghi `dim_basin` mang trạng thái `warning`.
Việc kiểm tra polygon xác nhận quan hệ điểm–basin cho pilot. Độ đại diện
của điểm với mưa trên basin vẫn cần đánh giá bằng dữ liệu mưa.

Kiểm thử Docker với bản Bronze thật của Sơn La ghi 60 mốc Silver duy
nhất, tất cả đạt `PASS`. Chạy lại giữ nguyên snapshot Bronze, mapping
và Silver. Bài thử ghi lineage từ snapshot Bronze và mapping sang
snapshot Silver trong Meta.

#### Chạy Silver sau archive trong Airflow

Truyền khối `pilot_silver` khi chạy tay DAG để chạy task Silver sau
khi task archive thành công. Task dùng mapping Sơn La trong repo. Có
thể tổng hợp lại từ Bronze ngay cả khi Kafka không có receipt mới.

```bash
docker compose run --rm --no-deps -T airflow-scheduler airflow dags test \
  --conf '{"mode":"batch","scope_id":"sonla-pilot","smoke_namespace":"smoke_tomorrow_acceptance_20261214","pilot_silver":{"as_of":"2026-12-14T03:39:08Z","valid_start":"2026-12-14T03:40:00Z","valid_end":"2026-12-14T04:40:00Z"}}' \
  tomorrow_forecast_archive
```

Nếu không truyền khối này, DAG chỉ archive. Job Silver pilot chỉ ghi
trong namespace `smoke_*` và không gọi Tomorrow.io.

## Tự mở phiên theo mức ưu tiên

DAG `tomorrow_adaptive_monitoring` nhận sự kiện công bố Gold Impact và
kiểm tra lại mỗi 5 phút. DAG đọc bản công bố còn hiệu lực mới nhất theo
mốc đánh giá, rồi đọc chính snapshot Gold đã ghim. Dùng đúng phạm vi
operational, đánh giá `CURRENT` 3 giờ, phiên bản ngưỡng đã chọn và phiên
bản lưu vực khớp cấu hình điểm. Phiên chỉ được mở khi dòng đánh giá đủ
dữ liệu và có mức `PRIORITY_REVIEW`.

Phiên tự động kéo dài tối đa 30 phút và hết hạn sớm hơn nếu bản công bố
hết hiệu lực. Bản đánh giá mới đủ điều kiện có thể gia hạn. Sau hai mốc
đánh giá đủ dữ liệu có mức `MONITOR` hoặc `NOT_FLAGGED`, DAG đóng phiên
tự động và chờ 30 phút trước khi có thể mở lại. Mốc thiếu dữ liệu không
tính vào hai mốc hạ mức. Việc đọc lại cùng một bản công bố không mở thêm
phiên. Phiên mở tay dùng chung lượt lấy dữ liệu nếu cùng điểm.

Để bật trong môi trường thử, cấu hình `TOMORROW_ADAPTIVE_ENABLED=true`,
`TOMORROW_ADAPTIVE_SCOPE_ID` bằng ID phạm vi trong bản công bố Gold,
`TOMORROW_ADAPTIVE_THRESHOLD_VERSION` bằng phiên bản ngưỡng được phép dùng,
và `TOMORROW_PILOT_LEDGER` trỏ đến cùng sổ SQLite của collector qua đường
dẫn trong Airflow. Tải lại các dịch vụ Airflow rồi mở lịch riêng cho DAG
này. Collector thực hiện các lượt gọi và áp dụng hạn mức hiện có.

### Kiểm tra kỹ thuật bằng đợt lũ đã lưu

Từ thư mục gốc, chạy bài thử bằng ảnh Airflow đã có:

```bash
docker compose run --rm --no-deps -T --user airflow --entrypoint bash airflow-scheduler \
  -c 'export PYTHONPATH="$PYTHONPATH:/home/airflow/.local/lib/python3.11/site-packages"; python /opt/flashflood/tools/smoke/tomorrow_adaptive_replay.py'
```

Bài thử đọc `dataset/replay_demo/replay.json` của đợt lũ Sơn La
26–27/07/2025, dùng đồng hồ lịch sử, sổ SQLite và kho Iceberg tạm. Ở
02:00 ngày 27/07, lưu vực `4120068000` đạt mức ưu tiên. Bài thử xác
nhận cấu hình khác phiên bản ranh giới bị chặn, cấu hình khớp mở đúng
một phiên, chạy lại không mở trùng và phiên hết hạn đúng giờ.

Sau khi mở phiên, phản hồi Tomorrow.io giả lập đi qua bộ lấy dữ liệu,
chuẩn hóa, bước ghi cache và lưu Bronze/Silver. Bài thử xác nhận 60 mốc
với lượng mưa 0,2 mm mỗi phút và chạy lại không sinh snapshot Bronze mới.
Lệnh dùng bản công bố và phản hồi giả lập, không tiêu quota Tomorrow.io.

Khi nghiệm thu vận hành, dùng bản đánh giá **Live đã công bố**, còn
hiệu lực và có cờ ưu tiên cho lưu vực đã cấu hình. Đối chiếu release ID
với phiên được tự mở, lần gọi thực tế, biểu đồ và dòng audit. Đo từ lúc
collector nhận phản hồi đến lúc trình duyệt vẽ xong biểu đồ. Có thể hoàn
tất bài kiểm tra kỹ thuật trước khi có trường hợp Live phù hợp.

## Đối chiếu dự báo với lượng mưa ghi nhận

Dùng các thư mục dự báo đã lưu và một CSV số liệu mưa độc lập. Mỗi dòng
CSV mô tả lượng mưa đo được trong trọn một phút tại đúng điểm hoặc trên
đúng phiên bản lưu vực.

```text
entity_type,entity_id,basin_version,valid_start,valid_end,rainfall_mm
```

`entity_type` nhận `point` hoặc `basin`. Để trống `basin_version` đối
với điểm. Hai mốc thời gian cần có múi giờ. Ô lượng mưa để trống biểu thị
thiếu số liệu, ô `0` biểu thị có ghi nhận và lượng mưa bằng 0.

```bash
flashflood-data evaluate-tomorrow /path/to/captures/tomorrow-1min.* \
  --mapping config/pipelines/weather/tomorrow_sonla_pilot_points.json \
  --observations sonla_rain_observations.csv
```

Báo cáo tách điểm và lưu vực, chia theo khoảng dự báo 15 phút và in số
mốc ghép được, số mốc có mưa, độ chệch, sai số tuyệt đối trung bình và
căn sai số bình phương trung bình. Khi bỏ tùy chọn `--observations`, lệnh
kiểm kê dữ liệu dự báo có sẵn. Không chia số liệu mưa theo giờ thành các
giá trị ước đoán theo phút để chấm sai số.

Lần chạy với năm bản Sơn La ngày 13–14/12/2026 chỉ có giá trị dự báo bằng 0.
Chưa có số liệu mưa cùng điểm hoặc lưu vực, cùng phút trong workspace để
tính sai số. Trước khi dùng dự báo để tính tín hiệu Gold hoặc đổi cảnh báo,
cần bổ sung các đợt mưa có số liệu ghép được và đánh giá riêng độ đại diện
của các điểm theo dõi trên lưu vực.
