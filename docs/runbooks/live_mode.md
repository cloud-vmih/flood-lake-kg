# Vận hành Live Mode trên dashboard Sơn La

Chạy các lệnh từ thư mục gốc của repo. Nếu Airflow, Spark và Trino đã chạy,
bạn đã unpause các DAG thời tiết và cấu hình `.env` từ trước, **bắt đầu ở bước 2**.

## 1. Bật hạ tầng và unpause DAG

Máy đã có dữ liệu cần AOI thủy văn Sơn La, `silver.dim_basin`,
`silver.source_grid` và `silver.grid_basin_weight` tương ứng với từng nguồn.
Nếu là máy mới, hoàn thành [khởi tạo lakehouse và nạp dữ liệu](../../README.md)
trước khi chạy collector.

Kiểm tra hai dòng trong `.env`. Viết liền tên nguồn, không thêm dấu cách sau dấu phẩy.

```dotenv
WEATHER_GRID_STREAM_SOURCES=gfs_surface,pdir_now,gsmap_now
WEATHER_INCREMENTAL_ENABLED=true
```

Nếu hạ tầng đang tắt, chạy lệnh sau. Lệnh này chưa bật collector và dashboard.

```bash
make lakehouse-all-up
```

Nếu vừa đổi cấu hình khi Airflow đang chạy, đợi task đang chạy kết thúc rồi
nạp lại biến môi trường. Bỏ qua lệnh này nếu vừa bật hạ tầng với cấu hình mới.

```bash
docker compose up -d --no-deps --wait airflow-api-server airflow-scheduler airflow-dag-processor
```

Trên [Airflow](http://127.0.0.1:8080), unpause bốn DAG sau. Có thể dùng lệnh
dưới đây thay cho thao tác trên giao diện.

```bash
for dag_id in gsmap_now_ingest pdir_now_ingest gfs_surface_ingest silver_weather_incremental; do
  docker compose exec -T airflow-scheduler airflow dags unpause "$dag_id"
done
```

**Không cần bấm Trigger.** Với nguồn có trong `WEATHER_GRID_STREAM_SOURCES`,
Airflow đặt lịch DAG nguồn thành `None`. Collector kiểm tra nguồn, còn
`grid-weather-archive` tạo run khi nhận thông báo Kafka. Nếu chỉ unpause
DAG, sẽ không có tiến trình đi lấy file mới. IFS, ERA5-Land và GSMaP Standard
vẫn có lịch riêng.

## 2. Bật collector, worker và archive

```bash
docker compose --profile live --profile live-grid up -d \
  grid-weather-collector grid-weather-worker grid-weather-archive
```

Compose tự khởi động Kafka, tạo topic và bật Redis. Cả ba service dùng
image Airflow của project. Nếu chưa có image, chạy `make lakehouse-airflow-build`
rồi chạy lại lệnh trên.

| Nguồn | Khoảng nghỉ giữa hai lần kiểm | Dữ liệu cần xem |
|---|---|---|
| GSMaP NOW | 60 giây | Mưa một giờ, mốc kết thúc ở phút 00 và 30 |
| PDIR-Now | 60 giây | Mưa theo giờ tròn |
| GFS | 180 giây | Dòng chảy bề mặt theo kỳ dự báo và giờ hiệu lực |

Tần suất kiểm tra không phải tần suất nguồn phát hành dữ liệu. Nếu chưa có
file mới, collector có thể chạy bình thường mà Airflow chưa tạo thêm run.

```text
Nguồn → Collector → Raw trên MinIO → Kafka
                                     ├─ Worker → Redis → API → Dashboard
                                     └─ Archive → DAG nguồn → Bronze → Silver incremental
```

Worker dùng trọng số Silver để tính nhanh theo lưu vực. Dashboard có thể
hiện số liệu tạm trước khi Airflow hoàn tất. Muốn xác nhận đã lưu lâu dài,
kiểm tra run của DAG nguồn và `silver_weather_incremental` ở bước 4.

## 3. Mở dashboard

```bash
docker compose --profile query up -d --wait dashboard-routing dashboard-api dashboard-web
```

Nếu vừa sửa code web hoặc API, thêm `--build` sau `up`. Mở
[dashboard Trực tiếp](http://127.0.0.1:8097/?mode=live), chọn một lưu vực
và mở lớp **Lượng mưa** hoặc **Runoff**. So sánh **Hiện tại** với
**Mốc nguồn**. Với GFS, phân biệt giờ phát hành dự báo và giờ hiệu lực.
Giờ trên web là UTC+7, hậu tố `Z` trong log là UTC.

## 4. Xác nhận luồng đang hoạt động

```bash
docker compose --profile live --profile live-grid ps -a \
  kafka kafka-topic-init redis grid-weather-collector grid-weather-worker grid-weather-archive
docker compose --profile live exec -T redis redis-cli ping
docker compose --profile live --profile live-grid logs -f --tail=80 \
  grid-weather-collector grid-weather-worker grid-weather-archive
```

Redis phải trả `PONG`. `kafka-topic-init` chạy một lần rồi thoát với mã 0.
Ba service `grid-weather-*` cần ở trạng thái chạy. Nhấn `Ctrl+C` để thoát
màn hình log, các container vẫn chạy nền.

| Dấu hiệu | Cách đối chiếu |
|---|---|
| `grid_receipt_ready` | Collector đã chuẩn bị file và thông tin Raw. Ghi lại `event_id`. |
| `grid_receipt_sent` | Kafka đã xác nhận nhận thông báo cho `event_id` đó. |
| `grid worker event=… status=LATEST` | Worker đã cập nhật bản mới nhất trong Redis. `HISTORICAL` hoặc `REPLAY` có thể giữ nguyên mốc mới nhất. |
| Airflow có run `grid_stream__<event_id>__1` | Archive đã yêu cầu DAG nguồn xử lý file. Kiểm tra trạng thái run và các lần thử tiếp theo nếu có. |
| Bronze có thay đổi được công bố | Kiểm tra `silver_weather_incremental` xử lý đúng nguồn và cửa sổ. Một run Silver có thể nhận nhiều thay đổi. |

### Khi dữ liệu đứng yên

| Hiện tượng | Xử lý |
|---|---|
| DAG nguồn hiện `Schedule: None` | Kiểm tra ba service bước 2. Đây là lịch dự kiến khi collector phụ trách tải. |
| `grid source deferred` hoặc `grid collector will retry` | Xem `source` và `error` trong log. Kiểm tra truy cập nguồn, lưới đã đăng ký và AOI. Với GSMaP, xem [đường HTTPS dự phòng](live_grid_weather.md). |
| Có `ready` nhưng chưa có `sent` | Kiểm tra Kafka và `kafka-topic-init`. Collector thử gửi lại thông báo còn chờ. Giữ nguyên file SQLite trong staging. |
| Có `sent` nhưng Airflow chưa có run | Kiểm tra log archive, kết nối Airflow API và trạng thái unpause của DAG nguồn. |
| Worker trả `REJECTED` hoặc `NO_DATA` | Kiểm tra chất lượng object và các cửa sổ hợp lệ. Kiểm tra cả trọng số nếu giá trị theo lưu vực bị trống. |
| Web có dữ liệu nhưng mốc cũ | API có thể đang dùng Silver khi Redis thiếu dữ liệu. Đối chiếu giờ hiệu lực với log worker và run Silver trước khi trigger lại. |

## 5. Bật thêm khi cần

### Tomorrow.io theo phút

Luồng này dùng chung Kafka và Redis. Cần `TOMORROW_API_KEY` và
`LIVE_MONITOR_OPERATOR_TOKEN` trong `.env`. Nếu máy chưa có ledger, làm
[bước khởi tạo Tomorrow.io](../tomorrow_pilot_manual.vi.md#chạy-trên-dashboard-chính)
một lần. Giữ ledger hiện có để bảo toàn lịch sử phiên và hạn mức.

```bash
docker compose --profile live --profile live-worker up -d --wait \
  live-api tomorrow-collector tomorrow-relay tomorrow-stream
```

Trên dashboard Trực tiếp, vào **Dự báo mưa theo phút**, chọn lưu vực và
điểm đã cấu hình, nhập mã điều khiển rồi bấm **Xem dự báo**. Phiên mở từ
web kéo dài 30 phút. Collector chỉ gọi API khi có phiên còn hiệu lực.
Không cần bật DAG Tomorrow.io để mở phiên thủ công. Hai DAG
`tomorrow_forecast_archive` và `tomorrow_adaptive_monitoring` phục vụ lưu
lịch sử và quản lý phiên tự động theo [hướng dẫn riêng](../tomorrow_pilot_manual.vi.md).

### Ngưỡng Live, tác động và định tuyến thử nghiệm

Chỉ xem thời tiết thì có thể bỏ qua phần này. Muốn công bố đánh giá thử
nghiệm, đặt `DASHBOARD_LIVE_TRIAL_ENABLED=true`, `LIVE_PDIR_GOLD_ENABLED=true`
và gán `LIVE_PDIR_REFERENCE_SET_ID` bằng ID thực do
`gold_basin_scs_cn_reference` công bố ở chế độ `publish_live_pdir_trial`.
Nạp lại Airflow và chạy lại lệnh ở bước 2–3 sau khi đổi cấu hình.

Unpause `kg_graph_sync`, `gold_live_pdir_assessment` và
`gold_impact_and_publish`. Kiểm tra [graph đã READY](kg_graph_sync.md).
Gold kiểm tra bản PDIR-Now trong Redis mỗi 5 phút **chỉ trong tháng 6–9**
theo giờ Việt Nam. Ngoài mùa, `OUT_OF_SEASON` là trạng thái dự kiến.
Mưa và runoff vẫn hiển thị. Tác động và tuyến dùng bản Gold đã công bố,
có thể khác mốc thời tiết tạm. Xem [điều kiện công bố](live_grid_weather.md#ngưỡng-đã-công-bố-và-release-tác-động).

## 6. Tạm dừng và chạy lại

Để ngừng tải mới nhưng vẫn xử lý các thông báo đã gửi, chỉ dừng collector.

```bash
docker compose --profile live --profile live-grid stop grid-weather-collector
```

Khi đã xử lý xong phần đang chờ, có thể dừng thêm worker và archive.

```bash
docker compose --profile live --profile live-grid stop grid-weather-worker grid-weather-archive
```

Nếu đã bật Tomorrow.io, dừng riêng các service của luồng đó khi cần.

```bash
docker compose --profile live --profile live-worker stop \
  tomorrow-collector tomorrow-relay tomorrow-stream live-api
```

Các lệnh trên giữ Kafka, Redis và lakehouse đang chạy. Không xóa volume
hoặc ledger để khởi động lại. Bật lại bằng bước 2 và phần Tomorrow.io nếu
cần. Nếu máy nghỉ lâu, kiểm tra khoảng trống trong Bronze và Silver rồi
[backfill theo nguồn](../../src/flashflood_data/pipelines/weather_ingest/README.md).
Collector Live chỉ kiểm tra các mốc gần đây.
