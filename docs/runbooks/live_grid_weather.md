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
Khi đổi lưu vực, trạng thái đang tải, lỗi truy vấn và không có số liệu là
ba trường hợp riêng. Bản tạm chỉ cập nhật thời tiết. Mức cảnh báo,
tác động và tuyến đường vẫn theo cùng release Gold. Historical Replay
dùng timeline đã ghim.

GFS giữ từng cycle và chỉ trừ hai lead cùng gốc tích lũy. Thiếu lead trước,
thiếu trọng số hoặc độ phủ thấp thì giá trị là null. Bảng ngưỡng operational
cần khớp nguồn, mùa và cửa sổ trước khi dùng giá trị mới để công bố cảnh báo.
