# FloodLakeKG Web GIS

Mở [dashboard Sơn La](http://127.0.0.1:8097/) sau khi bật các service phục vụ web.

```bash
docker compose --profile query up -d --build --wait dashboard-routing dashboard-api dashboard-web
```

- **Tổng quan, bản đồ và lưu vực** hiển thị thứ hạng, mưa, CN, mưa dư, runoff và độ ẩm theo cửa sổ 1/3/6 giờ. Chọn lưu vực để xem nguồn, độ phủ, ngưỡng và căn cứ đánh giá đã lưu.
- **Phơi nhiễm và KG** đọc tác động đã công bố, mở lớp sông, công trình và đường có trong kết quả, và truy vấn quan hệ lân cận hoặc thượng/hạ lưu tối đa hai bước theo phiên bản graph của release.
- **Sự kiện lịch sử** hiển thị hồ sơ, bằng chứng và liên kết tới các phiên **Phát lại lịch sử** tương ứng. Có thể phát, tạm dừng và tua từng giờ. Bản đồ, biểu đồ, tác động và tuyến cùng ghim theo mốc. Giờ thiếu release vẫn giữ ranh giới và hiện trạng thái thiếu đánh giá.
- **So sánh tuyến** ghim A/B tại điểm nối vào mạng. Đường xanh là tuyến theo mức cảnh báo, tím là tuyến phụ khi có, nét chấm là tuyến ngắn nhất để đối chứng. Có thể bật chính sách bảo thủ và xét trước 1–6 giờ. Khi thiếu mốc xét trước, giao diện báo thiếu căn cứ cho tuyến theo rủi ro. Release thử nghiệm hiện nhãn **Mô phỏng**.
- **Trực tiếp** theo dõi cập nhật qua SSE và kiểm tra định kỳ. Kết quả thời tiết tạm hoặc Silver có nhãn riêng. Phần CURRENT/PROJECTED hiển thị trạng thái chờ khi chưa có Gold tương ứng.
- **Dự báo mưa theo phút** trong chế độ Trực tiếp lấy dữ liệu Tomorrow.io tại điểm đã cấu hình. Chọn lưu vực và điểm, nhập mã `LIVE_MONITOR_OPERATOR_TOKEN` rồi bấm **Xem dự báo** để mở phiên 30 phút hoặc dùng lại phiên đang mở. Bản mới cập nhật trên biểu đồ qua SSE. Phần này hiển thị được khi chưa có release Gold.
- Dùng `/events`, `/impact`, `/routing` hoặc `/basins/<basin_id>` để mở thẳng màn hình. Mở timeline cụ thể qua `?replay=<replay_run_id>`, release hồi cứu qua `?release=<release_id>` và Live qua `?mode=live`. Với release nhiều mốc, thêm `&target=<ISO-8601>`.

Nginx phục vụ UI và chuyển các request `/api/` tới FastAPI qua mạng Compose.
Các request dự báo tại điểm đi qua `live-api`. Để chạy đủ luồng lấy dữ liệu, bật các worker Tomorrow.io cùng `live-api`.

```bash
docker compose --profile live --profile live-worker up -d \
  live-api tomorrow-collector tomorrow-relay tomorrow-stream
```

FastAPI chuyển hai request định tuyến sang `dashboard-routing`, dịch vụ dùng lại
graph và thuật toán của panel định tuyến. Cả ba service chạy trong profile `query`.
[Công bố và kiểm tra timeline Historical Replay](../../docs/runbooks/historical-replay.md) · [Kiểm tra API và release mẫu](../../docs/runbooks/dashboard-release-smoke.md).

## Kiểm thử local

Từ thư mục `web/dashboard`, chạy các lệnh sau.

```bash
npm ci
npm run build
npx playwright install chromium
npm test
```

Đặt `DASHBOARD_CHROME=/usr/bin/google-chrome` nếu dùng Chrome có sẵn.
`npm run dev` chuyển các request API tới `127.0.0.1:8098`.

Khi stack local đã có phiên hồi cứu 26–27/07/2025, chạy bài kiểm thử dùng
trực tiếp release, graph và mạng đường đã công bố.

```bash
DASHBOARD_DATA_SMOKE=1 DASHBOARD_TEST_URL=http://127.0.0.1:8097 \
  npx playwright test published-data.spec.ts --workers=1
```
