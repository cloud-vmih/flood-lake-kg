# FloodLakeKG Web GIS

Mở [dashboard Sơn La](http://127.0.0.1:8097/) sau khi bật hai service web và API.

```bash
docker compose --profile query up -d --build --wait dashboard-api dashboard-web
```

- **Phát lại lịch sử** chọn timeline đã công bố cho phạm vi Sơn La. Có thể phát, tạm dừng, đổi tốc độ và tua theo từng giờ. Bản đồ, chi tiết basin và cửa sổ đánh giá đọc cùng `release_id` và giờ hiệu lực. Giờ thiếu release được hiển thị riêng và bản đồ được xóa khỏi mốc đó.
- **Trực tiếp** tìm release operational và kiểm lại mỗi 30 giây. Khi chưa có release hoặc dữ liệu quá hạn, giao diện hiện trạng thái tương ứng.
- Chọn basin bằng cách nhấn trên bản đồ hoặc chọn mã trong danh sách. Chú giải bản đồ dựa trên đánh giá CURRENT 3 giờ. Phần chi tiết hiển thị các cửa sổ 1/3/6 giờ mà release đã ghim.
- Mở tab **Định tuyến**, chọn **Điểm đi** và **Điểm đến**, rồi nhấn **Tìm tuyến**. Ghim A và B nằm tại tọa độ nối vào mạng đường. Đường xanh là tuyến chính. Đường tím nét đứt là tuyến ít dốc hơn hoặc tuyến vòng, theo nhãn cạnh bản đồ. Cả hai phương án dùng trạng thái đường của cùng mốc. Nếu chỉ tìm được tuyến chính, panel hiển thị thông báo. Đổi mốc sẽ xóa kết quả tuyến cũ. Release thử nghiệm hiện nhãn **Mô phỏng**.
- Mở timeline cụ thể qua `?replay=<replay_run_id>` hoặc mở một release hồi cứu qua `?release=<release_id>`. Với release nhiều target, thêm `&target=<ISO-8601>`. Dùng `?mode=live` để vào Live trực tiếp.

Nginx phục vụ UI và chuyển các request `/api/` tới FastAPI qua mạng Compose.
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
