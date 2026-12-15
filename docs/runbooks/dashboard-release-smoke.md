# Kiểm tra API dashboard theo release

Service `dashboard-api` đọc manifest và snapshot qua Trino. Khởi động bằng lệnh sau từ root dự án.

```bash
docker compose --profile query up -d --build --wait dashboard-api
```

Mở [Swagger UI](http://127.0.0.1:8098/docs) để truy vấn các endpoint.
`/health` kiểm tra tiến trình API và `/ready` kiểm tra khả năng đọc manifest qua Trino.

## Kiểm tra với trận 26–27/07/2025

1. Gọi `GET /api/v1/impact/releases/latest?scope_id=basins-2c75c47118ca1bb22cf92dbd&run_mode=retrospective`.
2. Dùng `release_id` trả về để gọi `GET /api/v1/map/layers/basins`.
3. Chọn một `basin_id` trên bản đồ rồi gọi `GET /api/v1/impact/basins/{basin_id}` với cùng `release_id`.
4. Nếu release có nhiều target, gửi thêm `target_time` có múi giờ. API trả 404 nếu target ngoài release.

Ngày 13/12/2026, smoke test Docker đã đọc release
`risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51`
có target `2025-07-26T19:00:00Z`, tức 02:00 ngày 27/07 ở Sơn La.
Bản đồ trả 179 basin. Basin `4120068000` trả assessment 3h và khai báo thiếu
cửa sổ 1h, 6h trong release. Discovery Live trả `NO_DATA` cho scope này.

API đã kiểm đọc snapshot assessment `2927064148987044077`, snapshot ranh giới
`8428447966213941176` và snapshot basin impact `9086647437325948275`.
Dashboard v2 có bài kiểm thử riêng trên dữ liệu thật cho KG, định tuyến,
timeline và bằng chứng sự kiện. [Lệnh chạy từ thư mục web](../../web/dashboard/README.md#kiểm-thử-local).

Smoke test trình duyệt qua `dashboard-web` cũng đọc đủ 179 basin và số liệu basin
`4120068000`. Chọn 6h hiện trạng thái thiếu vì release chỉ ghim 3h. Chuyển sang
Live hiện `NO_DATA` và xóa chi tiết basin hồi cứu khỏi màn hình.

Ngày 15/12/2026, bài kiểm thử Dashboard v2 chạy qua web và dữ liệu thật
trong khoảng 28 giây. API trả 179 ranh giới ở từng cửa sổ 1/3/6 giờ,
Neo4j trả quan hệ của lưu vực mẫu, và hồ sơ lũ 26–27/07/2025 có nguồn
Báo Sơn La cùng 6 lưu vực liên quan. Bài kiểm thử cũng xác nhận tuyến chính,
tuyến đối chứng và trạng thái thiếu 6 mốc khi yêu cầu xét trước. Mẫu này
đo toàn bộ kịch bản, chưa đo p50/p95 của riêng API định tuyến.

## Xem dữ liệu trong lúc chờ ngưỡng Live

- Mở **Trực tiếp**. Bản đồ đọc ranh giới L12 từ một snapshot Silver và vẫn
  cho chọn lưu vực khi Gold chưa có release. Khung thời tiết hiển thị nguồn,
  khoảng hiệu lực và độ phủ từ Redis hoặc snapshot Silver đã audit.
- Mở **Phát lại lịch sử** và chọn một lưu vực. Biểu đồ lấy mưa, mưa dư
  SCS–CN và runoff từ snapshot Gold ghim ở từng mốc. Chọn cột để tua tới
  mốc đó. Cột khuyết thể hiện dữ liệu thiếu. Ranh giới vẫn hiển thị ở mốc thiếu,
  còn đánh giá, tác động và tuyến đường cần đúng release của mốc.
- Khi có tuyến đã tính, mở **Địa hình và độ phủ** để xem đoạn dốc, độ phủ DEM
  và tỷ lệ vùng núi trên phần đã phân loại.
