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
Kiểm KG, coverage mạng đường, điều hướng và timeline nhiều slot nằm ở các bước
sau của [kế hoạch dashboard](../superpowers/plans/2026-12-12-dashboard-live-replay.vi.md).

Smoke test trình duyệt qua `dashboard-web` cũng đọc đủ 179 basin và số liệu basin
`4120068000`. Chọn 6h hiện trạng thái thiếu vì release chỉ ghim 3h. Chuyển sang
Live hiện `NO_DATA` và xóa chi tiết basin hồi cứu khỏi màn hình.
