# Kiểm tra API dashboard theo release

Service `dashboard-api` đọc manifest và snapshot qua Trino. Khởi động bằng lệnh sau từ root dự án.

```bash
docker compose --profile query up -d --build --wait dashboard-api
```

`/health` kiểm tra tiến trình API và `/ready` kiểm tra khả năng đọc manifest qua Trino. Các lệnh sau đọc bản đồ và mưa qua cổng công khai. KG và định tuyến dùng phiên kiểm thử có quyền ở [hướng dẫn dashboard](../../web/dashboard/README.md#kiểm-thử-local).

## Kiểm tra với trận 26–27/07/2025

```bash
scope_id=basins-2c75c47118ca1bb22cf92dbd
public_api=http://127.0.0.1:8097/api/v1/public
curl --fail --silent --show-error --get "$public_api/releases/latest" \
  --data-urlencode "scope_id=$scope_id" --data-urlencode "run_mode=retrospective"
```

Dùng `release_id` và mốc UTC từ trường `target_times` của kết quả trên. Gọi `GET /api/v1/public/basins` với `release_id`, `target_time` và lần lượt `window_hours=1`, `3`, `6`. Kiểm tra cả số hình học và giá trị `rainfall_mm`. Cửa sổ thiếu có `assessment_window_status=MISSING`. Số đo 0 mm là giá trị hợp lệ. Gọi `GET /api/v1/public/rain` với các tham số trên và thêm `scope_id` để xem nguồn mưa. Đường đọc Silver ghi `silver_snapshot_id`, `basin_count` và `basins_with_values`.

Khi triển khai, nâng schema manifest trước khi bật khai báo cửa sổ bổ sung. Từ container chạy tác vụ với cấu hình catalog của môi trường đích, thực hiện lệnh sau một lần. Hàm giữ field ID hiện có và bổ sung cột nullable nếu thiếu.

```bash
docker compose exec -T airflow-scheduler python -c '
from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
store = IcebergTableStore(load_polaris_catalog(LakehouseSettings()))
store.ensure_table(("meta", "risk_release_manifest"))
'
```

Nâng code đọc và writer, kiểm tra một mốc mới trước khi chạy các mốc khác. Đặt `publish_assessment_windows: false` trong `config/pipelines/gold/impact.yaml` khi cần tạm dừng ghi tham chiếu bổ sung. Phiên bản ứng dụng cũ có thể đọc Impact 3 giờ và các release giữ nguyên.

## Đo hiệu năng trên stack thử

Đặt `REPLAY_RELEASE_ID` bằng ID của release công khai tại mốc đo. Chạy trên cùng snapshot, máy và tải nền trước và sau khi nâng cấp.

```bash
.venv/bin/python -m tools.smoke.dashboard_performance \
  --scope-id basins-2c75c47118ca1bb22cf92dbd \
  --release-id "$REPLAY_RELEASE_ID" --target-time 2025-07-26T23:00:00Z \
  --samples 30 --warmups 3
```

Chạy thêm với `--warmups 0` để ghi lượt đầu khi công cụ chưa mồi cache. Kết quả JSON có p50, p95, mã trạng thái dữ liệu, snapshot Silver, số lần lỗi và dung lượng phản hồi. Ghi riêng log truy vấn Trino và tốc độ cập nhật SSE khi cần đối soát tải đồng thời.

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
