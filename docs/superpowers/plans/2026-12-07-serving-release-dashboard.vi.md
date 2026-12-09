# Serving và dashboard theo release

**Mục tiêu.** Phục vụ bản đồ, chi tiết tác động, giải thích KG và tìm tuyến trên cùng release. Đây là dịch vụ API và frontend. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Contract Serving](../../schema_contract/data.md#dữ-liệu-phục-vụ-dashboard)

**Đầu vào.** `meta.risk_release_manifest`, snapshot Gold/Silver đã ghim, Neo4j và mạng đường có hướng. **Stack.** FastAPI/Uvicorn, Trino, Neo4j, bộ tìm đường Python hiện có và frontend React/TypeScript/Vite với MapLibre/ECharts.

## Thứ tự làm file

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `infra/docker/serving/Dockerfile`, `compose.yaml` | API image và service mạng nội bộ. Cấu hình FastAPI, driver Neo4j và Trino Python client. |
| 2 | `src/flashflood_data/serving/impact/repository.py` · mới | Đọc manifest `PUBLISHED` và snapshot đúng release qua Trino. Lớp nền lấy từ Silver, kết quả đánh giá và tác động từ Gold. |
| 3 | `src/flashflood_data/serving/impact/api.py` · mới | API `GET /api/v1/impact/releases/latest`, basin và `explain`. Khi giải thích, gọi repository KG với đúng `graph_version`. |
| 4 | `src/flashflood_data/serving/routing/release_inputs.py` · mới | Nạp graph nền, policy và tập cạnh/chiều từ release. Giữ lý do cấm và trạng thái coverage. Graph có thể cache theo phiên bản. |
| 5 | `src/flashflood_data/serving/routing/api.py` | Adapter `POST /api/v1/routes` gọi `Network.route()` sau lọc cạnh/chiều. Cùng điểm đi/đến có thể chọn nhanh nhất hoặc ngắn nhất theo profile. |
| 6 | `src/flashflood_data/serving/app.py` · mới | Lắp các router, health/readiness và timeout. Replay router dùng sau khi DAG Replay có run `READY`. |
| 7 | `web/dashboard/` · mới | Hiện bản đồ, biểu đồ theo basin, chuỗi evidence, tiếp cận và route. Live chọn release mới, Replay chọn release từ slot. |

## Task và điều kiện đạt

- [ ] Kiểm discovery release và read snapshots. Giữa lúc map đang đọc, cho một release mới xuất hiện. Request impact, explain và route đang dùng `release_id` cũ phải giữ nguyên context.
- [ ] Kiểm route đa basin trong `tests/integration/pipelines/test_release_routing.py`. Từ bản A, tuyến ngắn đi qua B đang phải tránh. API chọn tuyến qua C nếu đủ độ phủ. Trả `UNVERIFIED_CORRIDOR` khi chỉ còn hành lang chưa xác minh, `UNKNOWN_SCOPE` khi kết nối có thể vượt phạm vi và `NO_ROUTE_IN_SCOPE` khi đã kiểm đủ phạm vi mà không tìm được tuyến. Hiển thị độ mới và căn cứ trên UI.
- [ ] Hỗ trợ mô phỏng đóng đường bằng `HYPOTHETICAL_CLOSED` trên cùng release. Evidence thực địa đi qua `road_status_ingest` để tạo release mới sau khi ghép đúng cạnh/chiều.
- [ ] Đo p50/p95 cho map, giải thích và route lúc nạp graph lần đầu và khi đã có cache. Bàn giao dashboard đọc được một release CURRENT 3h và có đường quay lại luồng kịch bản cũ trong lúc đối chiếu.
