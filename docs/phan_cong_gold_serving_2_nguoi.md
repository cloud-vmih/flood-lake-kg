# Phân công Gold, Serving và Historical Replay cho 2 người

Hai người dùng chung phần `gold_basin_flood_assessment` CURRENT 3h và `kg_graph_sync` đã triển khai. Mốc đầu tiên là đưa **một release CURRENT 3h** từ assessment và graph `READY` lên dashboard, có giải thích KG và tìm đường qua nhiều basin. Historical Replay, đánh giá ngưỡng, CURRENT 1h/6h và PROJECTED IFS tiếp tục theo các bước bên dưới. Streaming để sau. [Roadmap](superpowers/plans/2026-12-07-gold-serving-kg-rollout.vi.md)

## Người 1 · Gold Impact và phương pháp đánh giá

| Thứ tự | Phần việc | Đầu ra bàn giao |
| --- | --- | --- |
| 1 | Đăng ký schema ba bảng Impact, `meta.risk_release_manifest` và hai bảng run/slot Replay theo `data.md`. Phụ trách các file schema Iceberg và registry dùng chung. | DDL và dữ liệu mẫu của một release 3h, gồm ít nhất một basin có tác động, một cạnh cần tránh và một điểm dân cư có kết quả tiếp cận. |
| 2 | Làm DAG `gold_impact_and_publish`. Đọc assessment đã audit, graph `READY` và bằng chứng đường còn hiệu lực. Gọi KG theo lô rồi tính phơi nhiễm, ảnh hưởng trên cạnh và khả năng tiếp cận trên toàn AOI routing. | Ba bảng Impact đã ghi, manifest `PUBLISHED`, `release_id` và event `impact_release_published`. Runtime gọi lại được với context hồi cứu để Người 2 dùng trong Replay. |
| 3 | Làm job reference và đánh giá. Chia tập theo nguyên đợt mưa, hiệu chỉnh rồi kiểm trên tập riêng. | `gold.basin_scs_cn_reference`, `gold.model_evaluation` và phiên bản ngưỡng có căn cứ trước khi tự động dùng assessment để né đường. |
| 4 | Mở rộng DAG assessment hiện có với CURRENT 1h/6h và PROJECTED IFS theo batch. | CURRENT có 1h/3h/6h cùng target. PROJECTED giữ context, thời điểm phát hành và coverage riêng. Định tuyến mặc định vẫn dùng 3h trong giai đoạn đầu. |

Kiểm riêng trường hợp hai basin cùng giao một đoạn đường, báo cáo chỉ đóng một chiều, cạnh thiếu coverage và retry sau khi mới commit một phần. [Plan Gold Impact](superpowers/plans/2026-12-07-gold-impact-and-publish.vi.md) · [Plan đánh giá phương pháp](superpowers/plans/2026-12-07-gold-assessment-evaluation.vi.md) · [Plan Basin Flood Assessment](superpowers/plans/2026-12-07-gold-basin-flood-assessment.vi.md)

## Người 2 · Serving, dashboard và Historical Replay

| Thứ tự | Phần việc | Đầu ra bàn giao |
| --- | --- | --- |
| 1 | Dựng FastAPI và Compose cho Serving. Làm API chọn release, đọc kết quả theo basin, giải thích KG và tìm đường. Dùng fixture theo `data.md` trong lúc chờ Gold Impact. | API đọc đúng `release_id`, `target_time`, `graph_version` và `road_version`. Dùng bộ định tuyến Python hiện có. |
| 2 | Xây dashboard chính thức và tích hợp API với release thật. | Bản đồ, chi tiết basin, tác động, giải thích và route cùng phiên bản. Khi đang xem basin A, tuyến vẫn xét các basin khác trên toàn tuyến. |
| 3 | Làm `gold_flood_replay` và API timeline. Chọn một sự kiện, ghim release theo slot, gọi lại runtime Assessment/Impact của Người 1 để tính phần còn thiếu. | Một đợt lũ có thể tua tới/lui qua các slot, xem lại mưa, nguy cơ, tác động và tuyến theo cùng release. Slot thiếu dữ liệu có trạng thái rõ ràng. |
| 4 | Bổ sung lựa chọn cửa sổ CURRENT và hiển thị PROJECTED khi Người 1 đã công bố đầu ra tương ứng. | Dashboard hiển thị riêng mốc hiện tại và dự phóng, cùng coverage và độ mới. |

Kiểm riêng trường hợp dashboard đang đọc release A trong lúc release B xuất hiện, cạnh đi qua basin khác đang phải tránh, và replay mở lại sau khi live đã có phiên bản mới. [Plan Serving](superpowers/plans/2026-12-07-serving-release-dashboard.vi.md) · [Plan Historical Replay](superpowers/plans/2026-12-07-gold-flood-replay.vi.md)

## Điểm hai người cần ghép

1. **Ngay khi bắt đầu.** Chốt một fixture dùng chung theo `data.md`. Fixture có hai basin cùng liên quan một tuyến, trạng thái đường theo chiều và một đích y tế. Người 1 có thể test tính tác động và Người 2 có thể test API/route trên cùng fixture.
2. **Khi Gold có release đầu.** Người 1 bàn giao `release_id`, target, snapshot refs, graph/road version và policy. Người 2 nối Trino và Neo4j. Hai người kiểm tình huống một bản phải đi vòng hoặc đổi trạm y tế do đoạn đường nằm trong basin khác.
3. **Khi làm Replay.** Người 1 bàn giao cách gọi Assessment/Impact bằng mốc lịch sử và as-of. Người 2 chạy theo lô slot, ghi refs và dựng màn hình tua lại. Cả hai dùng release đã ghim của slot để so kết quả.
4. **Trước khi bật live.** Người 1 chốt ngưỡng và policy dựa trên đánh giá. Người 2 kiểm độ mới, trạng thái thiếu coverage, thời gian tải bản đồ và tìm đường. Giữ luồng kịch bản đường cũ để đối chiếu trong giai đoạn chuyển đổi.

Người 1 phụ trách [`iceberg_schemas.py`](../src/flashflood_data/storage/iceberg_schemas.py) và [`metadata.yaml`](../config/shared/metadata.yaml). Người 2 phụ trách phần service Serving trong [`compose.yaml`](../compose.yaml) và `web/dashboard/`. Thay đổi contract chung cần được hai người đối chiếu trước khi ghép nhánh. [Schema contract](schema_contract/data.md)
