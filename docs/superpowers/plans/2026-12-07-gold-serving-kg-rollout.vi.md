# Kế hoạch hoàn thiện Gold, Serving và Knowledge Graph

**Mục tiêu.** Đưa FloodLakeKG từ kết quả đánh giá đang có đến một hệ thống công bố tác động, giải thích bằng KG, tìm tuyến sơ tán và phát lại lũ lịch sử trên cùng dashboard. Triển khai theo lô và sự kiện Airflow. Adaptive streaming từ OpenWeather triển khai sau.

**Kiến trúc.** Assessment cập nhật → KG truy theo phiên bản đã ghim → Gold lưu tác động và khả năng tiếp cận → Meta công bố `release_id` → FastAPI/Trino phục vụ dashboard và API định tuyến. Bộ định tuyến Python duyệt mạng có hướng của cả AOI routing.

Tài liệu này sắp thứ tự triển khai. Khóa, kiểu dữ liệu và ngữ nghĩa dùng theo contract đã chốt. Thiết kế chi tiết cho các task KG và Impact tra trong kế hoạch chính thức. [Schema contract](../../schema_contract/data.md#4-gold-và-serving--mô-hình-đánh-giá-sản-phẩm) · [Kế hoạch Gold Impact và KG](2026-12-07-gold-kg-impact-evacuation-routing.vi.md)

## 1. Pipeline nào sửa và pipeline nào xây mới

| DAG hoặc job | Việc cần làm | Khi nào chạy |
| --- | --- | --- |
| `gold_basin_flood_assessment` | **Sửa DAG hiện có.** Công bố snapshot và các `assessment_set_id` đã audit. Đi xuyên suốt với CURRENT 3h trước. Sau đó bổ sung CURRENT 1h/6h và PROJECTED IFS trong cùng package. | Trigger theo khoảng thử hoặc nhận thay đổi từ Silver weather. Giữ lịch operational có thể bật độc lập. |
| `kg_graph_sync` | **DAG mới.** Đồng bộ quan hệ Silver vào Neo4j theo `graph_version`, kiểm tra coverage rồi công bố `READY`. | Bootstrap lần đầu, sau đó khi đổi snapshot dữ liệu nền có ảnh hưởng đến graph. Có reconcile để bắt các thay đổi chưa phát event. |
| `gold_impact_and_publish` | **DAG mới.** Truy vấn KG theo lô, tính phơi nhiễm và tiếp cận đa basin. Ghi `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility` và công bố qua `meta.risk_release_manifest`. | Khi assessment, graph hoặc bằng chứng đường thay đổi. Reconcile theo batch để bắt lần publish thiếu event hoặc báo cáo đường hết hiệu lực. |
| `gold_flood_replay` | **DAG mới.** Chuẩn bị lịch các slot của một sự kiện và ghim assessment/release cho từng slot. Dùng lại cùng phần tính của Assessment và Impact. | Khi người dùng chuẩn bị một đợt replay. Nhấn Play trên dashboard đọc timeline đã chuẩn bị. |
| Job reference và đánh giá mô hình | **Job batch chạy tay theo bộ dữ liệu và phiên bản cấu hình.** Ghi `gold.basin_scs_cn_reference` và `gold.model_evaluation`. `gold.basin_assessment_summary` là view chọn cửa sổ và xếp hạng. | Khi xây bộ tham chiếu, hiệu chỉnh ngưỡng hoặc chạy đánh giá trên tập giữ riêng. |
| `road_status_ingest` và `gold_road_accessibility` | **Dùng DAG hiện có.** `road_status_ingest` phát evidence đường cho Impact. Road Gold cũ phục vụ đối chiếu và kết quả kịch bản đã lưu. Chuyển live sang release sau khi qua nghiệm thu. | Theo workflow trạng thái đường và kịch bản hiện tại. |

Tóm lại có **3 DAG mới** cho phạm vi này. API Serving và dashboard là dịch vụ chạy liên tục. Tìm tuyến A → B chạy khi có request, còn trạng thái tiếp cận theo nhóm đích được tính sẵn trong Gold.

## 2. Stack và cấu hình cần bổ sung

| Thành phần | Việc cần làm |
| --- | --- |
| **Neo4j Community và Python driver `neo4j`** | Thêm service Compose có volume `/data`, healthcheck và cấu hình kết nối nội bộ. Pin phiên bản image và driver sau khi chạy smoke test trên Python 3.11. Dùng Cypher có tham số, ghi theo batch và index theo version/ID để truy vấn đường dẫn bằng chứng. |
| **FastAPI, Uvicorn và Trino Python client** | Thêm image/API riêng với schema request/response Pydantic. FastAPI đọc Trino và Neo4j rồi gọi bộ định tuyến Python hiện có. Có endpoint health/readiness, timeout và cấu hình kết nối lấy từ môi trường. |
| **React, TypeScript, Vite, MapLibre và ECharts** | Dùng cho dashboard chính thức theo plan Web GIS. Giao diện đọc FastAPI. Bắt đầu bằng GeoJSON theo phạm vi, biểu đồ mưa và chuỗi giải thích dạng danh sách. Thêm đồ thị tương tác khi cần xem nhiều quan hệ cùng lúc. |
| **Airflow, Spark/Sedona, Iceberg, Polaris, MinIO, Trino và Postgres hiện có** | Dùng lại toàn bộ. Spark/Sedona dùng cho assessment và batch có xử lý không gian nặng. Impact dùng quan hệ đã tính trong Silver, batched Cypher và kernel Python. Iceberg giữ dữ liệu nghiệp vụ. Postgres tiếp tục phục vụ các dịch vụ đã cấu hình. |

Stack phục vụ giai đoạn này gồm **Neo4j và FastAPI** ở backend, cùng web frontend. Kafka, Flink/Spark Streaming và OpenWeather để ở lộ trình riêng. Chỉ xem xét thêm tầng cache hoặc kho không gian khi benchmark chỉ ra truy vấn cần tối ưu. [Neo4j trên Docker](https://neo4j.com/docs/operations-manual/current/docker/introduction/) · [Neo4j Python driver](https://neo4j.com/docs/python-manual/current/install/) · [FastAPI trên Docker](https://fastapi.tiangolo.com/deployment/docker/) · [Kế hoạch dashboard Web GIS](../../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md#22-công-nghệ)

## 3. Plan riêng và thứ tự triển khai

Sau khi có Assessment CURRENT 3h và KG Graph Sync, hai người có thể tách Gold Impact khỏi Serving và Replay theo [bảng phân công](../../phan_cong_gold_serving_2_nguoi.md).

| Thứ tự | Plan riêng | Điều kiện bắt đầu và đầu ra bàn giao |
| --- | --- | --- |
| 1 | [Gold Basin Flood Assessment](2026-12-07-gold-basin-flood-assessment.vi.md) | Dùng Silver đã công bố. Làm phần event của CURRENT 3h để bàn giao `assessment_set_id` và snapshot cho Impact. |
| 2 | [KG Graph Sync](2026-12-07-kg-graph-sync.vi.md) | Dùng snapshot Silver của mạng và quan hệ không gian. Có thể làm song song với bước 1. Bàn giao graph `READY` và truy vấn evidence. |
| 3 | [Gold Impact và công bố release](2026-12-07-gold-impact-and-publish.vi.md) | Có thể khai báo schema và test kernel bằng fixture trước. Nối thật sau khi có assessment đã audit và graph `READY`. Bàn giao `release_id` có đủ ba đầu ra. |
| 4 | [Serving và dashboard](2026-12-07-serving-release-dashboard.vi.md) | Có thể dựng API trên fixture theo contract. Nghiệm thu bằng release thật từ bước 3 và tuyến đi qua nhiều basin. |
| 5 | [Gold Historical Replay](2026-12-07-gold-flood-replay.vi.md) | Dùng runtime Assessment/Impact và contract Serving. Bàn giao timeline của một đợt với release đã ghim cho từng slot. |
| Song song | [Job reference và đánh giá phương pháp](2026-12-07-gold-assessment-evaluation.vi.md) | Bắt đầu sau khi chọn tập sự kiện và snapshot đầu vào. Bàn giao ngưỡng đã kiểm chứng trước khi bật tự động né đường theo mô hình. |

## 4. Mốc bàn giao

1. **Chạy xuyên suốt CURRENT 3h.** Có một assessment set đã audit, graph Sơn La `READY`, Impact đã công bố và dashboard trả map, evidence KG và tuyến cùng `release_id`. Kiểm trường hợp bản ngoài basin bị ảnh hưởng phải đổi trạm y tế hoặc đi vòng.
2. **Dùng được Historical Replay.** Chuẩn bị một đợt có coverage tốt. Tua lại cùng slot vẫn truy đúng set, graph và kết quả tác động. Ghi rõ phần hạ tầng minh họa bằng dữ liệu hiện có.
3. **Hoàn thiện live và dự phóng qua batch.** Sau khi khóa ngưỡng, bổ sung CURRENT 1h/6h chung target với 3h và PROJECTED IFS theo context riêng. Đo p50/p95 cho KG query, Gold commit, thời gian assessment đến release, dashboard và route. Đối chiếu Road Gold cũ trên cùng graph và evidence trước khi chuyển mặc định. Lệnh vận hành và quay lại luồng cũ nằm trong runbook sẽ bổ sung cùng triển khai.
