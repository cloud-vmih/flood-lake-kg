# Pipeline KG Graph Sync

**Mục tiêu.** Tạo `graph_version` trong Neo4j để Impact truy phơi nhiễm nhiều bước và Serving truy căn cứ theo release. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Contract KG](../../schema_contract/data.md#5-knowledge-graph)

**Đầu vào.** Snapshot Silver của basin, river, road, facility, các bảng quan hệ không gian, crossing, điểm nối và evidence sự kiện. **Đầu ra.** Graph `READY` gồm node, edge, evidence cùng `graph_version`, cộng asset `kg_graph_updated` sau khi kiểm coverage.

## Thứ tự làm file

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `compose.yaml`, `.env.example` | Khai báo Neo4j Community, volume `/data`, healthcheck và tham số kết nối nội bộ. |
| 2 | `requirements/lakehouse.txt`, `requirements.lock` | Khóa Neo4j Python driver đã kiểm với Python 3.11. |
| 3 | `src/flashflood_data/pipelines/knowledge_graph/projection.py` · mới | Dựng node, edge, evidence và danh sách mapping thiếu từ snapshot Silver. Task đồng bộ gọi module này theo batch. |
| 4 | `src/flashflood_data/pipelines/knowledge_graph/repository.py` · mới | Cypher có tham số để ghi batch và truy `related_entities`, `downstream_entities`, đường dẫn evidence theo `graph_version`. Impact và Serving gọi chung repository. |
| 5 | `src/flashflood_data/pipelines/knowledge_graph/runtime.py`, `src/flashflood_data/pipelines/knowledge_graph/airflow.py` · mới | `plan_graph_version → write_projection → validate_graph → publish_graph`. Reconcile snapshot Silver đã audit mỗi 15 phút. Runtime đọc đường và mapping theo từng file và gửi Neo4j theo batch. |
| 6 | `airflow/dags/kg_graph_sync.py` · mới | Entrypoint đăng ký DAG. |

## Task và điều kiện đạt

- [x] Viết `tests/unit/pipelines/knowledge_graph/test_projection.py` cho topo hạ lưu, cạnh giao nhiều basin, phần đường ngoài coverage và điểm dân cư chưa snap. Đối chiếu cùng kết quả khi stream các bảng lớn.
- [x] Chạy smoke Neo4j và integration test `tests/integration/pipelines/test_kg_graph_sync.py`. Kiểm ghi lại cùng input, đổi snapshot, endpoint bị thiếu và graph lỗi giữ trạng thái phù hợp.
- [x] Truy theo lô từ basin tới cầu, cạnh đường và điểm tiếp cận thông qua các quan hệ đã ghim. Giữ basin nguồn, loại liên hệ trực tiếp/hạ lưu và chuỗi evidence. Khả năng đi được xác nhận bởi bộ định tuyến trên mạng có hướng.
- [x] Đánh dấu `READY` sau DQ và phát asset `kg_graph_updated`. Chạy DAG trên Silver thật. Kiểm hai graph version độc lập và truy lại được evidence bản cũ bằng fixture Neo4j.

**Bàn giao.** Chạy `.venv/bin/pytest -q tests/unit/pipelines/knowledge_graph/test_projection.py tests/integration/pipelines/test_kg_graph_sync.py` với Neo4j đang hoạt động. Phát lại cùng input phải ra cùng version và số node/cạnh.
