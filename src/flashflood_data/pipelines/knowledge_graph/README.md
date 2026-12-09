# KG Graph Sync

`kg_graph_sync` đọc các snapshot Silver đã audit rồi dựng đồ thị có phiên bản trong Neo4j.
Đồ thị nối basin, sông, đường, cầu/ngầm, bản, công trình và hồ sơ lũ. Gold Impact sẽ dùng
các quan hệ này để tìm đối tượng liên quan và giữ căn cứ giải thích kết quả theo release.
[Contract Knowledge Graph](../../../../docs/schema_contract/data.md#5-knowledge-graph)

## Đọc code theo thứ tự

| File | Công việc |
| --- | --- |
| [`airflow/dags/kg_graph_sync.py`](../../../../airflow/dags/kg_graph_sync.py) | Entrypoint để Airflow tìm thấy DAG. |
| [`airflow.py`](airflow.py) | Định nghĩa bốn task, lịch kiểm snapshot mới mỗi 15 phút và asset `kg_graph_updated`. |
| [`runtime.py`](runtime.py) | Ghim snapshot đã audit, đọc từng bảng Silver, gọi phần dựng graph và ghi audit vào Meta. |
| [`projection.py`](projection.py) | Chuyển các dòng Silver thành node, quan hệ và bằng chứng. Đo phần chiều dài đường được bao phủ bởi các basin đã ánh xạ. |
| [`repository.py`](repository.py) | Tạo constraint/index, ghi Neo4j theo batch, kiểm graph sau ghi, công bố `READY` và cung cấp các hàm truy vấn. |

## Luồng qua bốn task

| Task | Đọc gì và trả gì |
| --- | --- |
| `plan_graph_version` | Đọc audit và snapshot refs từ Meta, ghim một bộ snapshot Silver tương thích rồi tạo `graph_version`. Cùng bộ snapshot và phiên bản mapping thì dùng lại cùng ID. Lịch tự động skip nếu phiên bản đó đã `READY`. |
| `write_projection` | Đọc các snapshot đã ghim, dựng graph ở trạng thái `BUILDING`. Đường và quan hệ đường–basin được đọc theo từng file và ghi theo batch để giới hạn bộ nhớ. |
| `validate_graph` | So số node, quan hệ và evidence đã ghi. Kiểm endpoint và evidence cùng phiên bản, kiểm mỗi basin có tối đa một quan hệ hạ lưu nội bộ. Trả thống kê theo loại và các khoảng trống coverage. |
| `publish_graph` | Ghi audit, DQ và refs snapshot đầu vào vào Meta, chuyển graph sang `READY` rồi phát `kg_graph_updated` với version, scope, snapshot refs và thống kê coverage. |

Neo4j lưu `KG_GRAPH_VERSION`, các node `KG_NODE` có label theo loại, các quan hệ có hướng và
`KG_EVIDENCE`. Evidence trỏ về khóa bản ghi và snapshot Iceberg. Geometry được tham chiếu
qua `geometry_ref` tới Silver. Khi snapshot đầu vào thay đổi, DAG có thể công bố graph mới.
Các graph `READY` cũ vẫn dùng được cho release lịch sử đã ghim chúng.

## Quan hệ chính trong graph

| Quan hệ | Nguồn Silver và ý nghĩa |
| --- | --- |
| `FLOWS_TO`, `RIVER_FLOWS_TO` | `basin_edge`, `river_reach_edge` ghi hướng từ thượng nguồn xuống hạ lưu. |
| `INTERSECTS`, `LOCATED_IN` | `road_basin`, `river_basin`, `facility_basin` cho biết đường, sông và công trình liên quan đến basin nào. Một đoạn đường có thể nối với nhiều basin. |
| `ON_ROAD`, `CROSSES` | `river_crossing` nối điểm giao với cạnh đường và reach HydroRIVERS khi ghép được. |
| `HAS_ACCESS_POINT`, `SNAPPED_TO` | `road_access_point` nối bản hoặc công trình tới điểm tiếp cận, rồi tới đoạn đường đã snap. Điểm chưa snap vẫn có node và trạng thái. |
| `AFFECTS`, `EVENT_LOCATION_REF`, `MENTIONS` | Các bảng sự kiện và bằng chứng phân biệt footprint đã xác minh, địa điểm được ghi nhận và liên kết về tài liệu nguồn. |

`coverage_summary` ghi số đối tượng theo loại và các khoảng trống. Chẳng hạn, một đoạn đường
có thể nằm một phần ngoài diện tích basin được đánh giá, hoặc một điểm giao chỉ có đường
nước OSM nên chưa ghép được reach HydroRIVERS. Các trường này giúp tầng sau trả đúng mức
độ chắc chắn khi đánh giá tác động và tiếp cận.

## Cách pipeline sau dùng KG

Các hàm sau nằm trong `GraphRepository` và đều nhận `graph_version` đang `READY`:

| Hàm | Kết quả |
| --- | --- |
| `related_entities(graph_version, basin_keys)` | Các đoạn đường, reach, điểm giao, công trình và điểm tiếp cận liên quan trực tiếp đến tập basin. |
| `downstream_entities(graph_version, basin_keys, max_hops)` | Các đối tượng liên quan ở basin hạ lưu, kèm basin nguồn và chuỗi quan hệ. |
| `road_context(graph_version, road_edge_ids)` | Tất cả basin đã ánh xạ và bằng chứng coverage của các cạnh đường được hỏi. |
| `evidence_for_edges(graph_version, edge_ids)` | Chi tiết từng quan hệ KG và tham chiếu nguồn để hiển thị căn cứ trên dashboard. |

Ví dụ, Gold Impact có thể bắt đầu từ một basin, duyệt xuống basin hạ lưu rồi tìm đoạn sông
và cầu liên quan. Bộ định tuyến sẽ xét cả mạng đường cùng các cạnh bị đóng hoặc cần tránh để
xác định một bản còn đến được trạm y tế nào. Khi giải thích kết quả, Serving dùng cùng
`graph_version` và các ID evidence đã được ghim theo release.

## Chạy và kiểm tra

Từ root repo, `make lakehouse-kg-up` bật Neo4j. DAG không cần conf. Nếu Airflow đang dùng
image cũ, build và cập nhật container theo runbook trước khi trigger trên UI. Runbook có
cách chạy riêng KG khi các DAG khác đang hoạt động, cùng truy vấn mẫu trên Neo4j Browser.
[Runbook vận hành và truy vấn](../../../../docs/runbooks/kg_graph_sync.md)
