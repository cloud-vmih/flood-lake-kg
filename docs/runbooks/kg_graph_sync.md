# Đồng bộ Knowledge Graph từ Silver

`kg_graph_sync` dựng đồ thị tĩnh có phiên bản trong Neo4j từ snapshot Silver
đã audit. DAG ghim basin, sông, đường, giao cắt, cơ sở, điểm nối và hồ sơ lũ.
Neo4j giữ các quan hệ và bằng chứng. Tác động theo thời điểm được tính ở Gold
theo `graph_version` mà release đã chọn. [Contract KG](../schema_contract/data.md#5-knowledge-graph)

## Khởi động và chạy DAG

```bash
make lakehouse-kg-up
make lakehouse-airflow-build
docker compose up -d --no-deps --wait airflow-api-server airflow-scheduler airflow-dag-processor
```

Lệnh cuối thay container Airflow bằng image có Neo4j driver. Thực hiện sau
khi các run đang chạy đã kết thúc. `make lakehouse-init` tạo `NEO4J_PASSWORD`
trong `.env`. Neo4j Browser mặc định ở `http://127.0.0.1:7474`, đăng nhập
bằng user `neo4j` và mật khẩu đó. Volume `neo4j_data` giữ graph qua các lần
recreate. Graph vẫn có thể dựng lại từ snapshot còn lưu. [Tài liệu Neo4j về volume](https://neo4j.com/docs/operations-manual/current/docker/mounting-volumes/)

Trên Airflow, unpause `kg_graph_sync` để reconcile 15 phút một lần hoặc
trigger tay trước nếu muốn kiểm lượt đầu. DAG không cần conf. Nó dùng một
`graph_version` cho cùng bộ snapshot và schema mapping. Lịch reconcile
bỏ qua graph đã `READY`. Trigger tay có thể phát lại event của version đó.

Khi cần chạy riêng KG trong lúc stack đang bận, dùng image Airflow đã build
và chạy DAG trong một container riêng:

```bash
docker compose run --rm --no-deps -T airflow-scheduler \
  airflow dags test kg_graph_sync -f /opt/airflow/dags/kg_graph_sync.py
```

DAG đi qua `plan_graph_version`, `write_projection`, `validate_graph` rồi
`publish_graph`. Nó ghi đầu vào và DQ vào Meta, sau đó công bố `READY` và
phát asset `kg_graph_updated`. Phiên bản chưa công bố giữ `BUILDING` hoặc
`FAILED`. Với lỗi dữ liệu, sửa nguyên nhân rồi trigger lại cùng DAG. Lỗi nối
version thường có nghĩa road network mới đang chờ crossing, profile hoặc
điểm nối được công bố cho cùng phiên bản.

## Đọc dữ liệu đã công bố

Trong Neo4j Browser:

```cypher
MATCH (g:KG_GRAPH_VERSION {status: 'READY'})
RETURN g.graph_version, g.road_version, g.published_at, g.coverage_summary
ORDER BY g.published_at DESC
```

```cypher
MATCH (g:KG_GRAPH_VERSION {status: 'READY'})
WITH g ORDER BY g.published_at DESC LIMIT 1
MATCH (b:BasinNode {graph_version: g.graph_version})
      <-[r:INTERSECTS]-(road:RoadEdgeNode {graph_version: g.graph_version})
WHERE r.graph_version = g.graph_version
RETURN b.basin_id, road.road_edge_id, r.length_inside_m, road.has_uncovered_length
LIMIT 20
```

`road_uncovered` đếm cả các đoạn nằm ngoài vùng basin được đánh giá. Đây là
căn cứ để Impact trả `UNKNOWN` khi chưa chứng minh đủ coverage theo cạnh.
`access_unsnapped` ghi những điểm chưa đủ điều kiện nối mạng. Crossing chỉ
có đường nước OSM có thể có `ON_ROAD` và thiếu `CROSSES` tới HydroRIVERS.
Giữ các khoảng trống này trong `coverage_summary` để giải thích kết quả.

Graph lưu `FLOWS_TO`, giao basin, quan hệ cầu–đường–sông, điểm nối và bằng
chứng sự kiện theo version. Duyệt `FLOWS_TO` cho ra quan hệ cần rà soát ở hạ
lưu. Khả năng tới được đích vẫn được tính trên mạng có hướng ở bước Impact
hoặc Routing. Truy xét đường nối chưa kiểm chứng không được coi là tuyến đã
xác minh.
