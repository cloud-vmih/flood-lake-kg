# Triển khai danh mục dân cư và công trình cho định tuyến

Mục tiêu là truy vết điểm dân cư và công trình từ dữ liệu nguồn tới danh mục
Silver, điểm tiếp cận và KG. Các bước vận hành nằm trong [README pipeline
dân cư](../../../src/flashflood_data/pipelines/silver_settlements/README.md).
Schema và điều kiện chuyển đổi nằm trong [kiến trúc lakehouse](../../pipeline_architecture_and_roadmap.md#26-danh-mục-dân-cư-và-công-trình-dùng-chung-cho-kg-và-định-tuyến).

| Bước | File chính | Kiểm tra bàn giao |
| --- | --- | --- |
| Landing và Bronze | `config/sources/geonames.yaml`, `static_landing/adapters/geonames.py`, `static_bronze/geonames.py` | Cùng archive tái sử dụng Raw. ZIP hỏng bị chặn. Dòng sai hoặc trùng ID vào quarantine. |
| Chuẩn hóa dân cư | `silver_settlements/transform.py`, `runtime.py`, `airflow.py` | Một điểm trùng duy nhất giữ hai bằng chứng nguồn. Ứng viên mơ hồ giữ riêng. Chạy lại cùng bộ đầu vào không nạp thêm dòng. |
| Định tuyến và KG | `silver_road_access_points/reader.py`, `runtime.py`, `knowledge_graph/runtime.py`, `projection.py` | Graph ghim danh mục mà Access Points đã dùng. Địa danh chưa ghép đường vẫn được truy vấn theo basin. Các snapshot cũ vẫn đọc được. |
| Dashboard | `serving/routing/release.py`, `web/dashboard/src/features/routing/RoutingPanel.tsx` | Điểm thuộc danh mục chính thức xuất hiện trong A/B. Release mô phỏng cũ vẫn có danh mục ghim dự phòng. |

Các DAG được trigger riêng để nghiệm thu trên lakehouse local sau khi người
vận hành chọn thời điểm. Bộ kiểm thử local dùng archive tổng hợp và Iceberg
SQLite để kiểm tra mô hình dữ liệu, snapshot, audit và chạy lặp.
