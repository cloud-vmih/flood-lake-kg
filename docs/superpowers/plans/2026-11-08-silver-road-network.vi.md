# Kế hoạch triển khai Silver Road Network

> **Trạng thái 26/11/2026:** đã triển khai DAG và chạy preview chỉ đọc. Triển khai image Airflow và publish Road vào lakehouse là bước nghiệm thu còn mở.

**Mục tiêu:** tạo mạng đường phục vụ bản đồ Sơn La, tra đường theo basin và cung cấp đầu vào cho River Crossings.

**Kiến trúc:** Airflow pin snapshot và điều phối ba Spark application độc lập. Spark/Sedona chuẩn hóa way, dựng graph, rồi kiểm tra và công bố ba bảng Iceberg với một bộ bằng chứng xuất bản trong Meta.

**Công nghệ:** Airflow, Spark/Sedona, Iceberg, shared Spark DQ/publisher/audit.

**Thiết kế gốc:** [Exposure tách domain](../specs/2026-11-08-silver-exposure-split-design.vi.md).
**Schema:** [Road Silver](../../schema_contract/data.md#silverdim_road_node--road_node_id-road_version).

## Phạm vi bản v1

- Raw/Bronze tiếp tục dùng phạm vi và quy tắc ingest hiện có. Silver chọn các cạnh đường có phần chiều dài dương trong AOI thủy văn Sơn La, lấy từ một `basin_version` đã publish của `silver.dim_basin`. Giữ geometry nguyên đoạn giữa hai nút đồ thị. Dùng `road_basin.length_inside_m` khi cần thống kê riêng phần nằm trong basin.
- Từ snapshot OSM Bronze và Meta đã pin, chọn object Geofabrik mới nhất còn khả dụng và đã parse. Mọi way dùng cùng object. Chọn way có geometry tuyến tính và `highway` hợp lệ theo allowlist. Bản đầu ưu tiên các lớp đường chính và bổ sung đường địa phương có bằng chứng cầu/ngầm theo policy. Các loại đang xây, đề xuất, hoặc đường dành riêng cho người đi bộ không tham gia graph xe.
- Dùng `bridge`, `tunnel`, `ford`, `layer` làm bằng chứng. Thiếu hoặc không hiểu tag cho phép giữ `null` và cảnh báo. Geometry đường và sông giao nhau sẽ được xử lý trong DAG River Crossings sau.
- Bronze hiện không lưu chuỗi ID node cho từng way. Graph suy từ geometry theo quy tắc bảo thủ. Nối khi có chung vertex và grade tương thích. Giao hình học không có vertex chung, vertex gần nhau và grade mâu thuẫn giữ tách. Các điểm chuyển mức cầu/hầm còn bất định được thống kê để rà soát, vì quy tắc này có thể làm đứt đường thực tế.
- `oneway=yes/true/1` đi theo thứ tự geometry, `oneway=-1` đảo geometry và thứ tự node, `oneway=no/false/0` là hai chiều. Roundabout suy một chiều khi không có khai báo ngược lại. Giá trị mơ hồ được đưa vào QA và loại khỏi graph xe nếu không thể xác định hướng an toàn. Mỗi đoạn giữ một dòng. Consumer tạo cung ngược từ `oneway=false`.
- Lưu WGS84, đo mét theo EPSG:32648. Phạm vi coverage phải được kiểm tra trước khi dùng cho định tuyến xe hoặc sơ tán.

| Cột | Giá trị dự kiến ở bản đầu | Hệ quả và dữ liệu cần để bổ sung |
| --- | --- | --- |
| `dim_road_node.osm_node_id` | `null` cho mọi node | Edge nối node qua `road_node_id` của Silver. Muốn truy node gốc và đối chiếu kết nối OSM tại cầu/hầm cần giữ chuỗi node ID của way từ PBF. |
| `dim_road_node.elevation_m` | `null` cho mọi node | Road chưa lấy mẫu DEM. Chưa có cao độ node để tính độ dốc đường từ hai đầu cạnh. Cao độ bề mặt DEM và cao độ mặt cầu cần bằng chứng riêng. |
| `dim_road_edge.base_travel_time_s` | `null` cho mọi cạnh theo config hiện tại | Chưa có thời gian đi cơ sở. Khi có speed policy, tính theo chiều dài/tốc độ và ghi phiên bản phương pháp. |

Road bản đầu phục vụ bản đồ và tra đường theo basin. Crossing có thể dùng hình học edge và tag OSM. Định tuyến sơ tán còn cần kiểm tra độ liên thông, phạm vi đường địa phương và quy tắc chi phí di chuyển.

### Preflight đã chạy

Trino ghi nhận **267.727 OSM way** có geometry, QA đạt hoặc cảnh báo và tag `highway` trong object `eaffbbb3187fbc8b728a98ab70c2fe9c490ab200f7bd77ee1785aecb9f62d824`. Có **26 lớp**. Lần lượt **62.813**, **137.226**, **714** và **136.472** way có tag `oneway`, `bridge`, `ford` và `layer`. Đây là số dòng trước lọc AOI và allowlist. Có tag khác với tag dương xác nhận cầu hay ngầm.

Các lớp `residential` và `service` có mặt nhưng mẫu thiên về đối tượng được giữ theo tag cầu/ngầm. Dùng [policy Bronze](../../../config/pipelines/static_bronze_osm.yaml) và thống kê theo đúng AOI để báo cáo coverage. Nếu cần toàn bộ đường địa phương, mở rộng policy và backfill Bronze thành công trước khi đổi phạm vi của Road Silver.

## DAG và đầu ra từng task

| Task | Input | Đầu ra và cách retry |
| --- | --- | --- |
| `plan_road_network` | OSM Bronze, Meta nguồn, basin Silver | Pin snapshot, chọn object và basin version, tính build signature và quyết định chạy hoặc skip. |
| `normalize_road_ways` | Pin từ plan | Spark lọc tag, chuẩn hóa line/hướng, tạo candidate whole way theo AOI và lưu staging. Lỗi ở đây retry từ pin cũ. |
| `build_road_graph` | Manifest way đã chuẩn hóa | Spark tạo node và edge trong staging, kèm thống kê rejection/component. Retry từ staging way đã ghi. |
| `publish_road_network` | Staging graph và basin snapshot | Spark tính road–basin, giữ edges trong phạm vi cùng hai node của chúng, chạy toàn bộ QA trước ghi ba bảng. Hoàn tất bằng chứng Meta sau khi đủ snapshot. |

Staging dùng object store hay cơ chế staging dùng chung của Silver, với URI theo build/stage, schema và bằng chứng snapshot/identity. XCom chỉ truyền manifest refs và counters. Manifest chỉ được công nhận sau khi dữ liệu stage ghi xong. Retry tái dùng dữ liệu stage đã được xác minh; stage sau dùng lại đúng snapshot. Cả ba lần Spark submit dùng pool phù hợp với giới hạn gateway hiện tại. DAG manual, `max_active_runs=1`.

## Thứ tự triển khai

### 1. Khai báo đầu vào, schema và quy tắc

**File cần tạo:** package `src/flashflood_data/pipelines/silver_road/`, gồm `config.py`, `models.py` và `__init__.py`; `config/pipelines/silver/road_network.yaml`; `config/quality/silver_road_network.yaml`.

**File cần cập nhật:** `src/flashflood_data/storage/iceberg_schemas.py`, `config/shared/metadata.yaml`. Mở rộng `data.md` chỗ cần chỉ rõ version và coverage khi áp dụng schema.

- [x] Thêm ba schema `dim_road_node`, `dim_road_edge`, `road_basin`. Edge lưu `osm_way_id`, `source_object_id`, `bridge`, `tunnel`, `ford` và `osm_layer` đúng kiểu trong contract. Pipeline Crossing cần truy được tag nguồn bằng khóa object và OSM way.
- [x] Định nghĩa allowlist, quy tắc hướng, bảng parse tag và grade, hai CRS, quy tắc chuẩn hóa tọa độ, cùng version cho graph và overlay. Dùng phép nối vertex quy định rõ trong config; lượng tử hóa chỉ xử lý sai số biểu diễn.
- [x] Viết kiểm tra contract và config. Chạy `.venv/bin/pytest tests/unit/pipelines/silver_road/test_config.py tests/contract/storage/test_silver_road_schema.py -q`.

### 2. Đọc pin, kiểm tra coverage và chuẩn hóa đường

**File cần tạo:** `reader.py`, `normalize.py`. Giao diện `read_road_inputs(spark, request, config)` lấy đúng object đã pin và basin version; `normalize_roads(osm, basins, config)` tạo way sạch, bằng chứng topology và các finding.

- [x] Đọc bằng Spark snapshot manager. Thống kê tối thiểu theo class và lý do loại, số way có tag hướng/grade, cùng phần bao phủ trên các basin. Lỗi thiếu input đã pin dừng stage, đưa ra lý do riêng với lớp đường bị policy loại.
- [x] Parse tags một lần, bảo toàn provenance, chuẩn WGS84 và ép line về bộ phận tuyến tính hợp lệ. Geometry rỗng, type sai và ID sai đi quarantine. Chuẩn hóa multipart tại từng phần có thứ tự xác định. Tìm các way giao AOI bằng spatial join. Giữ geometry toàn way để dựng graph trước khi chọn từng đoạn.
- [x] Test biến thể oneway, roundabout, bridge/tunnel/ford và `layer` bị thiếu hoặc mâu thuẫn. So trực tiếp thứ tự đầu/cuối của way `oneway=-1`. Chạy `.venv/bin/pytest tests/unit/pipelines/silver_road/test_normalize.py -q`.

### 3. Dựng graph và gắn basin

**File cần tạo:** `topology.py` với `build_road_graph(roads, config)`; `basin_overlay.py` với `link_roads_to_basins(edges, basins, config)`.

- [x] Chỉ split way ở endpoint, vertex chung có bằng chứng, hoặc điểm cần thiết để giữ đường khép kín hợp lệ. Dùng grade để tách cầu/hầm. Tránh Cartesian join giữa mọi way hoặc thu toàn bộ geometry về driver. Tạo ID từ object/way, thành phần, tọa độ canonical, endpoint và fingerprint geometry. Các ID không phụ thuộc thứ tự partition.
- [x] Dựng node từ vertex có bằng chứng, đếm component và điểm nối còn mơ hồ. Không dùng kiểm tra DAG acyclic của River cho Road. Roundabout và các vòng đường là cấu trúc hợp lệ.
- [x] Exact overlay với basin version trong CRS mét. Tính tỷ lệ bằng `length_inside_m / length_m`. Loại đoạn chỉ chạm biên hoặc nằm ngoài tất cả basin, rồi giữ đủ from/to node của các cạnh còn lại.
- [ ] Test vertex chung, giao 2D không chung vertex, cầu/hầm khác mức, T-junction thiếu bằng chứng, oneway ngược, edge xuyên biên và giao hai basin. So ID khi đổi partition order. Chạy `.venv/bin/pytest tests/integration/silver/test_road_topology.py tests/integration/silver/test_road_overlay.py -q`.

### 4. Pipeline, audit, DAG và nghiệm thu

**File cần tạo:** `quality.py`, `pipeline.py`, `spark_job.py`, `runtime.py`, `airflow.py`, `README.md` trong package; `airflow/dags/silver_road_network.py`; `spark/jobs/smoke_silver_road.py`.

- [x] Tính `road_version` từ object OSM, basin version và policy graph/tag/scope. Build signature giữ snapshot liên quan, config và algorithm. Revision thay đổi của domain khác trong Meta chỉ làm chạy lại nếu làm thay đổi object OSM được chọn.
- [x] Viết QA theo từng stage. Chặn key trùng, geometry lỗi còn lọt, chiều dài không hợp lệ, thiếu FK node/basin và dòng khác version. Kiểm tra tổng phần giao theo tolerance nếu basin không overlap. Ghi warning cho tag bất định và tỷ lệ coverage thấp. Cho phép speed chưa rõ là `null/warning`.
- [x] Ghi node → edge → road–basin. Công bố bundle qua Meta sau ba snapshot hợp lệ. Nếu gián đoạn giữa các commit, repair thiếu phần còn lại từ input/staging đã pin; consumer chỉ dùng bundle đã audit thành công. Use case build lặp cùng đầu vào phải giữ số dòng và snapshot khi nội dung giống nhau.
- [x] Kiểm tra unit, contract và parse/serialize DAG trong image Airflow. Chạy `spark/jobs/smoke_silver_road.py` với Iceberg tạm, mô phỏng lỗi tại commit edge rồi retry từ graph đã lưu. Snapshot của bảng node giữ nguyên qua retry.
- [x] Preview Sơn La qua snapshot thật. Báo số way đầu vào theo class, node/edge trong phạm vi, edge mất nối tại biên, số bridge/ford theo giá trị tag thực, số component, độ phủ, lỗi FK và thời gian từng bước.
- [ ] Sau review preview, triển khai image Airflow và trigger build vào Silver.

### Preview Sơn La ngày 26/11/2026

Đã pin object và basin version ở phần preflight. Preview Spark local đọc 267.727
way có tag `highway` và giữ 2.913 way sau lọc AOI và lớp đường, tạo các ứng viên sau.

| Chỉ số | Giá trị |
| --- | ---: |
| Basin có quan hệ đường / tổng basin | 165 / 179 |
| Node / cạnh / quan hệ road–basin | 5.150 / 3.485 / 3.859 |
| Cạnh có tag cầu / đường qua ngầm | 1.482 / 7 |
| Cạnh loại sau overlay / node kề cạnh bị loại | 7 / 8 |
| Thành phần liên thông vô hướng / node trong component lớn nhất | 1.884 / 156 |
| Way bị reject vì hướng không xác định trong tập nguồn áp policy | 4 |

DQ không báo fatal. Có cảnh báo từ 87 dòng road–basin thuộc các cạnh có tổng độ
phủ dưới 90%, và 3.485 cạnh chưa có thời gian đi do policy chưa đặt tốc độ. Số cạnh
có tag cầu là số đoạn sau khi tách way, mỗi đoạn giữ tag từ way nguồn. Mức độ liên
thông hiện phù hợp làm lớp bản đồ và tra đường theo basin. Sử dụng cho định tuyến
cần đối chiếu các chỗ đứt đường và phạm vi của OSM Bronze.

Spark local đo khoảng 396 giây cho đọc và chuẩn hóa, 8 giây dựng graph, 38 giây
overlay, thống kê và DQ. Đây là thời gian preview trên một core Spark lúc ERA5
repair đang chạy. Preview không ghi snapshot hay audit production.

### Bàn giao cho River Crossings

Crossing đọc `dim_road_edge` theo `road_version` đã công bố, hình học và các trường bằng chứng `bridge/tunnel/ford/osm_layer/osm_way_id/source_object_id`. Trong version review report, kèm basin scope và danh sách snapshot IDs. Crossing phải chọn đúng river version từ bundle còn hiện hành và xác nhận phạm vi AOI tương thích. Quan hệ giao cắt và độ cao mặt cầu thuộc [plan River Crossings](2026-11-08-silver-river-crossings.vi.md).

### Bản v2 phục vụ định tuyến

Đối chiếu PBF xác nhận 874 đầu cạnh trên 440 cạnh cầu của v1 có cùng node ID
với đường nối nhưng bị tách theo grade. Mô phỏng nối riêng các vị trí này làm
cụm vô hướng lớn nhất tăng từ 156 lên 2.395 node.

- Bronze đọc PBF đã có trong MinIO để bổ sung `osm_node_refs` nullable, đối chiếu
  từng ID theo thứ tự đỉnh LineString. Mở nhóm đường địa phương gồm
  `residential`, `unclassified`, `living_street` và `service`. Đường được xét
  trong AOI exposure và thủy văn. Các nhóm OSM khác giữ phạm vi exposure.
- Road v2 lấy OSM node ID làm bằng chứng nối. Hai đoạn có cùng node ID được nối
  ở đầu cầu/hầm dù grade khác nhau. Hai ID khác nhau giữ tách dù cùng tọa độ.
  Khi đảo chiều way `oneway=-1`, geometry và chuỗi node ID đảo cùng nhau.
  Way thiếu refs đi quarantine. Node ID có tọa độ mâu thuẫn chặn tạo graph.
- Triển khai lần lượt parse Bronze riêng Geofabrik với `v2-road-node-refs`, rồi
  chạy Road. Bản mới có `road_version` riêng. Đo node, cạnh, basin, components
  và đường nối trước khi dùng đầu ra cho bài toán định tuyến. Bước này tập
  trung vào topology. Quyền xe, cấm rẽ, điểm sơ tán và chi phí di chuyển cần
  được kiểm tra ở các bước tiếp theo.

Preview chỉ đọc trên PBF thật và snapshot 179 basin cho **123.620 node có
OSM ID**, **130.996 cạnh** và **171 basin** có đường. Có 302 thành phần vô hướng.
Cụm lớn nhất có 111.678 node. Kết quả gồm cả thay đổi topology và mở rộng nhóm
đường địa phương. DQ không có lỗi chặn. Các cảnh báo còn lại gồm 367 quan hệ
đường–basin thuộc cạnh có độ phủ thấp và 130.996 cạnh chưa có thời gian đi.

Parser chạy độc lập trên PBF 329 MB mất khoảng 3 phút 35 giây và có peak RSS
khoảng 834 MiB. Số đo chưa tính tiến trình Airflow và các task chạy đồng thời.

Ngày 27/11/2026, lượt backfill riêng Geofabrik đã ghi 70.096 dòng vào snapshot
Bronze `4781185842373314053`. Road v2 đã publish version
`road-c7072645b85978ef72e1` với 123.620 node có OSM ID, 130.996 cạnh và 132.860
quan hệ đường–basin trên 171/179 basin. Ba stage Spark dùng cùng entrypoint
với DAG, được điều phối từ container riêng để scheduler tiếp tục ERA5 repair.
Bản v1 vẫn tra được theo `road_version`.
