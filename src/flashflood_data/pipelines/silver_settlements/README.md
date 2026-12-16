# Silver Settlements

DAG `silver_settlements` công bố `silver.dim_settlement` cho Sơn La. Danh mục
giữ tọa độ đại diện, quan hệ với xã và basin L12, ID địa danh ổn định cùng
bằng chứng nguồn. Các bản ghi OSM và GeoNames có thể ghép thành một địa danh
khi tên, xã, loại điểm, khoảng cách và số ứng viên đáp ứng quy tắc đối chiếu.

## Chạy lần đầu

| Thứ tự | DAG và cấu hình | Kết quả |
| --- | --- | --- |
| 1 | `static_source_landing` với `{"source_id":"geonames_vnm"}` | Dùng `dataset/raw/geonames/2026-12/VN.zip` nếu hợp lệ, hoặc tải qua adapter. Đăng ký checksum và đối tượng Raw. |
| 2 | `static_source_to_bronze` với `{"source_id":"geonames_vnm"}` | Ghi `bronze.geonames_place_raw` và quarantine dòng sai. |
| 3 | Nếu muốn đưa thêm cao đẳng, đại học vào danh mục công trình, chạy `static_source_to_bronze` với `{"source_id":"geofabrik_vietnam_snapshot"}`, sau đó chạy `silver_facilities` với `{}`. | Đưa cơ sở đủ căn cứ vào `dim_facility` và `facility_basin` từ PBF đã lưu. |
| 4 | `silver_settlements` với `{}` | Ghim Bronze GeoNames, Bronze OSM, basin đã audit và dấu vân tay ranh xã. Công bố một phiên bản hoàn chỉnh. |
| 5 | `silver_road_access_points` với `{}` hoặc chọn `road_version` | Ghim danh mục dân cư khớp basin version của mạng đường và phiên bản Facility đã audit. |
| 6 | `kg_graph_sync` rồi `gold_impact_and_publish` với `assessment_set_id` cần xem | Công bố graph, tác động và danh mục định tuyến theo release mới. |

Bật Spark cho `silver_facilities`. Phiên bản Road và hồ sơ thời gian đi
đã công bố có thể dùng lại nếu phù hợp. Chạy `silver_road_routing_profile`
nếu cần công bố các hệ số ETA mới. DAG dân cư đọc các snapshot Iceberg và
dùng PyArrow/Shapely cho tập điểm Sơn La. DAG và code mới được Airflow nhận
qua bind mount của repo. Phần thay đổi giao diện trong nhánh cần rebuild riêng
`dashboard-web` khi muốn áp dụng lên web đang chạy.

GeoNames dùng một tệp Raw bất biến cho mỗi version đã cấu hình. Khi làm mới dữ
liệu nguồn, đổi `version` trong `config/sources/geonames.yaml` rồi trigger lại
Landing và Bronze. File tải được kiểm tra cấu trúc ZIP và CRC của `VN.txt`.
Giữ archive hoặc object Raw cũ để tái lập đúng kết quả của phiên bản đã dùng.

## File và kiểm tra kết quả

- [Adapter GeoNames](../static_landing/adapters/geonames.py) khai báo nguồn tải, vị trí cache và kiểm archive. HTTP fetcher chung thực hiện tải.
- [Parser GeoNames](../static_bronze/geonames.py) lọc mã lớp dân cư và chuẩn bị dữ liệu cho kiểm tra chất lượng Bronze.
- [runtime.py](runtime.py) chọn snapshot và đối tượng đã audit, đọc ranh xã, chuẩn bị đầu vào và công bố Iceberg.
- [transform.py](transform.py) gán xã/basin, đối chiếu vị trí và giữ ID từng địa danh qua các phiên bản.
- [airflow.py](airflow.py) điều phối lập kế hoạch và ghi bảng qua pool `silver_writer`.

Truy vấn `silver.dim_settlement` theo `settlement_version` trong output của
task `publish_settlements`. Xem `source_refs` để đối chiếu các điểm hợp nhất.
Kiểm tra `silver.road_access_point` theo `access_build_version` để biết tình
trạng ghép đường. Một điểm chưa nối đường vẫn có thể xuất hiện trong KG với tư
cách địa danh. Graph và release đã công bố giữ snapshot ghim cho lần đó.
