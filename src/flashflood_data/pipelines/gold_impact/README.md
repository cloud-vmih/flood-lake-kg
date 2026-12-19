# Gold Impact

`gold_impact_and_publish` lấy một assessment `CURRENT` 3 giờ đã audit cho toàn
bộ phạm vi lưu vực. Nó ghim Neo4j `READY`, mạng đường, hồ sơ tốc độ, điểm nối
đường và bằng chứng hiện trường tương thích. Dân số theo basin được dùng khi
có bản tổng hợp Silver đã audit cho cùng `basin_version`.

## Chạy thử

1. Bật Neo4j và `gold-impact-worker` bằng `make lakehouse-kg-up`. Kiểm tra `kg_graph_sync` đã công bố
   graph `READY` cho cùng `scope_id` với assessment.
2. Lấy `assessment_set_id` trong `sets` của task `publish_assessment`. Chọn set
   có `is_full_scope=true`. Bỏ qua `as_of_time` để dùng mốc biết dữ liệu hiện
   tại, hoặc chỉ định thời gian đã có đủ assessment, graph và các đầu vào.
3. Unpause `gold_impact_and_publish`, trigger với JSON sau và thay ID bằng set
   đã chọn.

```json
{
  "assessment_set_id": "<assessment_set_id>"
}
```

Với assessment hồi cứu, mốc hiệu lực báo cáo đường mặc định là giờ đích lịch
sử. Với assessment operational, mặc định là `as_of_time`. Có thể ghim
`graph_version` hoặc `road_status_time` khi cần tái hiện một lần đánh giá.

## Các task

| Task | File | Công việc |
| --- | --- | --- |
| `plan_impact` | `models.py`, `inputs.py` | Chọn assessment và graph tương thích, ghim snapshot và báo cáo còn hiệu lực, xác định `release_id` từ facts. |
| `query_kg_and_compute` | `runtime.py`, `exposure.py`, `road_policy.py`, `accessibility.py` | Truy vấn KG theo batch, hợp ảnh hưởng trên các basin cùng giao cạnh, đánh giá tiếp cận tới nhiều đích từ cùng graph. |
| `commit_impacts` | `publish.py` | Ghi ba bảng Impact và artifact coverage. Ghi bằng chứng DQ, snapshot và lineage. |
| `publish_release` | `publish.py` | Kiểm lại đầu ra đã audit, ghi manifest `PUBLISHED` và phát `impact_release_published`. |

Task chuyển tham chiếu có checksum qua Airflow. Dữ liệu trung gian nằm trong
MinIO. Worker nội bộ thực hiện tính toán, ghi và kiểm snapshot, với một tác vụ đang
xử lý và mặc định tối đa 4 GiB RAM (`GOLD_IMPACT_WORKER_MEMORY`).
`docker compose logs gold-impact-worker` hiển thị các dòng `impact_compute_phase`
với thời gian và đỉnh RSS của tiến trình tính toán. Mã thoát `-9` kèm bộ đếm
`oom_kill` tăng trong container cho thấy worker bị hệ điều hành dừng vì thiếu RAM.

Kết quả tính được nén và lưu checkpoint trong worker trước khi ghi MinIO. Khi
lỗi kết nối tạm thời xảy ra, thao tác truyền file được retry từ chính file đó.
Nếu Airflow retry cùng `release_id` và checksum của plan, worker dùng lại
checkpoint hợp lệ. File MinIO vẫn được kiểm SHA-256 trước bước commit.

Quan hệ đường và lưu vực được lấy từ Neo4j khi cache trống. Cache được chốt theo
`graph_version`, `road_version`, snapshot đường và checksum tập cạnh. Các giờ
dùng cùng đầu vào này có thể dùng lại kết quả, đồng thời vẫn tính tác động riêng
theo assessment và bằng chứng hiện trường của từng giờ. Trong log, dòng
`impact_checkpoint_hit` cho biết lần dùng lại một checkpoint.

Compose đặt `FLASHFLOOD_IMPACT_CACHE_DIR` tại `/opt/airflow/staging/gold-impact-cache`.
Trên máy chủ, thư mục mặc định là `dataset/lakehouse/staging/gold-impact-cache/v1`.
Worker giữ tối đa bốn kết quả tính và hai tập quan hệ đã kiểm SHA-256. Tạo lại
container vẫn dùng được cache trên máy chủ. Chạy ngoài Compose, đường dẫn
mặc định là `/tmp/flashflood-gold-impact`.

Tiến trình tính giữ một mạng đường và đường đi cơ sở trong RAM đến 240 giây
sau lần tính cuối. Khóa gồm phiên bản graph, đường, profile, điểm tiếp cận,
ba snapshot Silver tương ứng, xe, nhóm đích và tiêu chí tối ưu. Tìm
`impact_checkpoint_hit kind=routing_network` trong log để nhận biết lần dùng lại.
Mỗi giờ vẫn tính lại đóng đường, chi phí và khả năng tiếp cận theo tình huống.
Các bước ghi và công bố chạy trong tiến trình riêng. Khi nhận đúng HTTP 503
`worker_busy`, client chờ tăng dần tổng cộng tối đa 179 giây rồi trả lỗi cho
Airflow nếu vẫn bận.

Trong [mô phỏng](../../../../docs/runbooks/live_simulation.vi.md), dashboard
có thể xem phơi nhiễm tạm từ Redis trước khi Gold công bố. Khi có bản tạm,
`dashboard-routing` cho phép truy vấn KG, công trình và đường, tìm tuyến theo
cặp điểm. Bản tạm dùng toàn bộ quyết định lưu vực của cùng một mốc và phiên
bản mạng đường đã ghim. Khi Gold công bố, web chuyển sang API của release.
Bảng đánh giá tiếp cận toàn bộ khu dân cư vẫn do DAG Gold tạo.

Báo cáo `OPEN` cập nhật trạng thái hiện trường theo chiều. Căn cứ né đường
do các basin đóng góp vẫn giữ riêng. Adapter `assessment.py` đưa các dòng
CURRENT 3h về contract quyết định để Impact đọc. KG kiểm tra phơi nhiễm trực
tiếp cho `MONITOR` và `PRIORITY_REVIEW`. Chỉ `PRIORITY_REVIEW` mở rộng thêm
một bước hạ lưu. Policy đồ án `experimental_basin_exclusion_v1` cho phép
Assessment `experimental` hoặc `validated` tham gia định tuyến khi dữ liệu
và kết quả phân loại đều `OK`. Cả hai mức `MONITOR` và `PRIORITY_REVIEW`
đều loại chiều đường giao basin. Policy `strict_basin_exclusion_v1` yêu cầu
ngưỡng `validated`. Thiếu mapping hoặc kết quả `PARTIAL` vẫn giữ trạng thái
`UNKNOWN` khi chưa có căn cứ khác. API đánh dấu tuyến đồ án với
`routing_basis=experimental`. Khả năng tiếp cận có baseline để đối chiếu.

## Đọc kết quả

Dùng `release_id` từ task `publish_release` để đọc manifest và ghim lần lượt
`output_snapshot_refs` trước khi truy vấn các bảng con. Có thể thấy dòng Gold
ngay sau commit, còn Serving chỉ dùng release đã có manifest `PUBLISHED`.

```sql
SELECT release_id, target_times, generation, coverage_summary
FROM lakehouse.meta.risk_release_manifest
WHERE status = 'PUBLISHED'
ORDER BY published_at DESC;
```

Ba đầu ra là `gold.basin_impact`, `gold.road_segment_impact` và
`gold.release_settlement_accessibility`. Với bảng đường lưu thưa, cần kiểm tra
khóa của cạnh, chiều và profile trong artifact `coverage_ref` khi không có dòng
impact tương ứng. Đọc đúng `coverage_sha256` để xác nhận artifact.

Endpoint `GET /api/v1/routing/release-road-states` ghim snapshot Gold trong
manifest và đọc ngoại lệ theo batch qua Trino. Nó đối chiếu các khóa với graph
và coverage trước khi phục dựng toàn bộ chiều đường của mỗi target và profile.
Xem [ví dụ gọi API](../../../../docs/runbooks/road_routing_accessibility.md).

Lịch operational mặc định tắt. Đặt `enable_operational_schedule: true` trong
`config/pipelines/gold/impact.yaml` để nghe asset assessment, báo cáo đường và
KG. Lịch đối soát định kỳ cũng kiểm tra báo cáo vừa có hiệu lực hoặc hết hạn.
Khi facts giữ nguyên, pipeline sử dụng lại cùng release. Có thể trigger tay
cùng set để phát lại event từ release đã công bố.
