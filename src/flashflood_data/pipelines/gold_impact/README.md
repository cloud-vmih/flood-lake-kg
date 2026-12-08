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
xử lý và mặc định tối đa 3 GiB RAM (`GOLD_IMPACT_WORKER_MEMORY`). Log chi tiết xem bằng
`docker compose logs gold-impact-worker`. Báo cáo `OPEN` cập nhật trạng thái hiện trường theo chiều; căn cứ né đường
do các basin đóng góp vẫn giữ riêng. `avoid_levels` mặc định rỗng đến khi
ngưỡng được kiểm chứng. Assessment chưa có mức ưu tiên sẽ tạo trạng thái
`UNKNOWN` cho phần nguy cơ tương ứng. Khả năng tiếp cận vẫn có baseline để đối
chiếu. Luồng hiện tại dùng phơi nhiễm theo lưu vực và quan hệ hạ lưu khi đủ căn
cứ. Footprint ngập đã xác minh cần nguồn được audit trước khi đưa vào tính.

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

Lịch operational mặc định tắt. Đặt `enable_operational_schedule: true` trong
`config/pipelines/gold/impact.yaml` để nghe asset assessment, báo cáo đường và
KG. Lịch đối soát định kỳ cũng kiểm tra báo cáo vừa có hiệu lực hoặc hết hạn.
Khi facts giữ nguyên, pipeline sử dụng lại cùng release. Có thể trigger tay
cùng set để phát lại event từ release đã công bố.
