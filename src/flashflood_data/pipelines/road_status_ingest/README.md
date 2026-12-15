# Road Status Ingest

DAG [`road_status_ingest`](../../../../airflow/dags/road_status_ingest.py) nạp
báo cáo thực tế về đường mở, hạn chế hoặc đóng. Mỗi báo cáo giữ nguồn, thời
điểm có thông tin, thời gian hiệu lực và kết quả ghép vào phiên bản mạng đường.

## Đầu vào và cách chạy

Đưa CSV hoặc GeoJSON vào inbox cấu hình. Mỗi báo cáo cần `status` thuộc
`OPEN`, `RESTRICTED`, `CLOSED` và `valid_from` có múi giờ. Cần ít nhất một
tham chiếu để ghép vị trí, gồm `road_edge_id`, `crossing_id`, `road_ref` hoặc
hình học WGS84. Có thể thêm `valid_to` và `available_at`. Cần bản Silver Road
đã audit.
[Cấu hình inbox và tiêu chí ghép](../../../../config/pipelines/road_status_ingest.yaml).

Trigger thủ công với URI file vừa đưa lên. Nếu cung cấp `sha256`, DAG kiểm
tra checksum trước khi nạp.

```json
{
  "object_uri": "s3://staging/road-status/inbox/reports.csv",
  "sha256": "<SHA-256 của file>"
}
```

Khi đã có dữ liệu Bronze và cần ghép lại theo graph mới, gửi
`{"road_version":"<road_version>"}` mà bỏ `object_uri`.

## Flow và đầu ra

| Task | Công việc |
| --- | --- |
| `land_status_batch` | Đọc file trong inbox, tính checksum, giữ bản gốc bất biến trong Raw và đăng ký Meta. |
| `parse_status_batch` | Đọc từng bản ghi và ghi payload vào `bronze.road_status_raw`. |
| `publish_road_status` | Kiểm tra trạng thái, thời hiệu và vị trí, sau đó ghi bằng chứng đã đối chiếu vào `silver.road_status_evidence`. |
| `emit_road_status_updated` | Phát asset `road_status_updated` khi có kết quả ghép mới đã audit để DAG khả năng tiếp cận xử lý. |

Bản ghi sai quy tắc được đưa vào `quarantine.rejected_rows`. Báo cáo có vị trí mơ hồ được giữ
với trạng thái rà soát để người dùng kiểm tra trước khi áp dụng vào định tuyến.
[Cách nạp báo cáo và chạy kịch bản](../../../../docs/runbooks/road_routing_accessibility.md#2-chạy-kịch-bản-gián-đoạn).

## File để đọc

1. [airflow.py](airflow.py) nối task và phát asset. [runtime.py](runtime.py) quản lý
   snapshot, Raw, Bronze, Silver và audit.
2. [source.py](source.py) tạo nhận dạng file theo checksum. [parser.py](parser.py)
   đọc CSV/GeoJSON.
3. [quality.py](quality.py) kiểm tra nội dung và thời hiệu.
   [match.py](match.py) ghép báo cáo vào cạnh đường hoặc giao cắt.
