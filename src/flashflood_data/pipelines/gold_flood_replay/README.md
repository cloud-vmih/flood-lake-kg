# Gold Flood Replay

DAG [`gold_flood_replay`](../../../../airflow/dags/gold_flood_replay.py)
xây timeline theo giờ cho một đợt lũ đã ghi nhận ở Sơn La. Mỗi giờ trỏ tới
risk release phù hợp để dashboard mở đúng kết quả đánh giá, tác động và mạng
đường dùng khi phát lại.

## Đầu vào và cách chạy

Trigger thủ công với `flood_event_id` và `event_revision` của hồ sơ đã duyệt
trong `silver.observed_flood_event`, `timeline_start`, `timeline_end`,
`warmup_start` và ít nhất một ID trong `release_ids`. Cấu hình hiện hỗ trợ
`retrospective` với bước 60 phút, tối đa 72 giờ. Các mốc tròn giờ UTC, khoảng
phát lại dùng `[timeline_start, timeline_end)`. Release đầu vào phải còn
snapshot đã audit và tương thích về phạm vi cùng phiên bản dữ liệu, chính sách.

Dùng `fill_missing: true` để tìm hoặc tính bù giờ thiếu từ Silver Weather.
Chế độ này cần Spark, `gold-impact-worker` và Neo4j. Mưa dùng GSMaP Standard
trước, rồi ERA5-Land cho cửa sổ còn thiếu, kể cả đoạn đọc lùi khởi tạo SCS–CN.
[Conf mẫu Sơn La 26–27/07/2025 và cách mở web](../../../../docs/runbooks/historical-replay.md).

## Thứ tự task

| Task | Công việc |
| --- | --- |
| `plan_replay` | Kiểm tra hồ sơ lũ, khung giờ và release đầu vào. |
| `stage_missing_weather` | Khi bật tính bù, xác định các giờ cần xử lý và chuẩn bị phần Silver Weather liên quan. |
| `compute_missing_assessments` | Tính Assessment cho các nhóm giờ còn thiếu. |
| `publish_missing_assessments` | Ghi Assessment đủ điều kiện và thu thập tham chiếu cho bước Impact. |
| `compute_missing_impacts` | Tính Impact cho những giờ cần bổ sung. |
| `resolve_timeline` | Công bố release mới, đối chiếu với các release đã có và chốt trạng thái từng giờ. |
| `materialize_slots` | Ghi từng giờ vào `gold.flood_replay_slot`. |
| `publish_replay` | Sau audit, công bố run `READY` vào `gold.flood_replay_run` kèm snapshot của bảng slot. |

Một giờ thiếu đầu vào trên tất cả basin có thể nhận `NO_DATA` với lý do
`INSUFFICIENT_ASSESSMENT_INPUT`. Airflow hiển thị lỗi Spark, Iceberg hoặc KG tại
task tương ứng để có thể retry. Chạy lại với cùng đầu vào dùng lại timeline đã công bố.
Khi release hoặc trạng thái giờ thay đổi, timeline mới có ID riêng.
[Dashboard và các thao tác trên web](../../../../web/dashboard/README.md).

## File để đọc

1. [airflow.py](airflow.py) nối các task. [models.py](models.py) định nghĩa yêu
   cầu, mốc giờ và trạng thái từng slot.
2. [fill.py](fill.py) thực hiện tính bù. [runtime.py](runtime.py) kiểm tra release,
   ghi timeline và audit.
3. [API Replay](../../serving/replay/api.py) đọc run và slot đã công bố cho dashboard.
