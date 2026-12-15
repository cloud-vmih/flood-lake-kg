# Công bố Historical Replay

DAG `gold_flood_replay` dựng timeline tối đa 72 giờ theo bước 1 giờ. Mỗi release Gold hồi cứu đầu vào ứng với một giờ. DAG kiểm tra hồ sơ lũ đã duyệt trong Silver, phiên bản cấu hình và những snapshot được tham chiếu. Slot được ghi vào `gold.flood_replay_slot` trước. Sau audit, DAG ghi run `READY` vào `gold.flood_replay_run` cùng mã snapshot của bảng slot. Dashboard dùng đúng snapshot này để đọc từng mốc và dùng release của mốc đó để truy vấn bản đồ.

Replay ưu tiên mưa GSMaP Standard, sau đó dùng ERA5-Land cho cửa sổ còn thiếu. Quy tắc này áp dụng cả trong đoạn đọc lùi khởi tạo SCS–CN. PDIR-Now là nguồn dự phòng của Live. Danh sách Replay trên web chỉ hiện timeline đã qua kiểm tra nguồn. Timeline cũ vẫn được lưu trong Iceberg theo ID phục vụ audit.

Khi bật `fill_missing`, cần ít nhất một release hồi cứu trong timeline để làm mốc cấu hình. DAG tìm release đã audit cùng phạm vi, phiên bản basin, Curve Number, ngưỡng, graph và chính sách Impact, rồi kiểm nguồn từng khoảng mưa và đoạn khởi tạo. Các giờ chưa có release phù hợp được gom theo nhóm liên tiếp và chạy Assessment với cùng snapshot Silver Weather đã ghim. Chế độ chỉ công bố các release được chỉ định vẫn dùng được bằng cách bỏ `fill_missing` hoặc đặt `false`.

Giờ được tính tiếp Impact khi có ít nhất một basin có đủ mưa, mưa dư và runoff theo kiểm tra của Assessment CURRENT 3 giờ. Khi bộ ngưỡng chưa áp dụng được cho nguồn mưa, release vẫn giữ các số liệu đã tính và đánh dấu mức ưu tiên chưa xác định. Các basin thiếu dữ liệu giữ cờ riêng. Nếu toàn bộ basin chưa đủ ba tín hiệu, slot nhận `NO_DATA` với lý do `INSUFFICIENT_ASSESSMENT_INPUT`. Lỗi Spark, Iceberg hay KG được báo ở task tương ứng để retry.

## Mẫu Sơn La 26–27/07/2025

Trong Airflow, bỏ pause DAG `gold_flood_replay` rồi trigger với cấu hình dưới đây. Chế độ tự tính bù dùng Spark và service `gold-impact-worker` cùng Neo4j. `timeline_end` là cận loại trừ. `warmup_start` là mốc đọc lùi để khởi tạo trạng thái đợt mưa.

```json
{
  "flood_event_id": "6461f218d063ce397746dd0f182884036cdb2ef4199fd304132ba28101d4e327",
  "event_revision": 1,
  "timeline_start": "2025-07-26T18:00:00Z",
  "timeline_end": "2025-07-26T22:00:00Z",
  "warmup_start": "2025-07-19T18:00:00Z",
  "release_ids": ["risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51"],
  "fill_missing": true
}
```

Sau khi DAG thành công, mở [dashboard](http://127.0.0.1:8097/), chọn **Phát lại lịch sử** và mở timeline mới nhất ngày 27/07/2025. Timeline có bốn mốc từ 01:00 đến 04:00 theo giờ Việt Nam. Mốc 02:00 dùng release đã công bố. DAG tìm hoặc tính bù 01:00, 03:00 và 04:00. Hồ sơ sự kiện Silver ghi thời gian lũ theo khoảng. Các mốc theo giờ trên web là giờ hiệu lực của kết quả đánh giá.

Lượt `replay_son_la_historical_sources` đã công bố đủ bốn mốc bằng mưa ERA5-Land, dùng lại release 02:00. Số basin có đủ hai tỷ số Policy A ở cửa sổ 3 giờ lần lượt là 168, 171, 173 và 173 trên 179 basin. [Mở timeline đã kiểm tra](http://127.0.0.1:8097/?replay=replay-a64f858302231d403c6244b3e7e90220f41f12ca17b4e5e43c453a1a6ab2dc75)

Dùng `GET /api/v1/replays?scope_id=basins-2c75c47118ca1bb22cf92dbd` để tìm ID timeline và `GET /api/v1/replays/<replay_run_id>/slots` để xem trạng thái từng giờ. Có thể chia sẻ đường dẫn web qua `?replay=<replay_run_id>`. Trigger lại với cùng đầu vào dùng lại timeline đã công bố.

Khi dữ liệu được bổ sung, có thể trigger lại với cấu hình trên. DAG dùng lại các release phù hợp và công bố timeline mới khi đầu vào hoặc trạng thái slot đổi. Timeline đã xác minh nguồn vẫn mở theo ID nếu các snapshot tham chiếu còn được giữ trong Iceberg. Chế độ operational as-of và cơ chế tự giữ snapshot nằm ở các bước tiếp theo.

Khi đổi `routing_policy_id` của Gold Impact, trigger `gold_flood_replay`
với `fill_missing: true` và các `release_ids` của timeline cần cập nhật.
DAG dùng lại Assessment đã công bố cho những giờ đã có trong danh sách,
chạy lại Impact theo policy mới và công bố timeline với các release mới.
