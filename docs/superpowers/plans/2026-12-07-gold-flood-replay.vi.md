# Pipeline Gold Historical Replay

**Mục tiêu.** Phát lại một sự kiện lũ Sơn La theo slot, dùng cùng kết quả assessment, tác động và định tuyến như Live. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Contract Replay](../../schema_contract/data.md#historical-replay--run-và-slot-đề-xuất)

**Đầu vào.** `silver.observed_flood_event`, revision và evidence sự kiện, khoảng replay, bước slot, policy và snapshot ghi rõ dữ liệu dùng cho hồi cứu. **Đầu ra.** `gold.flood_replay_run` và `gold.flood_replay_slot` chứa refs tới assessment/release theo từng slot. `web/dashboard` mở slot để đọc bản đồ và gọi route theo release đó.

## Thứ tự làm file

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `src/flashflood_data/shared/gold_replay_tables.py` · mới | Định nghĩa schema run/slot. Kết nối qua `src/flashflood_data/storage/iceberg_schemas.py`. |
| 2 | `src/flashflood_data/pipelines/gold_flood_replay/models.py` · mới | Kiểm event revision, UTC, khoảng timeline và warm-up. Tạo ID xác định từ mốc, policy, phiên bản và snapshot. |
| 3 | `src/flashflood_data/pipelines/gold_flood_replay/runtime.py` · mới | Lập slot, tìm assessment/release có sẵn và gọi runtime Assessment/Impact theo lô với context replay cho phần thiếu. Kiểm refs trước khi đánh dấu `READY`. |
| 4 | `src/flashflood_data/pipelines/gold_flood_replay/airflow.py`, `airflow/dags/gold_flood_replay.py` · mới | `plan_replay → materialize_slots → publish_replay`. Lần chạy tay bắt đầu từ một event đã kiểm dữ liệu. |
| 5 | `src/flashflood_data/serving/replay/repository.py` · mới | Đọc run, slot, trạng thái từng slot và `release_refs`. |
| 6 | `src/flashflood_data/serving/replay/api.py` · mới | Endpoint danh sách replay, timeline và slot. Nối vào FastAPI app trong plan Serving. |

## Task và điều kiện đạt

- [ ] Chọn một event đã audit. Trận 26–27/07/2025 có dữ liệu tương ứng trong demo và có thể dùng làm ứng viên nếu các snapshot chính thức đủ coverage. Đọc chuỗi trước đợt mưa cho warm-up. Ghi rõ khi lớp hạ tầng hoặc dân số từ phiên bản hiện có được dùng để minh họa quá khứ.
- [ ] Chạy hồi cứu trước. Với replay vận hành, ghim as-of theo slot và đối chiếu thời điểm nguồn khả dụng, thu nhận, commit hoặc công bố theo contract. Dùng context riêng khi tính bù. Slot thiếu dữ liệu trả `PARTIAL` hoặc `NO_DATA`.
- [ ] Kiểm `tests/integration/pipelines/test_gold_flood_replay.py` gồm mở lại sau khi Live có release mới, tua qua slot không có dữ liệu và replay trước `available_at`. Ghim snapshot và graph version cần giữ theo retention.
- [ ] Bàn giao **một event đủ timeline**. Mưa, tác động, giải thích KG và route của một slot phải truy được cùng `release_id`; mở lại slot giữ đúng phiên bản.
