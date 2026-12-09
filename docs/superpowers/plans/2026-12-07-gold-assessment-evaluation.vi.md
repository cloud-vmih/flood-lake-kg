# Job Gold Reference và đánh giá phương pháp

**Mục tiêu.** Tạo bộ tham chiếu mưa/độ ẩm và kiểm chứng ngưỡng trước khi tự động dùng assessment để né đường trong live. Bước đầu triển khai job batch chạy tay theo bộ tham chiếu và cấu hình. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Thiết kế thực nghiệm](../../FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md#8-kế-hoạch-thực-nghiệm)

**Đầu vào.** Assessment theo phiên bản, mưa và độ ẩm Silver, hồ sơ lũ lịch sử và tập sự kiện chia theo đợt. **Đầu ra.** `gold.basin_scs_cn_reference`, `gold.model_evaluation` và tham chiếu threshold version được chấp thuận cho DAG assessment. Cấu hình thiếu bằng chứng giữ trạng thái thử nghiệm.

## Thứ tự làm file

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `config/pipelines/gold/assessment_evaluation.yaml` · mới | Khai báo tập đợt calibration/test, nguồn, biến, cửa sổ và version thực nghiệm. |
| 2 | `src/flashflood_data/pipelines/gold_assessment_evaluation/inputs.py` · mới | Chọn snapshot và ghép nhãn theo event revision, basin/version, khoảng thời gian và độ chính xác của evidence. |
| 3 | `src/flashflood_data/pipelines/gold_assessment_evaluation/reference.py` · mới | Tính P99 mưa, phân vị độ ẩm và các thống kê theo nhóm, cùng cỡ mẫu và mức coverage. |
| 4 | `src/flashflood_data/pipelines/gold_assessment_evaluation/metrics.py` · mới | Tính top-k recall, rank, khối lượng cảnh báo và lead time khi có giờ sự kiện đủ chính xác. |
| 5 | `src/flashflood_data/pipelines/gold_assessment_evaluation/runtime.py` · mới | Gọi inputs, reference, metrics và writer dùng chung để ghi hai bảng. Đăng ký schema trong `src/flashflood_data/storage/iceberg_schemas.py`. |
| 6 | `src/flashflood_data/cli/commands/gold_assessment_evaluation.py` · mới | Entrypoint chạy tay theo snapshot và cấu hình. Đăng ký trong `src/flashflood_data/cli/app.py`. |

## Task và điều kiện đạt

- [ ] Kiểm `tests/unit/pipelines/gold_assessment_evaluation/` cho tách tập theo nguyên đợt mưa, loại mẫu thiếu và cách tính metric. Mọi basin của cùng đợt thuộc cùng tập. Báo rõ coverage và các trường hợp chưa đủ thông tin.
- [ ] So baseline mưa 3h với CN cố định, CN theo độ ẩm và CN theo độ ẩm kết hợp runoff. Chạy cấu hình 1h/3h/6h theo từng cửa sổ khi đủ mẫu, giữ version và nguồn. Khóa ngưỡng từ calibration trước khi chạy trên test.
- [ ] Kiểm tích hợp ghi lại cùng snapshot/cấu hình dùng lại ID của lần đánh giá. Bàn giao metric, tập mẫu và ngưỡng đã kiểm cho `gold_basin_flood_assessment`. Các kết quả mới đủ điều kiện mới được dùng bật policy né đường theo mô hình.
