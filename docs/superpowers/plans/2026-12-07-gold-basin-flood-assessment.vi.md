# Pipeline Gold Basin Flood Assessment

**Mục tiêu.** Hoàn thiện DAG hiện có để công bố assessment đã audit, sau đó mở rộng CURRENT 1h/3h/6h và PROJECTED IFS. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Contract Gold](../../schema_contract/data.md#4-gold-và-serving--mô-hình-đánh-giá-sản-phẩm)

**Đầu vào.** `silver.basin_weather_value`, `silver.basin_curve_number` và phiên bản basin đã chọn. Nhánh live ưu tiên GSMaP NOW rồi PDIR-Now. Nhánh hồi cứu ưu tiên GSMaP Standard rồi PDIR-Now và ERA5-Land. Cả hai kiểm `as_of_time`, chất lượng và độ phủ theo cửa sổ. Surface runoff từ ERA5-Land.

**Đầu ra.** `gold.basin_flood_assessment`, `gold.basin_assessment_summary` theo lộ trình và asset `flood_assessment_published`. Payload gồm `sets[]` với `assessment_set_id`, `snapshot_id`, `target_time`, `scope_id`, `is_full_scope`, `run_mode` và `row_count`. Impact đọc payload và snapshot. Replay dùng lại đường chạy cùng schema.

## Thứ tự làm file

Đường dẫn package là `src/flashflood_data/pipelines/gold_basin_flood_assessment/`.

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `publish.py` | Trả danh sách assessment set đã commit và audit. `runtime.py` dùng kết quả để trả receipt cho task publish. |
| 2 | `airflow.py` | Đọc receipt ở `publish_assessment` và phát asset cho Impact. Entrypoint DAG hiện có gọi factory trong file này. |
| 3 | `config.py`, `config/pipelines/gold/basin_flood_assessment.yaml` | Nạp cửa sổ và policy ngưỡng theo loại đánh giá, nguồn và version. `runtime.py` đọc cấu hình khi lập kế hoạch. |
| 4 | `models.py`, `inputs.py` | `models.py` giữ target, cửa sổ và as-of. `inputs.py` chọn mưa, độ ẩm, runoff và IFS cycle đủ điều kiện. `spark_job.py` gọi logic chọn nguồn. |
| 5 | `storm.py`, `scoring.py` | `storm.py` chia đợt, tính chuỗi mưa dư. `scoring.py` cộng ra từng cửa sổ và gắn tỷ số/mức ưu tiên theo ngưỡng. |
| 6 | `spark_job.py`, `runtime.py`, `publish.py` | Tái sử dụng chuỗi mưa dư cho các cửa sổ, tạo assessment IDs và công bố riêng CURRENT/PROJECTED. `airflow.py` chỉ truyền yêu cầu và receipt giữa task. |

## Task và điều kiện đạt

- [x] **Nối CURRENT 3h.** Phát event sau audit. Assessment chỉ chứa một phần scope có `is_full_scope=false` để consumer phân luồng. Retry dùng lại khóa và commit đã audit. PDIR-Now đã kiểm ở cả hai chế độ bằng fixture Spark.
- [ ] **Hiệu chỉnh nguồn và cửa sổ.** Đọc reference/threshold version từ job đánh giá. Kiểm cửa sổ cắt qua hai đợt, mưa thiếu, thứ tự rank và trường hợp thiếu ngưỡng. CURRENT 1h/3h/6h ghim cùng `target_time`, 3h là căn cứ định tuyến mặc định. [Plan reference và đánh giá](2026-12-07-gold-assessment-evaluation.vi.md)
- [ ] **PROJECTED IFS.** Chọn cycle đã có tại as-of, clone trạng thái đợt tại cutoff và xử lý phần thiếu sau cutoff bằng trạng thái coverage phù hợp. So fixture vận hành có forecast tới trễ và xác nhận lần tính forecast giữ nguyên trạng thái CURRENT.
- [ ] **Bàn giao.** Chạy `.venv/bin/pytest -q tests/unit/pipelines/gold_basin_flood_assessment tests/integration/pipelines/test_gold_basin_flood_assessment.py tests/contract/infra/test_gold_flood_assessment_dag.py`. Kiểm ít nhất một assessment set đầy đủ scope trong Airflow và đối chiếu snapshot mà Impact đọc.
