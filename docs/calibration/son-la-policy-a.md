# Chọn ngưỡng Policy A cho replay Sơn La

Đã đóng băng **P95 cho mưa dư SCS–CN và P95 cho runoff bề mặt** ở cửa sổ
**CURRENT 3 giờ**, với phân vị tính trên tất cả cửa sổ hợp lệ của từng
basin, kể cả giờ khô. Bộ ngưỡng chỉ áp dụng với hồ sơ nguồn **ERA5-Land** và
cấu hình hồi cứu đã thử. Ngưỡng là số mm riêng theo basin và tín hiệu.
[Bộ ngưỡng experimental](son-la-policy-a-441318d68d5be2ae-f1e3a4fb3380.json)

## Dữ liệu và cách chọn

| Phần | Thời kỳ theo UTC | Số dòng basin–giờ |
| --- | --- | ---: |
| Phân phối tham chiếu | Tháng 7–8/2022 và tháng 7–8/2023 | 532.704 |
| So sánh và chọn cặp phân vị | Tháng 7–8/2024 | 266.352 |
| Kiểm tra sau khi đóng băng | Tháng 7–8/2025 | 266.352 |

Tất cả đợt có bảy ngày khởi tạo riêng trước đầu kỳ. Cả hai tháng của một
năm chạy trên một timeline, nên một đợt kéo qua ranh tháng giữ trạng thái
tích lũy. Dùng cùng snapshot Weather, CN và ranh basin với lượt thử trước.
Giữ giới hạn khoảng khô 0,20 mm mỗi giờ và 0,80 mm trong sáu giờ.
Cấu hình này dùng CN nền II khi chưa có bộ tham chiếu ẩm phù hợp.
[Biên nhận đầu vào và cấu hình](son-la-policy-a-selection.json)

Phân vị dùng nội suy tuyến tính chính xác bằng NumPy. Mỗi ngưỡng cần
ít nhất 240 cửa sổ hợp lệ, 10 đợt mưa theo basin, 10 cửa sổ đạt ngưỡng
phân vị, 3 đợt khác nhau trong phần đuôi và độ phủ tối thiểu 75% theo
cohort. Các điều kiện này được chọn cho phép thử nghiên cứu. Cửa sổ chồng
lấn thuộc cùng đợt không làm tăng số đợt độc lập. Giá trị bằng 0, mẫu
thiếu hoặc hồ sơ nguồn khác sẽ không được dùng làm ngưỡng.

Công cụ so **32 phương án** gồm 16 cặp P90/P95/P97.5/P99 trên mỗi cohort.
Hai cohort là toàn bộ cửa sổ hợp lệ và cửa sổ có mưa thuộc đợt đã khởi
tạo. Khi còn thiếu nhãn lũ, phép chọn ưu tiên độ phủ hai tín hiệu và độ
ổn định ngưỡng giữa hai năm tham chiếu, rồi chọn cặp gần P95/P95 nhất
trong nhóm đạt các điều kiện đó. Có **357 ngưỡng** được xuất, gồm mưa dư
cho 178 basin và runoff cho 179 basin. Trong số đó, 69,5% có hai phân vị
theo năm chênh nhau tối đa hai lần.
[Ma trận và đánh đổi giữa độ phủ, độ ổn định và số cờ](son-la-policy-a-selection.json)

## Kết quả trên tập giữ riêng 2025

| Kết quả | Số dòng |
| --- | ---: |
| Có thể phân loại bằng cả hai tín hiệu | 241.433 |
| Có một tín hiệu phân loại được | 23.592 |
| Chưa phân loại được | 1.327 |
| Theo dõi | 19.577 |
| Ưu tiên rà soát | 11.712 |

Tổng cộng **11,81%** số dòng phân loại được có ít nhất một cờ. Đây là
tỷ lệ khối lượng cần theo dõi. Dữ liệu chưa đủ nhãn theo basin và giờ
để tính recall, false-positive rate hoặc thời gian báo trước thực tế.
Cặp phân vị được đóng băng trước khi tính các chỉ số này. Riêng đợt
26–27/07/2025 đã từng dùng để kiểm tra độ phủ tín hiệu SCS–CN và chẩn đoán
tác động của khoảng khởi tạo 7 ngày.
Công cụ đã đối chiếu cả sáu trường hợp phân loại quan sát được với
hàm `apply_policy_a` dùng trong runtime.
[Kết quả tập giữ riêng](son-la-policy-a-held-out.json)

### Đợt 26–27/07/2025

Tại basin ứng viên `4121027490`, ngưỡng mưa dư là **1,867 mm** và
ngưỡng runoff là **0,709 mm**. Replay trả **Theo dõi lúc 01:00** và
**Ưu tiên rà soát từ 02:00 đến 06:00 ngày 27/07** theo giờ Việt Nam.
Ở các mốc 20:00–00:00, cả hai biến dưới ngưỡng. Nhân chứng ở Mé Bon ghi
nước tràn đường khoảng 21:30–22:00, còn nhân chứng Huổi Sài thấy lũ đã về
lúc 21:00. Cờ trong replay xuất hiện sau các mốc lời kể. Basin vẫn là
ứng viên vì hồ sơ chưa có tọa độ hoặc phạm vi lũ xác nhận để gán nhãn.
[Hồ sơ đối chiếu vị trí](son-la-site-overlay-2025-07-26.json) ·
[Sơn La TV về Mé Bon](https://sonlatv.vn/mua-lu-gay-thiet-hai-nang-ne-tai-son-la-28947.html) ·
[Sơn La TV về Huổi Sài](https://sonlatv.vn/huoi-sai-sau-con-lu-28997.html)

Hai stage Spark của Gold đã tái hiện cả 11 mức trên basin ứng viên bằng
đúng file ngưỡng đã đóng băng. Lượt thử dùng checkpoint staging.
[Biên nhận Spark](son-la-policy-a-spark-receipt.json)

Kiểm kê lại Silver có **0/3 hồ sơ** đạt điều kiện rà soát chia tập.
Các bản tin bổ sung xác nhận đợt lũ theo xã hoặc bản. Chúng chưa đủ để
định vị cửa vào cầu, đoạn đường nước tràn hoặc vị trí dòng lũ ở cấp basin.
Khoảng vắng tin báo giữ là `unlabeled`.
[Kiểm kê nhãn Silver](son-la-policy-a-label-audit.json) ·
[Báo cáo Công an Sơn La](https://congan.sonla.gov.vn/cong-an-son-la-chu-dong-thuc-hien-nhieu-bien-phap-phong-chong-thien-tai-va-giup-nguoi-dan-khac-phuc-hau-qua-mua-lu/)

## Chạy lại

Từ thư mục gốc, khi Trino đang chạy và các snapshot còn được giữ.

```bash
replay_data=dataset/lakehouse/staging/policy-a-selection
calibration_output=docs/calibration

.venv/bin/python -m tools.calibration.policy_a_signals \
  --output-dir "$replay_data" 2022 2023 2024
.venv/bin/python -m tools.calibration.select_policy_a choose \
  --data-dir "$replay_data" --output-dir "$calibration_output"

.venv/bin/python -m tools.calibration.policy_a_signals \
  --output-dir "$replay_data" 2025
.venv/bin/python -m tools.calibration.select_policy_a held-out \
  --data-dir "$replay_data" --output-dir "$calibration_output"
```

Đối chiếu lại đúng đợt 26–27/07 bằng hai stage Spark mà không gọi publish.

```bash
.venv/bin/python -m tools.calibration.select_policy_a spark-envelope \
  --output-dir "$calibration_output" > /tmp/son-la-policy-a-replay.json
docker compose exec -T -e PYTHONPATH=/opt/flashflood/src airflow-scheduler \
  python /opt/flashflood/tools/calibration/replay_policy_a_spark.py \
  < /tmp/son-la-policy-a-replay.json
```

Bộ ngưỡng thử nghiệm giữ trạng thái `experimental`. Để chuyển sang cảnh
báo vận hành, cần nhãn lũ theo thời gian và basin đã kiểm chứng, kiểm tra
độc lập trên dữ liệu khả dụng tại thời điểm cảnh báo, và đánh giá hệ quả
lên KG và định tuyến theo kế hoạch. File cấu hình ngưỡng chính thức vẫn để
trống.
