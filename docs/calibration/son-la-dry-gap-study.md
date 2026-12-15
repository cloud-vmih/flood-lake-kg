# Thử nghiệm nhận diện khoảng khô cho SCS–CN tại Sơn La

Lượt Gold tháng 7/2025 có đủ mưa và runoff nhưng mưa dư đều `null`.
Chuỗi mưa trước đợt không có sáu giờ liên tiếp đúng 0 mm để khởi tạo SCS–CN.
[Hồ sơ lượt Gold gốc](son-la-assessment-2025-07-26.md)

## Quy tắc thử

Giữ yêu cầu đủ sáu giờ liên tiếp. Thử giới hạn lượng mưa của từng giờ và
tổng cả sáu giờ. Một giờ thiếu dữ liệu làm đứt chuỗi. Lượng mưa đầu vào và
lượng mưa xuất ra theo cửa sổ giữ nguyên giá trị gốc. Khi chưa đủ điều
kiện kết thúc đợt, mưa nhỏ vẫn được cộng vào lượng mưa tích lũy của đợt
đang diễn ra.

Khi chuỗi đủ điều kiện, đặt lại trạng thái vào cuối giờ xác nhận khoảng
khô. Mưa dư tại giờ xác nhận là 0 nếu có CN hợp lệ. Việc đổi cách tách
đợt có thể làm đổi lượng mưa dư về sau và thời điểm dùng để chọn CN.

Lượt thử đọc các snapshot Silver đã ghim, chọn đúng nguồn và revision
đủ điều kiện theo quy tắc hồi cứu, sau đó gọi cùng hàm `score_basin`
với Gold. Lượt thử dùng CN của cùng một build và giữ cấu hình tham chiếu
ẩm của lượt gốc. Kết quả lưu vào JSON phục vụ đối chiếu ngoại tuyến.
[Công cụ chạy lại](../../tools/calibration/study_dry_gap.py)

## Chọn ngưỡng thử nghiệm

So năm cặp giới hạn theo đơn vị mm mỗi giờ và mm trong sáu giờ.
Các cặp lần lượt là `0.01 / 0.04`, `0.025 / 0.10`, `0.05 / 0.20`,
`0.10 / 0.40` và `0.20 / 0.80`. Chọn cặp nhỏ nhất đạt ít nhất 95% mức
tăng tối đa về số dòng đủ mưa dư và runoff ở cửa sổ 3 giờ cho từng
khoảng 2020, 2021 và 2022. Công cụ chọn xong mới truy vấn lại thời tiết
tháng 7/2025. Chẩn đoán quy tắc cũ ở đợt này đã có từ trước, nên đây là
kiểm tra độ phủ trên một đợt giữ riêng trong phép thử, chưa phải kiểm
chứng độc lập về khả năng phát hiện lũ.

Cặp được chọn trong dải thử là **tối đa 0,20 mm mỗi giờ và 0,80 mm trong
sáu giờ**. Đây là cặp lớn nhất trong dải đã thử. Tiêu chí chọn đo tỷ lệ
tính được tín hiệu, còn độ chính xác của mưa dư cần đối chiếu riêng với
quan trắc hoặc tài liệu từng trận.

| Khoảng thử | Số dòng có đủ mưa dư và runoff 3 giờ với quy tắc đúng 0 mm | Với ngưỡng thử | Tổng số dòng 3 giờ |
| --- | ---: | ---: | ---: |
| 06/08/2020 | 1.287 | 1.760 | 1.969 |
| 24–25/08/2021 | 392 | 863 | 1.969 |
| 24/06/2022 | 1.062 | 1.068 | 1.074 |
| 26–27/07/2025, giữ riêng | 0 | 735 | 1.969 |

Với cùng khoảng khởi tạo 48 giờ trong đợt giữ riêng, số dòng đủ cặp
tín hiệu ở cửa sổ **1, 3, 6 giờ** lần lượt là **795, 735, 649**.
Riêng basin ứng viên `4121027490` vẫn thiếu mưa dư ở cả 11 mốc 3 giờ.
Chuỗi mưa trước giờ đích đầu ở đợt này đều lấy từ ERA5-Land.
[Kết quả, snapshot và SQL](son-la-dry-gap-study.json)

Kiểm tra bổ sung với **cùng cặp giới hạn** và khởi tạo 7 ngày cho kết quả
**1.881, 1.871 và 1.856** dòng đủ cặp tín hiệu ở cửa sổ **1, 3 và 6 giờ**.
Basin `4121027490` có mưa dư ở cả **11/11 mốc của mỗi cửa sổ**. Trong
48 giờ, khoảng sáu giờ ít mưa nhất của basin này vẫn có tổng **0,917 mm**
và có một giờ **0,234 mm**, vượt cả hai giới hạn thử. Với 7 ngày, tìm
được khoảng có tổng **0,029 mm** và giờ mưa lớn nhất **0,018 mm**.

Đây là phép thử bổ sung về độ nhạy với độ dài chuỗi đầu vào. So sánh
giữa 48 giờ và 7 ngày cho thấy nguyên nhân thiếu mưa dư ở basin này có
thể xử lý bằng cách đọc đủ lịch sử và dùng quy tắc tách đợt phù hợp.
Trong lượt 7 ngày, 12 basin có hơn một mã đợt mưa trong khoảng tính.
Cần rà các lần tách này và đối chiếu mưa dư với hồ sơ lũ đã xác minh
trước khi dùng quy tắc cho cảnh báo.
[Kết quả kiểm tra khởi tạo 7 ngày](son-la-dry-gap-study.json)

Hai stage Spark `stage_weather_windows` và `compute_assessment` đã chạy
trên cùng snapshot và trả đúng số lượng theo từng cửa sổ như phép thử
ngoại tuyến. Lượt này dừng ở checkpoint staging.
[Biên nhận Spark và cấu hình chạy](son-la-dry-gap-spark-receipt.json)

## Chạy lại và cấu hình

```bash
.venv/bin/python -m tools.calibration.study_dry_gap \
  --output /tmp/son-la-dry-gap-study.json
```

Để thử trên một môi trường Airflow hồi cứu riêng, có thể khai báo cặp
giới hạn trong cấu hình Gold. Giá trị này tham gia định danh cấu hình
Assessment, nên phép thử có giá trị truy vết riêng.

```yaml
retrospective_dry_gap:
  hourly_max_mm: 0.20
  total_max_mm: 0.80
```

Ở cấu hình mặc định, trường này để trống. Mức thử chỉ dùng cho hồi cứu.
Chưa bật ngưỡng Policy A. Khi làm tiếp live mode, cần lưu thời điểm bắt
đầu đợt, CN đã chọn, lượng mưa tích lũy và mốc đã xử lý theo basin. Trạng
thái cần gắn với phiên bản đầu vào để dữ liệu đến muộn có thể kích hoạt
tính lại từ khoảng khô đã xác nhận gần nhất.
