# Kiểm tra cách chia mùa tại Sơn La

Phép thử giữ nguyên P99 mưa và cặp P95/P95 của Policy A để đo tác động của
việc chia tháng. Các kết quả ở đây phục vụ hiệu chỉnh ngoại tuyến.

## Kết quả

**Giữ một nhóm tháng 6–9 cho cả P99 mưa 1/3/6 giờ và Policy A 3 giờ**
trong phiên bản thử nghiệm. Bảng dưới đây ghi tỷ lệ giờ có thể đánh giá
đầy đủ trên dữ liệu 2024. Với Policy A, đầy đủ nghĩa là có thể dùng cả
mưa dư và runoff.

| Chỉ số | Gộp 6–9 | Tách tháng 6 | Tách tháng 9 | Tách tháng 6 và 9 |
| --- | ---: | ---: | ---: | ---: |
| P99 mưa 1 giờ | 99,29% | 75,04% | 99,29% | 75,04% |
| P99 mưa 3 giờ | 98,00% | 74,09% | 95,61% | 71,70% |
| P99 mưa 6 giờ | 96,16% | 72,60% | 83,46% | 54,73% |
| Policy A 3 giờ | 86,66% | 68,60% | 65,57% | 67,87% |

Khi tách tháng 6, ngưỡng P99 mưa 3 giờ chỉ đủ điều kiện ở **1/179 basin**.
Có 178/179 basin dưới sàn độ phủ tham chiếu và 163/179 thiếu số đợt
độc lập trong đuôi P99. Policy A cũng chỉ có ngưỡng mưa dư riêng tháng 6
đạt điều kiện ở một basin, dù cả 179 basin có ngưỡng runoff đạt.
[CSV chi tiết từng basin](season-thresholds-by-basin.csv)

Tách tháng 9 vẫn giữ được độ phủ P99 mưa 1 giờ. Tuy nhiên, trên cùng
tập giờ tháng 9 năm 2024, tỷ lệ vượt ngưỡng tăng từ **3,53% lên 4,86%**,
xa hơn mức 1% dùng làm tiêu chí so sánh. P99 3 giờ và 6 giờ còn mất độ
phủ. Policy A tách tháng 9 giảm độ phủ hai tín hiệu và chưa giảm tải
theo dõi trên tập giờ chung. [CSV so sánh 2024](season-calibration-comparison.csv)

Bộ gộp đã đóng băng được áp dụng vào **524.112 basin–giờ mỗi cửa sổ**
của năm 2025. Độ phủ P99 lần lượt là **99,13%, 97,70% và 95,77%** ở 1, 3 và
6 giờ. Policy A có **85,05%** dòng đủ hai tín hiệu, **75.480** dòng chỉ
phân loại được một tín hiệu và **2.874** dòng chưa phân loại được.
Tập giữ riêng chỉ dùng để kiểm tra bộ đã chọn. Kiểm kê nhãn lũ chưa đủ để
đánh giá recall, nên kết quả vẫn là đề xuất kỹ thuật cho replay.
[JSON kiểm tra 2025](season-held-out.json) · [CSV kiểm tra 2025](season-held-out-comparison.csv)

Các số liệu dùng để chọn phương án và dữ liệu đã khóa đều có bản lưu.
[JSON quyết định và snapshot](season-selection.json) ·
[JSON ngưỡng đã đóng băng](season-frozen-thresholds.json)

## Các phương án đã thử

| Phương án | Các nhóm tháng áp dụng |
| --- | --- |
| `pooled` | 6–9 |
| `split_june` | 6 và 7–9 |
| `split_september` | 6–8 và 9 |
| `split_both` | 6, 7–8 và 9 |

## Dữ liệu

- Tập tham chiếu gồm tháng 6–9 năm 2022 và 2023. Tập so sánh và chọn phương
  án là tháng 6–9 năm 2024. Tập giữ riêng là tháng 6–9 năm 2025.
- Mỗi năm chạy trên một chuỗi liên tục, có thêm bảy ngày khởi tạo SCS–CN.
  Cửa sổ tích lũy đi qua ranh tháng vẫn giữ các giờ trước ranh. Tháng áp dụng
  ngưỡng lấy theo giờ đích tại Sơn La.
- P99 dùng mưa 1, 3 và 6 giờ. Policy A dùng mưa dư và runoff bề mặt 3 giờ.
  Dữ liệu ghim theo phiên bản lưu vực, Curve Number và snapshot Weather.
  Chỉ so các hồ sơ nguồn ERA5-Land. Các cửa sổ cần dữ liệu GSMaP hoặc nguồn
  khác được tính vào phần chưa có ngưỡng ERA5 tương ứng.
- Thống kê dùng toàn bộ cửa sổ hợp lệ, gồm các giờ khô. P99 mưa áp dụng
  kiểm tra số đợt ở phần đuôi theo mã đợt SCS–CN nhận diện được trên
  cùng cửa sổ. Cửa sổ chưa xác định được mã đợt vẫn có thể đóng góp giá
  trị mưa nhưng không làm tăng số đợt độc lập.

## Tiêu chí thử nghiệm

Một ngưỡng cần tối thiểu 240 cửa sổ hợp lệ, 10 đợt mưa, 10 cửa sổ trong
phần đuôi thuộc ít nhất 3 đợt khác nhau và độ phủ tối thiểu 75% trên kỳ
tham chiếu. Phân vị âm, bằng 0 hoặc chưa đủ dữ liệu bị loại. Tính phân vị
bằng NumPy với nội suy tuyến tính. Kiểm tra ổn định giữa hai năm tham
chiếu bằng tỷ lệ giữa hai giá trị phân vị, với giới hạn hai lần.

Để đề xuất tách nhóm tháng, phép thử yêu cầu mỗi tháng mất tối đa
1 điểm phần trăm độ phủ đầy đủ so với bộ gộp, ít nhất 75% tổng số giờ
có thể phân loại đầy đủ bằng **cả hai** phương án để so sánh, và tỷ lệ
ngưỡng ổn định giảm tối đa 5 điểm phần trăm. Sau đó xét lợi ích trên
chính tập giờ chung.

- Với P99 mưa, tỷ lệ vượt ngưỡng theo tháng cần gần 1% hơn, cải thiện
  sai lệch tuyệt đối trung bình ít nhất 0,1 điểm phần trăm.
- Với Policy A, số giờ có cờ cần giảm ít nhất 0,5 điểm phần trăm. Đây là
  chỉ số tải theo dõi, chưa cho biết độ chính xác vì chưa đủ nhãn lũ
  theo basin và giờ.

Nếu nhiều cách tách đạt tiêu chí, chọn cách có lợi ích lớn hơn trên
2024, ưu tiên ít nhóm hơn khi bằng nhau. Khóa đề xuất trước khi xem
kết quả 2025. Ngưỡng P99 có thể chọn cách chia riêng cho từng cửa sổ.

## Chạy lại

```bash
season_data=dataset/lakehouse/staging/seasonal-threshold-study
season_report=docs/calibration/seasonal-threshold-study

.venv/bin/python -m tools.calibration.policy_a_signals --season-study \
  --output-dir "$season_data" 2022 2023 2024
.venv/bin/python -m tools.calibration.compare_seasons choose \
  --data-dir "$season_data" --output-dir "$season_report"

.venv/bin/python -m tools.calibration.policy_a_signals --season-study \
  --output-dir "$season_data" 2025
.venv/bin/python -m tools.calibration.compare_seasons held-out \
  --data-dir "$season_data" --output-dir "$season_report"
```

[Báo cáo Policy A trước khi mở rộng](../son-la-policy-a.md) ·
[Kiểm kê nhãn Silver](../son-la-policy-a-label-audit.json)
