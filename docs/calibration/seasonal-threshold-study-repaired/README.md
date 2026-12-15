# Ngưỡng mùa Sơn La sau sửa dữ liệu ERA5-Land

Phép thử ngoại tuyến tính lại ngưỡng P99 mưa 1, 3 và 6 giờ cùng
ngưỡng P95 mưa dư và runoff bề mặt 3 giờ của Policy A. Bộ gốc dùng
Weather snapshot `3136145827116157398` ngày 9/12/2026 lúc 08:47:21 UTC.
Bộ tính lại dùng snapshot `7078671543843506352` ngày 10/12/2026 lúc
07:05:57 UTC. Bản ghi so sánh lưu chuỗi snapshot giữa hai mốc, kết quả
kiểm tra từng năm và SHA-256 của báo cáo cùng đầu vào đã vật chất hóa.
Chuỗi này gồm các lần cập nhật Silver giữa nghiên cứu gốc và snapshot
`1806917826978458349` mà biên bản sửa dùng làm mốc trước sửa.
[Bản ghi so sánh](season-snapshot-comparison.json) ·
[Nghiên cứu gốc](../seasonal-threshold-study/README.md) ·
[Biên bản sửa Silver](../son-la-era5-trace-repair-receipt.json)

## Phạm vi

- 179 lưu vực HydroBASINS cấp 12, dùng basin snapshot `8428447966213941176`
  và Curve Number snapshot `6953583125825904357`.
- Tính ngưỡng từ tháng 6–9 năm 2022 và 2023. So sánh bốn cách chia mùa
  trên tháng 6–9 năm 2024 theo tiêu chí đã công bố. Sau khi khóa lựa chọn,
  áp dụng ngưỡng vào tháng 6–9 năm 2025 để kiểm tra tập giữ riêng.
- Tháng áp dụng ngưỡng xác định theo giờ đích tại Sơn La (`Asia/Ho_Chi_Minh`).
  Mỗi năm dùng chuỗi liên tục với bảy ngày khởi tạo SCS–CN. Bộ tính lại
  đặt rõ chế độ CN-II, tương ứng cách bộ gốc dùng CN-II khi đầu vào chỉ
  có mưa và runoff mà thiếu độ ẩm đất. Cả hai bộ dùng quy tắc khoảng khô
  tối đa 0,20 mm mỗi giờ và 0,80 mm trong sáu giờ.
- Cả hai lần tính lọc nguồn có `available_at` đến `2026-12-09T09:56:06Z`.
  Tại basin `4121027490`, cửa sổ 1 giờ kết thúc lúc
  `2022-06-25T12:00:00Z` được tính lại từ giá trị ERA5-Land
  `0,000001579606182235217` mm với độ phủ `1,0`. Bản ghi nguồn có
  `available_at = 2026-11-27T08:23:45Z`. Kết quả gốc thiếu số đo cho giờ này.

## Lựa chọn trên dữ liệu 2024

**Giữ một nhóm tháng 6–9 cho cả P99 mưa 1/3/6 giờ và Policy A 3 giờ.**
Bảng ghi tỷ lệ basin–giờ có thể đánh giá đầy đủ trên 2024. Với Policy A,
đánh giá đầy đủ cần cả số đo mưa dư và runoff cùng hai ngưỡng tương ứng.

| Chỉ số | Gộp 6–9 cũ | Gộp 6–9 tính lại | Tách tháng 6 | Tách tháng 9 | Tách tháng 6 và 9 |
| --- | ---: | ---: | ---: | ---: | ---: |
| P99 mưa 1 giờ | 99,29% | 99,29% | 75,04% | 99,29% | 75,04% |
| P99 mưa 3 giờ | 98,00% | 98,00% | 74,09% | 95,61% | 71,70% |
| P99 mưa 6 giờ | 96,16% | 96,16% | 72,60% | 83,46% | 54,73% |
| Policy A 3 giờ | 86,66% | 90,98% | 68,60% | 82,99% | 67,87% |

Với P99 mưa 1 giờ, tách tháng 9 giữ được độ phủ. Tỷ lệ cảnh báo trên tập
giờ chung của tháng 9 tăng từ 3,53% lên 4,86%, xa hơn mốc so sánh 1%.
Các phương án tách khác đều làm giảm độ phủ theo tháng hoặc thiếu số giờ
có thể đánh giá chung với bộ gộp.

Bộ gộp tính lại có ngưỡng P99 đủ điều kiện cho cả 179 basin ở mỗi cửa
sổ. Giá trị ngưỡng thay đổi ở cả 179 basin cho mỗi cửa sổ. P95 mưa dư
đạt điều kiện ở 178 basin, tăng từ 169 basin. Cả 179 ngưỡng P95 runoff
đều đạt điều kiện với giá trị như bộ gốc. Dữ liệu đã vật chất hóa cho
2024 khớp từng dòng giữa hai lần chạy. Việc tính lại ngưỡng làm số dòng
đủ hai tín hiệu của Policy A tăng từ 454.182 lên 476.826 trên tập 2024.

[Lựa chọn và nguồn dữ liệu](season-selection.json) ·
[So sánh 2024 theo tháng](season-calibration-comparison.csv) ·
[Chi tiết ngưỡng theo basin và nhóm tháng](season-thresholds-by-basin.csv)

## Tập giữ riêng 2025

Bộ ngưỡng đã khóa được áp dụng vào 524.112 dòng basin–giờ mỗi cửa sổ.
Dữ liệu đã vật chất hóa cho 2025 khớp từng dòng giữa hai lần chạy.

| Chỉ số | Đủ dữ liệu với ngưỡng cũ | Đủ dữ liệu với ngưỡng tính lại |
| --- | ---: | ---: |
| P99 mưa 1 giờ | 99,13% | 99,13% |
| P99 mưa 3 giờ | 97,70% | 97,70% |
| P99 mưa 6 giờ | 95,77% | 95,77% |
| Policy A 3 giờ | 85,05% | 89,19% |

Với Policy A, số dòng đủ hai tín hiệu tăng từ 445.758 lên 467.439.
Ở lần tính lại, 54.262 dòng chỉ đánh giá được một tín hiệu và 2.411
dòng thiếu cả hai. Tập giữ riêng dùng để đo độ phủ và tải theo dõi.
Dữ liệu hiện có chưa đủ nhãn lũ xác minh theo basin và giờ để đo recall.

[Ngưỡng đã khóa](season-frozen-thresholds.json) ·
[Kiểm tra 2025](season-held-out.json) ·
[So sánh 2025 theo tháng](season-held-out-comparison.csv)

## Chạy lại

```bash
season_snapshot=7078671543843506352
season_data=dataset/lakehouse/staging/seasonal-threshold-study-repaired
season_report=docs/calibration/seasonal-threshold-study-repaired

.venv/bin/python -m tools.calibration.policy_a_signals --season-study \
  --weather-snapshot "$season_snapshot" --output-dir "$season_data" 2022 2023 2024
.venv/bin/python -m tools.calibration.compare_seasons choose \
  --weather-snapshot "$season_snapshot" --data-dir "$season_data" --output-dir "$season_report"

.venv/bin/python -m tools.calibration.policy_a_signals --season-study \
  --weather-snapshot "$season_snapshot" --output-dir "$season_data" 2025
.venv/bin/python -m tools.calibration.compare_seasons held-out \
  --weather-snapshot "$season_snapshot" --data-dir "$season_data" --output-dir "$season_report"
```

## Công bố Gold

Run `seasonal_era5_after_repair_20261211` của `gold_basin_scs_cn_reference`
đã công bố snapshot `2019944930097873953` trong `gold.basin_scs_cn_reference`.
Trino xác nhận 537 dòng P99 mưa, 178 dòng P95 mưa dư và 179 dòng P95 runoff
bề mặt. Cả 894 dòng đều qua kiểm tra chất lượng. Một basin chưa có ngưỡng
mưa dư đủ điều kiện. Audit giữ `selection_end` ở cuối tháng 9/2024 để replay
không dùng quá khứ đã tham gia chọn cách chia mùa làm tập giữ riêng.

```text
reference_set_id = ref-set-4399aa2ab4c359aa0fc0adc61008faadcd6599c579b451210fd83de35482c147
```

## Kiểm tra replay

Run `seasonal_reference_replay_20250727T0200_exact_pin` tính lại giờ 02:00
ngày 27/07/2025 theo giờ Sơn La. Snapshot Assessment `2927064148987044077`
có 179 basin cho mỗi cửa sổ 1, 3 và 6 giờ. Cả ba cửa sổ đều tham chiếu P99
cho đủ 179 basin. Ở cửa sổ 3 giờ, Policy A tham chiếu ngưỡng mưa dư cho
171 basin và ngưỡng runoff bề mặt cho 179 basin. Có 8 dòng `PARTIAL`.
Policy A cho 74 basin ở mức `PRIORITY_REVIEW` và 16 basin ở mức `MONITOR`.
Kết quả mang trạng thái `experimental` và cần bằng chứng độc lập để xác
nhận lũ thực tế.
