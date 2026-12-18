# Hiệu chỉnh thử ngưỡng Live mùa mưa Sơn La

Phạm vi gồm 179 lưu vực HydroBASINS cấp 12 và tháng 6–9 theo giờ Việt Nam.
Mùa 2022 và 2023 dùng để fit. Mùa 2024 được giữ riêng để đo độ phủ và số lần
vượt ngưỡng sau khi đã chọn phân vị. Dữ liệu đầu vào gồm 66 lô PDIR‑Now và
123 lô GFS đã đối chiếu checksum.

| Thành phần | Tín hiệu | Phân vị |
| --- | --- | ---: |
| Tham chiếu mưa | Tổng mưa PDIR‑Now trong 1, 3 và 6 giờ | P99 |
| Policy A | Mưa dư SCS–CN 3 giờ từ PDIR‑Now, dùng CN II cố định | P95 |
| Policy A | Runoff bề mặt GFS SSRUN 3 giờ từ cùng một cycle | P95 |

Mưa dư dùng kernel Gold, bắt đầu tính khi có 6 giờ mưa bằng 0 liên tiếp.
Chỉ giữ mưa dư khi bằng chứng khởi tạo nằm trong đoạn đọc lùi 48 giờ của Gold
Operational. Các đợt mưa dùng để đếm số mẫu độc lập được tách theo quy tắc
khô này ở từng lưu vực. Chúng mô tả chuỗi mưa vệ tinh. Nhãn lũ xác minh
cần thêm loại sự kiện, vị trí lưu vực và khoảng giờ.

Ứng viên cần ít nhất 240 mẫu, 10 đợt mưa và 10 mẫu đuôi từ ít nhất 3 đợt.
Mỗi mùa fit cần đến 75% số giờ hợp lệ. Phân vị cần dương và phân vị cao nhất
giữa các mùa fit được giới hạn ở hai lần phân vị thấp nhất. Các giờ 2024
chỉ dùng để tính số lượt vượt, tải gắn cờ và độ phủ kiểm chứng.

Với GFS, giả lập khả dụng từ index NOAA, lịch lấy dữ liệu và 5 phút xử lý.
Gold chỉ chọn ba giờ thuộc cùng cycle có dữ liệu trước hạn 15 phút
sau giờ đích. Với PDIR, archive lịch sử cung cấp giờ hiệu lực. Giờ tải lại
được giữ làm provenance, còn độ trễ phát hành trong quá khứ chưa xác định.

Ứng viên có trạng thái `experimental`. Phạm vi ứng dụng thử là hồ sơ mưa
thuần PDIR‑Now, runoff GFS và CN II cố định trong mùa mưa. Phiên bản cho
GSMaP NOW, hồ sơ trộn nguồn, CN theo độ ẩm và các tháng ngoài mùa cần mẫu
riêng. Hồ sơ lũ dùng cho kiểm chứng được theo dõi trong
[bảng rà soát 2022–2024](son-la-live-event-review-2022-2024.md).

### Bộ ngưỡng theo nguồn mưa khi chạy Live

Gold Operational ưu tiên GSMaP NOW và có thể dùng PDIR‑Now cho từng giờ
thiếu GSMaP NOW. Ngưỡng P99 phải khớp nguồn của tất cả các giờ trong cửa sổ.
Ngưỡng P95 mưa dư cần khớp cả nguồn trong chuỗi khởi tạo SCS–CN. Vì vậy,
một cửa sổ 3 giờ dùng GSMaP NOW nhưng trạng thái mưa dư được khởi tạo bằng
PDIR‑Now vẫn là hồ sơ trộn nguồn. Khi chưa có ngưỡng khớp, lưu giá trị gốc
và đánh dấu thiếu tham chiếu. Ngưỡng P95 runoff GFS thử nghiệm giữ nguyên
điều kiện chọn cycle, độ phủ và phiên bản lưới. Cần kiểm chứng lại cách
hai tín hiệu phối hợp nếu đổi nguồn mưa.

Kiểm kê ngày 16/12/2026 cho thấy Bronze có 234 cửa sổ GSMaP NOW từ
08:00 ngày 10/12 đến 23:30 ngày 16/12, giờ Việt Nam. Silver có cùng
234 cửa sổ trên 179 basin, trong đó 117 cửa sổ kết thúc tròn giờ.
Gold hiện dùng cửa sổ mưa 1 giờ kết thúc tròn giờ cho phương pháp này.
Trên 60 giờ có thể ghép trực tiếp hai nguồn ở cùng basin và thời điểm,
chỉ 15 trong 10.740 cặp basin–giờ có mưa dương ở ít nhất một nguồn.
Mẫu tháng 12 này dùng để kiểm tra khả năng ghép hai nguồn. Bộ ngưỡng
mùa mưa GSMaP NOW cần dữ liệu mùa mưa của chính sản phẩm Gauge NOW
và các đợt giữ riêng để kiểm chứng.

Các truy vấn kiểm kê tương ứng là `20261216_164456_01657_r4tda` (Bronze),
`20261216_164400_01640_r4tda` (Silver) và
`20261216_164449_01655_r4tda` (ghép với PDIR‑Now, snapshot Silver
`6603421401593670993`). File `gsmap-now-pdir-overlap.json` trong thư
mục kết quả giữ SQL ghép cặp.

## Kết quả

Bộ ngưỡng `live-rainy-experimental-0ba936173a641cb5` dùng ngưỡng riêng
cho từng basin. Trung vị trong bảng tóm tắt mức ngưỡng trên các basin
có ứng viên.

| Tín hiệu | Số basin có ứng viên | Trung vị ngưỡng |
| --- | ---: | ---: |
| P99 mưa PDIR 1 giờ | 179/179 | 8,28 mm |
| P99 mưa PDIR 3 giờ | 179/179 | 21,58 mm |
| P99 mưa PDIR 6 giờ | 179/179 | 36,83 mm |
| P95 mưa dư CN II 3 giờ | 113/179 | 0,67 mm |
| P95 runoff GFS 3 giờ | 177/179 | 0,29 mm |

Trong 66 basin chưa có ứng viên P95 mưa dư, 65 basin có phân vị giữa
hai mùa fit chênh quá giới hạn ổn định và một basin thiếu CN II hợp lệ.
Hai basin thiếu ngưỡng runoff cũng vướng điều kiện ổn định.
Trong 113 ứng viên mưa dư, một basin có độ phủ tín hiệu dưới 75% ở mùa
giữ riêng.

Mùa giữ riêng 2024 gồm 524.112 basin–giờ. Có 269.441 basin–giờ đủ hai
tín hiệu để áp dụng cả hai ngưỡng Policy A (51,4%), 239.524 giờ chỉ áp
dụng được một ngưỡng và 15.147 giờ thiếu ngưỡng hoặc tín hiệu hợp lệ.
Có 47.980 lượt `MONITOR` và 2.886 lượt `PRIORITY_REVIEW` trong phép
thử. Các lượt này đo tải gắn cờ. Chưa có nhãn lũ theo basin–giờ để
tính khả năng phát hiện, báo sai hoặc thời gian báo trước. Bộ ngưỡng
chưa được công bố vào Gold.

## So sánh quy tắc khô 6 giờ và 5 giờ

Lượt thử 5 giờ dùng lại cùng lô PDIR/GFS, phiên bản lưu vực, CN II,
quy tắc đọc lùi 48 giờ và mùa fit 2022–2023. P95 mưa dư được fit lại
riêng. Các ngưỡng P99 mưa PDIR và P95 runoff GFS giữ nguyên giá trị.
Phiên bản mới là `live-rainy-experimental-7b350c3a419b67b8`.

| Chỉ số | 6 giờ | 5 giờ |
| --- | ---: | ---: |
| Basin có ứng viên P95 mưa dư sau fit | 113/179 | 107/179 |
| Mưa dư hợp lệ trong mùa giữ riêng 2024 | 443.629 | 473.616 |
| Basin–giờ đủ hai tín hiệu được áp ngưỡng trong 2024 | 269.441 | 270.595 |
| Lượt `PRIORITY_REVIEW` trong 2024 | 2.886 | 3.054 |

Có 97 basin đạt điều kiện ngưỡng ở cả hai quy tắc, 16 chỉ đạt với 6 giờ
và 10 chỉ đạt với 5 giờ. Số basin vướng kiểm tra ổn định giữa hai mùa fit
tăng từ 65 lên 71. Trong 230.887 basin–giờ năm 2024 mà cả hai quy tắc đều
đủ tín hiệu và ngưỡng, 2.329 giờ đạt ưu tiên ở cả hai, 215 giờ chỉ đạt
với 6 giờ và 54 giờ chỉ đạt với 5 giờ. Tổng số lượt ưu tiên tăng ở bản
5 giờ có cả ảnh hưởng của việc đánh giá thêm các giờ trước đó chưa đủ
điều kiện.

Đợt 26–28/07/2025 đã được dùng để khảo sát giả thuyết 5 giờ. Khi áp ngưỡng
fit lại, lưu vực ứng viên `4121027490` chuyển sang `MONITOR` tại
20:00, 21:00, 22:00 ngày 26/07 và 02:00 ngày 27/07. Mưa dư vượt P95 mới
0,594 mm nhưng runoff vẫn dưới 0,233 mm. Các mốc này là minh họa trên
ca phát triển. Mùa 2024 cung cấp phép so độ phủ và tải gắn cờ chưa có
nhãn lũ kiểm chứng ở cấp basin–giờ. Cả hai bộ vẫn ở trạng thái thử nghiệm.
[Đối chiếu sự kiện](son-la-live-event-review-2025-07-26-28.md)

Để lặp lại, tạo tín hiệu PDIR với `--dry-gap-hours 5` và ghi đầu ra vào
thư mục riêng. Chạy lại `fit_live_reference` trên cùng Parquet GFS, sau
đó dùng lệnh so sánh trên đúng các giờ của mùa giữ riêng.

```bash
base=dataset/qa/weather_calibration/live-reference-20261216
out=dataset/qa/weather_calibration/live-reference-20261216-5h
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.compare_live_reference \
  --baseline "$base/experimental-reference.json" \
  --candidate "$out/experimental-reference.json" \
  --gfs "$base/gfs-current-3h.parquet" --output "$out/holdout-comparison.json"
```

## Chạy lại

Từ thư mục repo, chạy các lệnh sau với stack hiện có. Mỗi lệnh ghim snapshot
và kiểm lô Parquet trước khi tạo dữ liệu hiệu chỉnh. Có thể chạy hai lệnh đầu
tuần tự để giảm RAM.

```bash
out=dataset/qa/weather_calibration/live-reference-20261216
archive=dataset/qa/weather_calibration/offline_weather

docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.gfs_runoff_reference \
  --trino http://trino:8080 --offline-weather "$archive" \
  --weather-snapshot 5224125223518941405 --basin-snapshot 8428447966213941176 \
  --basin-version basin-0a49319fd6108824 --source-objects-snapshot 3574882912225745593 \
  --processing-minutes 5 --fit-year 2022 --fit-year 2023 --holdout-year 2024 \
  --coverage-only --output "$out/gfs-coverage.json" --window-output "$out/gfs-current-3h.parquet"

docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.live_pdir_signals \
  --trino http://trino:8080 --offline-weather "$archive" \
  --basin-version basin-0a49319fd6108824 \
  --cn-build-version 7c9f4f15a05f8d8981cc5b4f32f72b1381b13cc951f90223b487d391b59e66ba \
  --year 2022 --year 2023 --year 2024 --output "$out/pdir-signals.parquet"

PYTHONPATH=src:. .venv/bin/python -m tools.calibration.fit_live_reference \
  --pdir "$out/pdir-signals.parquet" --gfs "$out/gfs-current-3h.parquet" \
  --gfs-report "$out/gfs-coverage.json" --fit-year 2022 --fit-year 2023 \
  --holdout-year 2024 --output "$out/experimental-reference.json"
```

File `experimental-reference.json` lưu ngưỡng từng basin, số mẫu,
độ phủ từng năm, kiểm tra ổn định và số giờ vượt trong năm giữ riêng.
Checksum đầu vào cho phép đối chiếu bộ ngưỡng với đúng hai bảng Parquet.

## So sánh các tín hiệu trên cùng mùa giữ riêng

Với bộ 5 giờ, mùa 2024 có 524.112 basin–giờ. Bảng dưới giữ mẫu số
của từng cách. Cột cuối chỉ dùng 270.595 basin–giờ có dữ liệu và ngưỡng
chung để cả ba tín hiệu cùng có thể đánh giá.

| Cách gắn cờ | Basin–giờ đánh giá được | Lượt gắn cờ | Lượt trên phần dữ liệu chung |
| --- | ---: | ---: | ---: |
| Mưa vượt P99 ở ít nhất một cửa sổ 1, 3 hoặc 6 giờ | 524.112 | 10.377 | 5.129 |
| Mưa dư 3 giờ vượt P95 | 285.118 | 19.235 | 18.171 |
| Policy A đạt Theo dõi hoặc Ưu tiên rà soát | 509.348 | 50.915 | 31.816 |
| Policy A đạt Ưu tiên rà soát | 270.595 | 3.054 | 3.054 |

Đây là phép so tải gắn cờ trên mùa chưa có nhãn lũ xác nhận cho
từng basin–giờ. Hai cách có thể dùng chung một tín hiệu và phát cờ
cho cùng thời điểm. Chạy lại với bộ tham chiếu 6 giờ hoặc 5 giờ.

```bash
base=dataset/qa/weather_calibration/live-reference-20261216
out=dataset/qa/weather_calibration/live-reference-20261216-5h
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.compare_live_signals \
  --reference "$out/experimental-reference.json" \
  --gfs "$base/gfs-current-3h.parquet" --output "$out/signal-workload.json"
```

## Phép thử bỏ runoff GFS khỏi điều kiện ưu tiên

Giữ nguyên bộ 5 giờ fit trên mùa 2022–2023. So Policy A với ứng viên
gắn `PRIORITY_REVIEW` khi ít nhất một tổng mưa PDIR‑Now 1/3/6 giờ
vượt P99 và mưa dư SCS–CN 3 giờ vượt P95. Với ứng viên, `MONITOR`
ứng với một trong hai điều kiện vượt. Hai tín hiệu cùng xuất phát
từ mưa PDIR‑Now. Đây là phép so offline và chưa công bố policy mới.

| Điều kiện ưu tiên | Basin–giờ đủ ngưỡng và tín hiệu của policy | Lượt ưu tiên toàn mẫu | Lượt ưu tiên trên 270.595 basin–giờ chung |
| --- | ---: | ---: | ---: |
| Mưa dư P95 và runoff GFS P95 | 270.595 | 3.054 | 3.054 |
| Mưa P99 và mưa dư P95 | 285.118 | 4.276 | 4.055 |

Hai policy cùng gắn ưu tiên ở 239 basin–giờ trên phần dữ liệu chung.
Mùa 2024 chưa có nhãn lũ theo basin–giờ để đánh giá phát hiện hay báo
sai. Kết quả phản ánh số cờ và mức thay đổi tập giờ được gắn cờ.
Với basin ứng viên `4121027490` ở ca 26–27/07/2025, mưa dư vượt P95
nhưng cả ba cửa sổ mưa dưới P99 tại 20:00–22:00 ngày 26/07 và
02:00–04:00 ngày 27/07. Ứng viên vẫn cho `MONITOR` ở sáu mốc.

Để lặp lại, lấy bảng đã ghép PDIR/GFS từ quy trình
`tools.calibration.compare_live_signals` và áp biểu thức sau lên
`scores` của `apply_reference`. Dùng cùng biểu thức trên
`event-review-dry-gap-5h.csv` để đối chiếu ca tháng 7/2025.

```python
import pandas as pd

rain = scores[[f"rain_{hours}h_mm_exceeds" for hours in (1, 3, 6)]]
excess = scores["excess_3h_mm_exceeds"]
combined_eligible = rain.notna().any(axis=1) & excess.notna()
common = combined_eligible & scores["policy_data_status"].eq("OK")
candidate_priority = rain.fillna(False).any(axis=1) & excess.fillna(False)
baseline_priority = scores["priority_level"].eq("PRIORITY_REVIEW")
print(pd.DataFrame({"baseline": baseline_priority, "candidate": candidate_priority})[common].sum())
```

## Thử thêm tín hiệu mưa thượng nguồn

Dùng graph đã ghim của `silver.dim_basin`, duyệt từ basin thượng nguồn
theo `next_down_id`. Thử hai mức phạm vi gồm basin đổ trực tiếp và
tất cả basin có đường đi tới basin đích trong graph Sơn La. Tín hiệu
thượng nguồn bật khi ít nhất một basin trong phạm vi vượt P99 mưa
1/3/6 giờ tại mốc đích hoặc ba giờ trước đó. Đề xuất ưu tiên rà soát khi
**mưa dư tại chỗ vượt P95** và **P99 mưa bị vượt tại chỗ hoặc ở thượng nguồn**.
Khoảng nhìn lùi ba giờ là giả định thử nghiệm; phép tính chưa diễn toán
dòng chảy theo đoạn sông và không gán giờ nước tới cửa ra.

| Phạm vi dùng để tìm tín hiệu mưa vượt P99 | Lượt ưu tiên mùa giữ riêng 2024 | Mốc ưu tiên trong ca 26–27/07/2025 ở basin `4121027490` |
| --- | ---: | --- |
| Tại chỗ | 4.276 | Chưa lên ưu tiên ở các mốc 20:00–04:00 |
| Tại chỗ hoặc thượng nguồn trực tiếp | 5.727 | 21:00 ngày 26/07 đến 00:00 ngày 27/07 |
| Tại chỗ hoặc tất cả thượng nguồn trong graph Sơn La | 6.627 | 21:00 ngày 26/07 đến 04:00 ngày 27/07 |

Basin trực tiếp `4121025390` vượt P99 lúc 21:00. Các basin ở xa hơn
bổ sung tín hiệu cho các mốc muộn. Cả ba phương án được đo trên cùng
524.112 basin–giờ. Con số chỉ cho thấy thay đổi tải gắn cờ trên năm
giữ riêng chưa có nhãn lũ basin–giờ. Các kết quả ở ca 2025 được tính
hồi cứu theo giờ hiệu lực của PDIR. Mốc phát hành thực tế của PDIR
chưa được truy hồi, nên chưa kết luận thời gian báo trước.

Để thử kết hợp thượng nguồn vào quyết định Live, cần thử các khoảng
truyền phù hợp hơn, xét diện tích đóng góp và độ phủ thượng nguồn,
đối chiếu từng trận giữ riêng. Quy tắc đơn giản trên đang ở bước
offline. Khung thử nghiệm Live hiển thị phép so hai policy tại chỗ.

```bash
out=dataset/qa/weather_calibration/live-reference-20261216-5h
event=dataset/qa/weather_calibration/live-event-20250726
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.compare_upstream_live_signals \
  --reference "$out/experimental-reference.json" \
  --topology "$event/basin-topology.json" \
  --event "$event/event-review-dry-gap-5h.csv" --focus-basin 4121027490 \
  --output "$out/upstream-signal-screening.json"
```

## Hiển thị thử nghiệm trên dashboard Live

Đặt `DASHBOARD_LIVE_TRIAL_ENABLED=true` trong `.env`. Sau khi dashboard
chạy, chọn một basin Sơn La ở chế độ **Trực tiếp** để xem khung
**Thử nghiệm ngưỡng Live**. Khung hiển thị lượng mưa 1/3/6 giờ, mưa dư
3 giờ, runoff 3 giờ và hai kết quả thử nghiệm **Mưa PDIR‑Now + mưa dư**
và **Policy A · Mưa dư + runoff GFS**.
Mưa GSMaP NOW tiếp tục hiển thị ở phần thời tiết theo nguồn. Khung thử
nghiệm đọc Silver theo giờ đích và hạn khả dụng 15 phút, với CN II đã
ghim, mỗi tín hiệu được so theo đúng phiên bản lưới của bộ ngưỡng.
Giới hạn là tháng 6–9 theo giờ Việt Nam và phạm vi 179 basin.

Khung thử nghiệm dùng bản xuất gọn
`config/pipelines/gold/live_pdir_gfs_trial.json`, chỉ đọc và tách
khỏi release Gold phục vụ Impact. Dựng lại file từ bộ 5 giờ đã fit.

```bash
out=dataset/qa/weather_calibration/live-reference-20261216-5h
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.export_live_trial \
  --reference "$out/experimental-reference.json" \
  --output config/pipelines/gold/live_pdir_gfs_trial.json
docker compose --profile query build dashboard-api dashboard-web
```

Khi FTP JAXA khả dụng, thử một ngày mẫu từ đúng archive Gauge NOW trước
khi tải theo mùa. JAXA ghi archive nhị phân ở
`/now/half_hour_G/YYYY/MM/DD/` và lưu theo phiên bản thuật toán tại
thời điểm công bố. Ghi phiên bản trong từng kỳ và giữ GSMaP Standard
cùng Gauge NOW thành hai tập riêng khi hiệu chỉnh.
[Định dạng archive Gauge NOW](https://sharaku.eorc.jaxa.jp/GSMaP/document/new/DataFormatDescription_NOW.pdf#page=7) ·
[Trạng thái dịch vụ JAXA](https://earth.jaxa.jp/service-status/en.html)
