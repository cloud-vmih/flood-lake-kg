# GFS SSRUN cho Gold Live

Gold Operational v3 ưu tiên `surface_runoff` của NOAA GFS. Với từng lưu vực
và cửa sổ 1, 3 hoặc 6 giờ, nó chọn cycle mới nhất có đủ từng giờ, đủ độ phủ
và khả dụng tại `as_of_time` trong snapshot Silver đã audit. Các giờ trong
một cửa sổ GFS dùng chung cycle, revision và lưới. Nếu cần, Gold thử cycle
cũ hơn rồi dùng chuỗi ERA5-Land cho cả cửa sổ. Historical Replay vẫn dùng
runoff ERA5-Land. Kết quả giữ thông tin nguồn, `model_run_time` và revision
theo từng giờ để kiểm lại lựa chọn.

Sự kiện GFS chỉ đưa các giờ đích có cửa sổ giao với giờ runoff thay đổi vào
planner, trong giới hạn lookback. Receipt dùng các giờ GFS đã được chọn cho
từng cửa sổ. Khi cycle mới đến nhưng chưa đủ bước hoặc kết quả chọn vẫn như
cũ, Gold có thể bỏ qua lần tính cho giờ đó.

## Kết quả kiểm tra tại stack cục bộ

Phép thử staging dùng giờ đích `2026-12-14T03:00:00Z` và cutoff
`2026-12-14T06:40:00Z`. Gold chọn cycle `2026-12-13T18:00:00Z` cho toàn bộ
179 lưu vực ở cả ba cửa sổ. Trong 537 dòng staging, 534 có đủ mưa, mưa dư và
runoff. Ba dòng còn lại thuộc cùng một lưu vực thiếu CN II. Chưa ghim ngưỡng
Live nên chưa phân loại Policy A. Lượt kiểm tra kết thúc ở staging, trước
khi công bố Gold hoặc Impact.

| Dữ liệu ghim | Giá trị |
| --- | --- |
| Silver Basin | `8428447966213941176` |
| Silver Curve Number | `6953583125825904357` |
| Silver Weather | `7201485120719589813` |
| Meta Source Objects | `4166602516026143597` |
| Build signature Gold | `990b41e71d52d46bb483b678b36e3609d844c7179f8bfb1e1e1e6e34cdd7558f` |

Kiểm kê cửa sổ 3 giờ ngày 14/12 có **1/24** giờ đủ mẫu cho 179 lưu vực khi
so giờ nhận Raw với hạn `giờ đích + 15 phút`. Mô phỏng theo thời gian index
NOAA và lịch tải cho **7/24** giờ, tương đương 1.253 mẫu lưu vực–giờ. Mô
phỏng đặt thời gian xử lý bằng 0 phút và chưa đo độ trễ công bố Silver.
**Cả hai lượt đều có 0 ứng viên P95**. Chúng xác nhận phép chọn cycle hoạt
động với một mẫu khô đã nạp. Bộ ngưỡng Live cần thêm mùa mưa và đợt giữ riêng.

## Chạy lại kiểm kê và hiệu chỉnh

Chạy từ thư mục gốc khi Trino đang hoạt động. Lệnh ví dụ tái tạo kết quả mô
phỏng. Để đối chiếu theo lần nhận Raw thực tế, bỏ `--source-objects-snapshot`.

```bash
.venv/bin/python -m tools.calibration.gfs_runoff_reference \
  --weather-snapshot 7201485120719589813 \
  --basin-snapshot 8428447966213941176 \
  --basin-version basin-0a49319fd6108824 \
  --source-objects-snapshot 4166602516026143597 \
  --inspect-utc-day 2026-12-14 \
  --output /tmp/gfs-runoff-inventory.json
```

Để hiệu chỉnh theo mùa, backfill GFS từ DAG hiện có và chạy Silver cho các
cycle đã tải. Ghim các snapshot mới. Thay `--inspect-utc-day` bằng
`--fit-year 2022 --fit-year 2023 --holdout-year 2025 --storms storms.csv`
hoặc các năm phù hợp với dữ liệu. Công cụ dùng tháng 6–9 theo giờ Việt Nam.
CSV bằng chứng có cột `event_id,start,end`, thời gian có múi giờ và `end`
loại trừ. Mỗi đợt dùng một ID. Với archive, đặt `--processing-minutes`
theo phép đo trên stack. Clock mô phỏng tách riêng khỏi dấu thời gian thực
trong lakehouse.

Báo cáo giữ snapshot, giai đoạn, hash của hồ sơ đợt mưa, độ phủ theo mùa và
số mẫu cơ sở. Ứng viên phải đạt ít nhất 240 mẫu hợp lệ, 10 đợt độc lập,
10 mẫu đuôi từ ít nhất 3 đợt và độ phủ 75% cho từng mùa fit. P95 dương giữa
các mùa phải nằm trong hệ số hai. Báo cáo đối chiếu độ phủ và số giờ vượt
ngưỡng trên mùa giữ riêng. Số lượt vượt ngưỡng ngoài hồ sơ quan trắc chỉ
dùng để đo tải cảnh báo. Bước công bố phiên bản tham chiếu operational
thực hiện sau khi đối chiếu kết quả với các đợt xác minh.

### Kiểm tra độ phủ mùa mưa 2022–2024

Lượt đo 16/12/2026 dùng 41 lô Parquet ngoại tuyến mỗi mùa, với 2.928 giờ
đích cho mỗi lưu vực. Độ phủ là tỷ lệ giờ đích có đủ ba giá trị runoff
liên tiếp từ cùng cycle trước hạn `giờ đích + 15 phút`. Thời điểm khả
dụng được tái dựng từ index NOAA và giả định thêm 5 phút xử lý.

| Mùa mưa | Vai trò | Độ phủ thấp nhất | Trung vị độ phủ | Basin đạt từ 75% |
| --- | --- | ---: | ---: | ---: |
| 2022 | Fit | 92,38% | 96,11% | 179/179 |
| 2023 | Fit | 91,73% | 95,87% | 179/179 |
| 2024 | Giữ riêng | 91,50% | 95,42% | 179/179 |

Hai mùa fit có 1.006.653 mẫu basin–giờ hợp lệ. Lượt chạy
`--coverage-only` xuất thống kê độ phủ và chưa duyệt ứng viên P95.
Để tái lập, dùng Parquet trong `dataset/qa/weather_calibration/offline_weather`
và các snapshot sau.

```bash
out=dataset/qa/weather_calibration/live-offline-20261216
mkdir -p "$out"
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.gfs_runoff_reference \
  --trino http://trino:8080 --offline-weather dataset/qa/weather_calibration/offline_weather \
  --weather-snapshot 5224125223518941405 --basin-snapshot 8428447966213941176 \
  --basin-version basin-0a49319fd6108824 --source-objects-snapshot 3574882912225745593 \
  --processing-minutes 5 --fit-year 2022 --fit-year 2023 --holdout-year 2024 \
  --coverage-only --output "$out/gfs-runoff-coverage-2022-2024.json"
```

Chạy lại planner và Spark ở staging bằng
[live_shadow.py](../../tools/calibration/live_shadow.py).

```bash
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.live_shadow \
  --target 2026-12-14T03:00:00Z --as-of 2026-12-14T06:40:00Z \
  --weather-snapshot-id 7201485120719589813
```
