# Kiểm tra nguồn đầu vào cho đánh giá lũ live

Gold Operational v3 đã kiểm tra với runoff GFS trong Silver. Kết quả cập
nhật, cách chọn cycle và quy trình hiệu chỉnh P95 nằm trong
[GFS SSRUN cho Gold Live](gfs-runoff-live.md).

Live cần cùng nhóm kết quả với replay. P99 mưa dùng cho cửa sổ 1, 3 và 6 giờ.
Policy A dùng P95 mưa dư SCS–CN và P95 runoff bề mặt ở cửa sổ CURRENT 3 giờ.
Bản replay đã kiểm tra dùng CN II. Q33/Q67 cần thêm khi live chọn CN theo độ ẩm.

## Chuẩn bị dữ liệu hiệu chỉnh ngoại tuyến

Job `tools.calibration.offline_weather` ghim snapshot thời tiết Silver khi
tạo thư mục chiến dịch. Với mỗi lô, job lấy lại cửa sổ đã có đủ dòng cho
tập basin hiện hành. Các cửa sổ còn thiếu được tải, cắt theo AOI và tổng
hợp với trọng số lưới đang dùng. GFS giữ từng cycle và quy đổi tích lũy về
cửa sổ 1 giờ. PDIR‑Now giữ lượng mưa của từng giờ. Job ghi Parquet và
biên nhận JSON vào thư mục cục bộ.

```bash
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -u -m tools.calibration.offline_weather --year 2024 --max-batches 1
```

Bỏ `--max-batches` để chạy hết các lô. Mặc định chọn mùa mưa 2022–2023.
Thêm `--year 2024` cùng các năm cần chạy để mở rộng phạm vi. Tùy chọn
`--source` và `--batch-start` cho phép thử riêng một lô.

Đầu ra mặc định nằm trong `dataset/qa/weather_calibration/offline_weather/`.
Chạy lại với cùng thư mục để bỏ qua lô đã đủ và chỉ bổ sung giờ/cycle còn
thiếu. Mỗi biên nhận giữ phiên bản basin, trọng số, AOI, số dòng hợp lệ
và checksum. Dữ liệu Bronze và Silver đang dùng cho dashboard vẫn đi theo
các pipeline hiện tại.

### Tiếp tục backfill cả ba mùa 2022–2024

Chạy từ thư mục gốc sau khi bật Airflow, Trino và dịch vụ lưu trữ. Hai tiến trình chạy nền độc lập bên trong `airflow-scheduler`. Lệnh có thể dùng lại sau khi bật lại container. Nếu tiến trình nguồn đó đang giữ khóa, lần gọi thứ hai sẽ thoát.

```bash
for source in gfs_surface pdir_now; do
  docker compose exec -d -w /opt/flashflood airflow-scheduler sh -c '
    exec python -u -m tools.calibration.offline_weather --source "$1" \
      --year 2022 --year 2023 --year 2024 \
      >> "dataset/qa/weather_calibration/offline_weather/$1.log" 2>&1
  ' sh "$source"
done
tail -f dataset/qa/weather_calibration/offline_weather/{gfs_surface,pdir_now}.log
```

Khi chạy cùng streaming và các DAG Weather, có thể để backfill PDIR trong
container riêng để tách giới hạn bộ nhớ khỏi scheduler. Dùng cùng thư mục
đầu ra và giữ một tiến trình cho mỗi nguồn:

```bash
docker compose run --rm -d --no-deps --name flood-pdir-offline-backfill \
  -w /opt/flashflood --entrypoint sh airflow-scheduler -ec '
    exec python -u -m tools.calibration.offline_weather --source pdir_now \
      --year 2022 --year 2023 --year 2024 --fetch-workers 6 \
      >> dataset/qa/weather_calibration/offline_weather/pdir_now.log 2>&1
  '
```

Mỗi lô dùng chung một HTTP client. Mặc định PDIR-Now có 6 luồng tải, GFS có 3. Có thể đặt `--fetch-workers` từ 1 đến 6 cho từng tiến trình. Nếu `http429` hoặc `retries` tăng liên tục, giảm số luồng ở lần chạy tới. Bộ đếm trong log tính theo lô. `elapsed_s` là thời gian thực từ lúc bắt đầu tải, `aggregate_checkpoint_s` là phần thời gian xử lý tại máy, có thể trùng với lúc các luồng khác đang tải.

File tải xong trước được xử lý trước. Job lưu tạm một phần Parquet cho mỗi giờ PDIR-Now hoặc mỗi cycle GFS đã tổng hợp đủ, kể cả khi một số giá trị bị null do độ phủ. Các phần nằm tại `<nguồn>/<năm>/.parts/<lô>/`. Khi chạy tiếp, job kiểm tra SHA-256 và chỉ tái sử dụng phần khớp yêu cầu tải và cấu hình đã ghim. `restored` là số phần được dùng lại. File còn tải dở hoặc chưa có checkpoint hợp lệ sẽ phải tải lại.

Job sắp kết quả theo thời gian và mã lưu vực trước khi ghi Parquet và biên nhận JSON của lô. Chỉ lô `complete` đã đối chiếu checksum mới được dùng để hiệu chỉnh. Các phần tạm được dọn sau khi lô đã lưu đầy đủ. Cơ chế này chỉ dùng cho job ngoại tuyến, không thay đổi số luồng của DAG ingest.

Một cửa sổ GFS thiếu sẽ làm job tải lại cycle tương ứng để lấy được giá trị
tích lũy của các lead trước đó. Mỗi nguồn có khóa riêng theo thư mục chiến
dịch, nên hai lệnh `--source gfs_surface` và `--source pdir_now` có thể
cùng chạy với một snapshot Silver đã ghim.

Lượt thử trên mùa mưa 2024 ngày 15/12/2026 xuất đủ 144 cửa sổ cho mỗi
nguồn, tương ứng 25.776 dòng mỗi lô. GFS lấy lại 48 cửa sổ từ Silver
và tải 8 cycle trong 113 giây. PDIR‑Now lấy lại 24 cửa sổ và tải 120
file trong 385 giây. So với Silver trên một cycle GFS và một giờ
PDIR‑Now lấy trực tiếp từ nguồn, sai khác giá trị dưới `1e-6 mm`
và trạng thái null khớp trên toàn bộ 179 basin. Mẫu chạy công cụ runoff
GFS qua Parquet tạo được 4.211 mẫu theo cửa sổ 3 giờ trong ngày thử,
chưa dùng để chốt bộ ngưỡng.

Để thử ngưỡng GFS trên các file đã chuẩn bị, dùng
`tools.calibration.gfs_runoff_reference --offline-weather <thư-mục>` cùng
các tham số snapshot, mùa hiệu chỉnh và mùa giữ riêng. `--weather-snapshot`
lấy từ `campaign.json`. `--source-objects-snapshot` bổ sung thời điểm
khả dụng từ metadata archive cho các cycle đã lấy lại từ Silver. Cycle tải
trực tiếp có bằng chứng từ header của các file chỉ mục NOAA. Thời điểm tải
lịch sử hiện tại vẫn được lưu riêng. PDIR‑Now là dữ liệu hồi cứu theo giờ
hiệu lực và giờ tải, không suy đoán giờ có dữ liệu trong quá khứ.

### Đo độ phủ trước khi chốt ngưỡng Live

`tools.calibration.pdir_rain_coverage` đếm theo từng basin và lưới PDIR.
Một cửa sổ chỉ được tính khi có đủ các giờ liên tiếp cùng lưới, mỗi giờ
có lượng mưa hợp lệ và đạt độ phủ diện tích yêu cầu của Gold. JSON lưu
số giờ hợp lệ, độ phủ và P99 thăm dò riêng cho các cửa sổ 1, 3 và 6 giờ
trong từng mùa. Cột `role` phân biệt các mùa fit và mùa giữ riêng. P99
trong báo cáo là thống kê theo giờ hiệu lực của archive.

```bash
out=dataset/qa/weather_calibration/live-offline-20261216
mkdir -p "$out"
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.pdir_rain_coverage \
  --trino http://trino:8080 --offline-weather dataset/qa/weather_calibration/offline_weather \
  --weather-snapshot 5224125223518941405 --basin-snapshot 8428447966213941176 \
  --basin-version basin-0a49319fd6108824 --fit-year 2022 --fit-year 2023 --holdout-year 2024 \
  --output "$out/pdir-rain-coverage-2022-2024.json"
```

Với GFS, dùng `tools.calibration.gfs_runoff_reference --coverage-only` để
đo độ phủ cùng cách chia năm. Công cụ chọn từng cửa sổ 3 giờ từ một
cycle GFS có đủ lead và khả dụng trước hạn của Gold. Sau khi bổ sung
hồ sơ đợt mưa độc lập, dùng `--storms` để đánh giá ứng viên P95. Hai
báo cáo độ phủ lưu dấu vết snapshot và checksum các lô Parquet đã đọc.

Phép đo ngày 16/12/2026 dùng 179 lưu vực HydroBASINS L12. PDIR có độ phủ
cửa sổ 3 giờ là 99,90% trong mùa mưa 2022 và 100% trong mùa mưa 2023.
Sau khi hoàn tất cả 22 lô mùa giữ riêng 2024, độ phủ cửa sổ 1, 3 và 6 giờ
đạt 100% trên cả 179 lưu vực. Xem
[lượt hiệu chỉnh ngưỡng Live](son-la-live-rainy-reference-20261216.md)
để theo dõi mưa dư, runoff và các ngưỡng ứng viên. Truy vấn Silver trên
cùng giai đoạn chưa tìm thấy sự kiện hiện hành có thời điểm bắt đầu
trong ba mùa mưa này. Báo cáo độ phủ chưa xác nhận khả năng phát hiện lũ.
Các nguồn đối chiếu để bổ sung nhãn được lưu trong
[hồ sơ rà soát sự kiện 2022–2024](son-la-live-event-review-2022-2024.md).

## Backfill tập hiệu chỉnh GFS và PDIR-Now

Chạy [job backfill trực tiếp](../../tools/calibration/direct_weather_backfill.py)
trong container đã có kết nối MinIO, Polaris, Trino và Spark. Lệnh xử lý
cả hai nguồn cho tháng 6–9 của năm 2022 và 2023 theo giờ Sơn La, gồm
7 ngày mưa PDIR-Now trước mùa để tính trạng thái trước mưa và các cycle GFS
sát ranh mùa. Nếu cần chạy một nguồn, thêm `--source gfs_surface` hoặc
`--source pdir_now`. Dùng `--max-batches 1` để thử một lô trên mỗi nguồn.

```bash
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -u -m tools.calibration.direct_weather_backfill
```

Job gọi trực tiếp các service Raw và Bronze, rồi gửi Silver vào Spark Gateway
và ghi audit. Các lô dùng chung một tiến trình ghi. Trước khi tải, job đối chiếu
Raw và kiểm số cửa sổ đã có trong Bronze và Silver. Sau mỗi lô, checkpoint
`dataset/qa/weather_calibration/direct_rainy_fit.json` lưu số cửa sổ và số
giá trị đo được. Chạy lại cùng lệnh để bỏ qua lô đã đủ và thử lại lô còn thiếu.
Lô được đánh dấu đủ khi Bronze có cửa sổ và Silver có dòng cho toàn bộ tập
basin hiện hành. Điều kiện chọn mẫu hiệu chỉnh, như giá trị hợp lệ và độ phủ
tối thiểu, tiếp tục được kiểm ở bước hiệu chỉnh offline.

## Phép thử Live ngày 14/12/2026

Chọn giờ đích **10:00 Việt Nam** (`03:00Z`) với cutoff **12:10 Việt Nam**
(`05:10Z`). Snapshot Weather `690719010064792465` đã được Silver audit lúc
`05:06:46.813Z`. Assessment ghim thêm snapshot Basin `8428447966213941176`
và Curve Number `6953583125825904357`. Khoảng đọc lùi bắt đầu tại
`2026-12-12T03:00:00Z`.

Spark kiểm đủ 179 basin và chọn 8.592 giá trị GSMaP NOW trong 48 giờ đọc lùi.
Kết quả staging có 537 dòng. Mỗi cửa sổ có cùng độ phủ như sau.

| Cửa sổ | Mưa | Mưa dư SCS–CN | Surface runoff | P99 mưa | Trạng thái |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 giờ | 179/179 | 178/179 | 0/179 | 0/179 | 179 `PARTIAL` |
| 3 giờ | 179/179 | 178/179 | 0/179 | 0/179 | 179 `PARTIAL` |
| 6 giờ | 179/179 | 178/179 | 0/179 | 0/179 | 179 `PARTIAL` |

Basin `4121027110` thiếu CN II. Trên cùng giờ đích, toàn bộ số liệu mưa đến từ
GSMaP NOW và đều có giá trị 0 mm trong các cửa sổ đã chọn. Đây là một lượt
kiểm tra trên mẫu khô. Surface runoff ERA5-Land trong Silver dừng tại
`2026-11-30T23:00:00Z`. Bronze có 144 cửa sổ runoff sau mốc Silver, tới
`2026-12-07T23:00:00Z`. Phần Bronze đã có chỉ bù được lịch sử.
Gold Reference hiện có các bộ hồi cứu. Assessment Operational chưa ghim bộ
tham chiếu hoặc file ngưỡng Policy A.

Lập kế hoạch mất 47,97 giây, chuẩn bị thời tiết mất 47,21 giây và tính
Assessment mất 34,42 giây. Tổng lượt thử mất 129,61 giây từ lúc gọi planner
đến lúc đọc kết quả staging. Phép đo kết thúc ở staging. API discovery Live
trả `NO_DATA` với `release: null`. Để công bố cần runoff bề mặt cùng giờ
và bộ ngưỡng Live khớp nguồn trước khi kiểm Impact và dashboard.

Chạy lại bằng [live_shadow.py](../../tools/calibration/live_shadow.py).

```bash
docker compose exec -T -w /opt/flashflood airflow-scheduler \
  python -m tools.calibration.live_shadow \
  --target 2026-12-14T03:00:00Z --as-of 2026-12-14T05:10:00Z \
  --weather-snapshot-id 690719010064792465
```

Build signature của lượt thử là
`655d11dfdeb6f322a1e7132a6b6e1e18ae503c98ecf0b251c8963247fb79af85`.
SHA-256 của checkpoint Assessment là
`ee4615b22ee030cf983d1ed5eaa398c7adbc13a430a0740804b31ab2b2da5a4c`.

### Đối chiếu GFS cho cùng cửa sổ 3 giờ

Hai cycle NOAA GFS đều có `SSRUN` cho khoảng `00:00–03:00Z`. Tính hiệu các
bản tích lũy đúng gốc của từng cycle rồi giao lưới với cùng snapshot basin
cho kết quả đạt ngưỡng phủ 80% ở **179/179 basin**. Độ phủ thấp nhất xấp xỉ
100%. Runoff của cả hai mẫu nằm trong khoảng 0–0,000369 mm.

| Cycle UTC | Lead dùng để tính | Mốc muộn nhất của index NOAA | Đối chiếu hạn `03:15Z` |
| --- | --- | --- | --- |
| 13/12 18:00 | f007–f009 | 13/12 21:36:51Z | Kịp |
| 14/12 00:00 | f001–f003 | 14/12 03:48:55Z | Trễ 33 phút 55 giây |

Thời điểm trên lấy từ `Last-Modified` của index trong kho NOAA. Phép thử
đọc dải byte từ kho và tính riêng để đánh giá nguồn. Đây là căn cứ chọn
**cycle mới nhất có đủ bước đã khả dụng trước cutoff** cho Gold. [Index f008 của cycle 18Z](https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261213/18/atmos/gfs.t18z.sfluxgrbf008.grib2.idx) · [Index f003 của cycle 00Z](https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261214/00/atmos/gfs.t00z.sfluxgrbf003.grib2.idx)

```bash
.venv/bin/python -m tools.calibration.pilot_gfs_basin_runoff \
  --cycle 2026-12-13T18:00:00Z --forecast-hour 9
.venv/bin/python -m tools.calibration.pilot_gfs_basin_runoff \
  --cycle 2026-12-14T00:00:00Z --forecast-hour 3
```

## Kiểm tra mưa PDIR-Now

Run `pdir_live_calibration_pilot_20250726` tải đủ 12 file PDIR-Now từ `2025-07-26T12:00:00Z`
đến `2025-07-27T00:00:00Z` và đã ghi 12 cửa sổ Bronze. Trino xác nhận Silver có
2.148 dòng hợp lệ trên 179 basin qua 12 giờ. Tại giờ đích `2025-07-26T19:00:00Z`,
cả 179 basin đủ mưa ba giờ và tổng mưa basin lớn nhất là 17,515 mm.
Dữ liệu backfill có
`available_at` theo ngày hệ thống thực sự nhận file. Dùng các bản ghi này để
hiệu chỉnh theo lịch sử sản phẩm. Dùng bằng chứng phát hành riêng để đánh giá
độ trễ trong một phép thử operational as-of. [Kho giờ CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow1hourly/)

## Mẫu runoff và độ ẩm NOAA GFS

ERA5-Land trong lần đối chiếu trước cung cấp `surface_runoff` đến cuối tháng
11/2026. IFS Open-Meteo ánh xạ `runoff` sang tham số ECMWF `ro`, gồm dòng
chảy bề mặt và thoát nước tầng sâu. Nếu dùng cho một chỉ số riêng thì phải
hiệu chỉnh riêng. [Ánh xạ Open-Meteo](https://github.com/open-meteo/open-meteo/blob/main/Sources/App/Ecmwf/EcmwfVariable.swift) · [Định nghĩa `ro` của ECMWF](https://confluence.ecmwf.int/pages/viewpage.action?pageId=371034720)

Hai cycle GFS đọc được `SSRUN` (`paramId=260175`, kg/m²) và `SOILW` 0–10 cm
(`paramId=260185`, m³/m³) từ file `sfluxgrb`. Mỗi trường có 304 giá trị
hợp lệ trong 306 tâm ô nằm trong bounding box thủy văn Sơn La. Đây là kiểm
tra ô lưới. Độ phủ theo diện tích của 179 basin cần đo khi tính trọng số.
[Inventory NOAA](https://www.nco.ncep.noaa.gov/pmb/products/gfs/gfs.t00z.sfluxgrbf003.grib2.shtml) · [Kho dữ liệu NOAA](https://registry.opendata.aws/noaa-gfs-bdp-pds/)

| Cycle UTC | Khoảng SSRUN | Min/max runoff trong bbox | Min/max `SOILW` tại cuối khoảng | Thời điểm `Last-Modified` của index |
| --- | --- | --- | --- | --- |
| 26/07/2025 12:00 | 12:00–15:00 | 0–2,432 kg/m² | 0,297–0,428 | 15:34:59 UTC |
| 11/12/2026 00:00 | 00:00–03:00 | 0–0 kg/m² | 0,151–0,336 | 03:33:54 UTC |

Kiểm tra cycle lịch sử cho thấy các forecast hour 1–6 cộng dồn từ đầu cycle.
Forecast hour 7–9 cộng dồn từ forecast hour 6. Công thức phải dựa trên
`stepRange` từng record. Ở ô có đủ dữ liệu, lấy hiệu hai record liên tiếp
cùng gốc tích lũy. Khi record biểu diễn trực tiếp một giờ, dùng giá trị của
khoảng đó. Giữ thiếu nếu thiếu record trước hoặc chỉ số giờ hiệu lực lệch.
Giữ riêng `cycle`, `valid_time`, giờ quan sát khả dụng tại ingest và bằng chứng
object từ nhà cung cấp. `Last-Modified` của index ghi thời gian lưu trữ phía
nhà cung cấp. Giữ dấu thời gian này riêng với thời điểm hệ thống nhận file.

Chạy lại bộ kiểm tra từ thư mục project bằng môi trường có `eccodes`. Script
đọc `.idx` rồi tải đúng từng bản ghi cần thiết bằng HTTP Range.

```bash
.venv/bin/python -m tools.calibration.probe_noaa_surface_flux 2025-07-26T12:00:00Z \
  --forecast-hour 1 --forecast-hour 2 --forecast-hour 3 --forecast-hour 6
.venv/bin/python -m tools.calibration.probe_noaa_surface_flux 2026-12-11T00:00:00Z \
  --forecast-hour 3
.venv/bin/python -m tools.calibration.pilot_gfs_basin_runoff
```

Script cuối đọc geometry từ snapshot Basin `8428447966213941176` qua Trino.
Nó tính SSRUN cho 16:00–19:00 UTC ngày 26/07/2025 từ các record
`0–4`, `0–5`, `0–6` và `6–7` của cycle 12 UTC. Sau khi giao cell Gaussian
với diện tích basin trong EPSG:32648, cả 179 basin đạt độ phủ xấp xỉ 100%.
Runoff trung bình diện tích theo basin nằm trong khoảng 0–0,930 mm. Đây là
giá trị dự báo dùng cho một mẫu kiểm tra kỹ thuật. Việc đối chiếu với ERA5-Land
và hiệu chỉnh trên các đợt giữ riêng vẫn cần thực hiện trước khi dùng ngưỡng.

## Đưa nguồn mới vào luồng live

1. Lấy `SSRUN` và `SOILW` theo cycle, giữ khoảng gốc từ GRIB và cắt AOI.
   Dựng cell theo tọa độ lưới Gaussian, tính giao diện tích với từng basin,
   rồi kiểm độ phủ và số basin đủ cả cửa sổ tại thời điểm khả dụng.
2. Hiệu chỉnh P99 và mưa dư theo nguồn mưa PDIR-Now. Hiệu chỉnh runoff theo
   GFS `SSRUN` sau chuẩn hóa, ghim đúng cách chọn cycle. Giữ phần `SOILW`
   0–10 cm độc lập với ngưỡng ẩm ERA5-Land 0–7 cm. Nếu chọn dùng CN động,
   tính Q33/Q67 trên đúng nguồn và độ sâu cùng cách lấy mẫu trước mưa.
3. Kiểm thử trên các đợt giữ riêng, công bố bộ tham chiếu operational có
   phiên bản và ghim trong Assessment. Kiểm chứng kết quả CURRENT 3 giờ
   trong Impact trước khi bật lịch. Kết quả từ hai mẫu NOAA chỉ xác nhận
   khả năng truy cập và giải mã, nên lịch Gold live đang giữ trạng thái tắt.
