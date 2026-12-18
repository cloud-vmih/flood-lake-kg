# Đối chiếu ngưỡng Live với đợt lũ 26–28/07/2025

Lượt kiểm tra áp nguyên bộ `live-rainy-experimental-0ba936173a641cb5`
đã fit trên mùa mưa 2022–2023. Khoảng kiểm tra gồm 72 mốc từ 00:00
ngày 26/07 đến 23:00 ngày 28/07 theo giờ Việt Nam, trên 179 lưu vực.
PDIR được kiểm theo giờ hiệu lực và GFS theo thời điểm khả dụng mô phỏng.
Điểm PDIR/GFS ở đây thuộc kịch bản dùng PDIR‑Now làm nguồn mưa dự phòng
của Live. Kịch bản GSMaP NOW phải dùng bộ ngưỡng và dữ liệu của Gauge NOW.

## Kết quả ở Mé Bon và Huổi Sài

Hồ sơ vị trí của cả hai bản cùng chỉ tới lưu vực ứng viên
`4121027490`. Đây là đối chiếu địa danh và mạng suối. Vị trí phát sinh
lũ theo basin vẫn cần xác minh. [Đối chiếu tọa độ](son-la-site-overlay-2025-07-26.json)

Hồ sơ [nhãn lũ 25–28/07/2025](son-la-flood-labels-2025-07-25-28.json)
gồm 12 ghi nhận và giữ URL nguồn cho từng mốc. Ba ghi nhận ở Mé Bon
và Huổi Sài ghép được với lưu vực ứng viên `4121027490` và các giờ đích
20:00, 21:00, 22:00 ngày 26/07. Ghi nhận nước tràn đường 21:30–22:00
được đối chiếu với cửa sổ kết thúc lúc 21:00 và 22:00. Gộp theo
basin–giờ cho ba checkpoint khác nhau của cùng một đợt. Mốc trạm
Xã Là, báo cáo ngập hoặc sạt lở ngày 25/07 và giờ tìm kiếm ngày 28/07
giữ vai trò bối cảnh.

Kết quả áp bộ ngưỡng đã fit lên ba checkpoint cho thấy 6 giờ đều
`NOT_FLAGGED` với dữ liệu `PARTIAL`. Bản 5 giờ đều `MONITOR` với
dữ liệu `OK`. Cả hai bộ đều chưa có `PRIORITY_REVIEW` tại các
checkpoint này. Đây là phép đối chiếu theo giờ kết thúc cửa sổ
trên ca phát triển, với vị trí phát sinh còn ở mức lưu vực ứng viên.

Ngưỡng của lưu vực này là P99 mưa **8,04 / 20,44 / 36,65 mm** tương ứng
cửa sổ 1 / 3 / 6 giờ, P95 mưa dư 3 giờ **0,530 mm** và P95 runoff GFS
3 giờ **0,233 mm**.

| Giờ Việt Nam | Mốc đối chiếu | Mưa PDIR 3 giờ | Mưa dư 3 giờ | Runoff GFS 3 giờ | Policy A |
| --- | --- | ---: | ---: | ---: | --- |
| 26/07 20:00 | Lũ bắt đầu đổ về khoảng giờ này tại Mé Bon | 4,45 mm | Thiếu | 0,070 mm | `NOT_FLAGGED`, thiếu mưa dư |
| 26/07 21:00 | Người dân Huổi Sài ghi nhận nước lũ đã về | 8,26 mm | Thiếu | 0,079 mm | `NOT_FLAGGED`, thiếu mưa dư |
| 26/07 22:00 | Cuối khoảng 21:30–22:00 ghi nhận nước tràn đường ở Mé Bon | 11,34 mm | Thiếu | 0,056 mm | `NOT_FLAGGED`, thiếu mưa dư |
| 27/07 02:00 | Đỉnh lũ tại trạm Xã Là trên sông Mã | 7,34 mm | Thiếu | 0,002 mm | `NOT_FLAGGED`, thiếu mưa dư |
| 28/07 07:00 | Mực nước trạm Xã Là đang xuống và còn trên báo động 2 | 0,01 mm | 0 mm | 0 mm | `NOT_FLAGGED`, đủ hai tín hiệu |

[Sơn La TV về Mé Bon](https://sonlatv.vn/mua-lu-gay-thiet-hai-nang-ne-tai-son-la-28947.html) ·
[Sơn La TV về Huổi Sài](https://sonlatv.vn/huoi-sai-sau-con-lu-28997.html) ·
[Báo cáo trực ban PCTT về trạm Xã Là](https://phongchongthientai.mard.gov.vn/Pages/bao-cao-nhanh-cong-tac-truc-ban-pctt-ngay-27-7-2025.aspx).
Mốc Xã Là dùng để đối chiếu diễn biến trên sông chính. Các cột trong bảng
là tín hiệu cục bộ của basin 4121027490.

PDIR có đủ 48 giá trị mưa giờ tại các mốc 20:00, 22:00 và 02:00. Chuỗi
0 mm dài nhất chỉ có 5 giờ. Gold Operational yêu cầu 6 giờ 0 mm liên
tiếp trong khoảng đọc lùi 48 giờ nên tín hiệu mưa dư ở những mốc đó
bị thiếu. Lượt rà soát PDIR trước dùng chuỗi khởi tạo dài hơn nên cho ra
mưa dư ở cùng mốc. Hai phép tính sử dụng phạm vi trạng thái khác nhau.
Trong cả 72 giờ, bản áp ngưỡng hiện tại có 3 mốc `MONITOR` ở basin này
vào 03:00–05:00 ngày 26/07, do runoff GFS vượt ngưỡng. Không có mốc
`PRIORITY_REVIEW`. Những mốc `MONITOR` buổi sáng chưa đủ bằng chứng để
tính là báo trước cho đợt lũ buổi tối.

Trong khoảng 20:00 ngày 26/07 đến 07:00 ngày 27/07, 7 lưu vực trong AOI
có ít nhất một mốc `PRIORITY_REVIEW`. Trong 19 basin thượng nguồn nối
đến 4121027490 qua `NEXT_DOWN` trên snapshot Silver, 6 basin có mốc
`MONITOR` và không basin nào đạt `PRIORITY_REVIEW` trong khoảng này.
Phép đối chiếu thượng nguồn dùng các nút trong AOI đã ghim, truy vấn
`20261216_163907_01561_r4tda`.

Trên toàn bộ 12.888 basin–giờ, 5.109 giờ có đủ hai tín hiệu Policy A,
7.151 giờ chỉ có một tín hiệu áp ngưỡng được và 628 giờ thiếu cả hai.
Bảng kết quả có 58 lượt `PRIORITY_REVIEW`. Các lưu vực và giờ không
có bằng chứng lũ giữ trạng thái chưa gán nhãn. Phép kiểm này cho thấy
bộ ngưỡng thử chưa gắn cờ được lưu vực ứng viên ở các mốc lũ đã đối
chiếu. Bộ ngưỡng vẫn ở trạng thái `experimental`.

## Phép thử giảm khoảng khô từ 6 xuống 5 giờ

Phép thử giữ nguyên PDIR, CN II, phạm vi 179 basin và đoạn đọc lùi 48 giờ.
Chỉ giảm số giờ liên tiếp cần có mưa 0 mm. Trên 12.888 basin–giờ, số
giá trị mưa dư 3 giờ hợp lệ tăng từ 9.099 lên 10.345. Trong 1.246 giá
trị được khôi phục, có 548 giá trị dương. Ngoài ra, 314 basin–giờ có
giá trị ở cả hai phép thử nhưng lượng mưa dư thay đổi.

| Giờ Việt Nam | Mưa dư khi yêu cầu 6 giờ khô | Mưa dư khi yêu cầu 5 giờ khô |
| --- | ---: | ---: |
| 26/07 20:00 | Thiếu | 1,07 mm |
| 26/07 21:00 | Thiếu | 2,40 mm |
| 26/07 22:00 | Thiếu | 3,71 mm |
| 27/07 02:00 | Thiếu | 3,41 mm |

Bốn mốc trên thuộc basin `4121027490`. Trên toàn cửa sổ sự kiện, basin
này tăng từ 32/72 lên 72/72 mốc tính được mưa dư. Kết quả đo được
tác động lên độ phủ và giá trị đầu vào. Muốn phân loại với quy tắc 5 giờ
cần fit lại P95 tương ứng và kiểm chứng trên các đợt giữ riêng. Đợt này
đã dùng để khảo sát quy tắc 5 giờ nên giữ vai trò ca phát triển
khi so sánh chất lượng cảnh báo của quy tắc mới.

Chạy lại công cụ tạo tín hiệu PDIR với `--dry-gap-hours 5` và ghi ra
`pdir-signals-dry-gap-5h.parquet`. File `dry-gap-5h-comparison.json`
lưu số mốc khôi phục và chuỗi đối chiếu của basin ứng viên.

Sau khi fit riêng P95 với 5 giờ trên mùa 2022–2023, bộ thử nghiệm mới
có P95 mưa dư 0,594 mm ở `4121027490`. Cả bốn mốc trong bảng đạt
`MONITOR` do mưa dư vượt ngưỡng. Runoff GFS tại các mốc này dưới
ngưỡng 0,233 mm. Kết quả theo giờ nằm trong
`event-review-dry-gap-5h.csv`. [So sánh trên mùa giữ riêng 2024](son-la-live-rainy-reference-20261216.md#so-sánh-quy-tắc-khô-6-giờ-và-5-giờ)

## Đối chiếu runoff GFS với GRIB gốc của NOAA

Với basin `4121027490`, phép mô phỏng tại ba mốc 02:00–04:00 ngày
27/07 theo giờ Việt Nam đều dùng cycle 12 UTC ngày 26/07. Đọc trực tiếp
`SSRUN` và `PRATE` ở lead 4–9 từ kho NOAA cho thấy cycle này dự báo
lượng mưa thấp ngay trên lưới mà nó dùng để xuất runoff.
[Chỉ mục NOAA của lead 7](https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20250726/12/atmos/gfs.t12z.sfluxgrbf007.grib2.idx)

| Cửa sổ 3 giờ kết thúc lúc (UTC+7) | Mưa GFS từ `PRATE` (mm) | Mưa PDIR (mm) | Runoff từ GRIB `SSRUN` (mm) | Runoff GFS trong Silver (mm) |
| --- | ---: | ---: | ---: | ---: |
| 27/07 02:00 | 0,301 | 7,335 | 0,001617 | 0,001617 |
| 27/07 03:00 | 0,101 | 5,881 | 0,000153 | 0,000153 |
| 27/07 04:00 | 0,107 | 4,098 | 0,000192 | 0,000192 |

Phép tính độc lập cắt cell Gaussian theo polygon từ
`dataset/replay_demo/replay.json` (basin version `basin-0a49319fd6108824`)
và lấy trung bình theo diện tích giao trong EPSG:32648. Từng file được
đọc theo HTTP Range từ `.idx`, qua hàm `read_message` trong
[probe NOAA](../../tools/calibration/probe_noaa_surface_flux.py).
Với `SSRUN`, lấy hiệu hai lượng tích lũy cùng mốc bắt đầu để ra
từng giờ. Lead 7 có khoảng tích lũy `6–7` nên dùng trực tiếp.
Với `PRATE`, nhân tốc độ trung bình với số giây của khoảng GRIB rồi
áp dụng cùng quy tắc lấy hiệu. Độ phủ hợp lệ của `PRATE` theo ba
cửa sổ là 98,33%, 98,33% và 100%. `SSRUN` đạt 100% và chênh dưới
0,000001 mm so với tổng ba giờ cùng cycle trong Silver.

Cycle 18 UTC cũng cho mưa 3 giờ thấp ở mốc 04:00 (0,142 mm, độ phủ
96,34%) và runoff 0,00528 mm. Chỉ mục lead 3 được ghi lúc 21:38 UTC,
sau hạn đánh giá 21:15 UTC. Hai cycle đều cho runoff thấp hơn ngưỡng
thử nghiệm 0,233 mm. Kết quả khoanh vùng bất đồng giữa dự báo mưa GFS
và ước tính vệ tinh PDIR trong ca này. Cần nhãn lũ và dữ liệu đối chiếu
ở các đợt độc lập để đánh giá mức độ thường gặp của chênh lệch này.
[Chỉ mục NOAA của cycle 18 UTC, lead 3](https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20250726/18/atmos/gfs.t18z.sfluxgrbf003.grib2.idx)

## Đối chiếu runoff IFS trên cùng lưu vực

Open-Meteo trả HTTP 200 và có mưa theo giờ trên cả 7 ô lưới 0,1° giao
basin `4121027490`. Trường `runoff` trả `null` ở tất cả các ô trong
ba cửa sổ 3 giờ kết thúc lúc 02:00, 03:00 và 04:00 (UTC+7). Kết quả
giống nhau khi gọi Single Runs cho cycle 06 UTC, 12 UTC ngày 26/07/2025
và khi gọi Historical Forecast cho ngày 26/07 UTC.
[Open-Meteo Single Runs](https://open-meteo.com/en/docs/single-runs-api)

Bản sao Google Cloud của ECMWF Open Data có GRIB IFS 0,25° cho hai cycle.
Chỉ mục của các lead đã kiểm tra có `ro` (runoff tổng) và `tp`
(mưa tích lũy). `ro` bao gồm dòng chảy bề mặt và nước thoát tầng sâu.
Hai thành phần riêng `sro` và `ssro` vắng trong các chỉ mục này.
[Chỉ mục 12 UTC, lead 9](https://storage.googleapis.com/ecmwf-open-data/20250726/12z/ifs/0p25/oper/20250726120000-9h-oper-fc.index) · [Chỉ mục 06 UTC, lead 15](https://storage.googleapis.com/ecmwf-open-data/20250726/06z/ifs/0p25/scda/20250726060000-15h-scda-fc.index) · [Định nghĩa ECMWF](https://confluence.ecmwf.int/pages/viewpage.action?pageId=371034720)

| Cửa sổ 3 giờ kết thúc lúc 27/07 (UTC+7) | Cycle IFS ngày 26/07 (UTC) | Mưa IFS `tp` (mm) | Runoff tổng IFS `ro` (mm) |
| --- | --- | ---: | ---: |
| 01:00 | 06:00 | 6,029 | 2,299896 |
| 01:00 | 12:00 | 0,150 | 0,098438 |
| 04:00 | 06:00 | 7,674 | 2,839606 |
| 04:00 | 12:00 | 0,275 | 0,118799 |

Đọc `ro` và `tp` qua HTTP Range bằng `_offset` và `_length`
trong chỉ mục. GRIB ghi đơn vị m và tích lũy từ đầu cycle. Tại mốc
04:00, lấy hiệu lead 9 và 6 cho cycle 12 UTC, hoặc lead 15 và 12 cho
cycle 06 UTC, rồi đổi sang mm. Tổng hợp theo diện tích giao của bốn ô
IFS 0,25° với cùng polygon trong EPSG:32648. Các cửa sổ kết thúc lúc
02:00 và 03:00 lệch mốc 3 giờ của sản phẩm 0,25°, nên không có số
tương ứng từ GRIB công khai này.

Cùng cycle 12 UTC và mốc 04:00, GFS có runoff bề mặt 0,000192 mm,
IFS có runoff tổng 0,118799 mm. Cả hai cycle 12 UTC đều dự báo ít mưa
so với PDIR (4,098 mm). Cycle IFS 06 UTC cho mưa và runoff tổng cao
hơn. Kết quả cho thấy sự khác biệt giữa các cycle. Muốn kiểm tra IFS
có cải thiện tín hiệu xác nhận hay không, cần đối chiếu riêng biến
bề mặt `sro`, thời điểm khả dụng của từng cycle và các đợt giữ riêng.
[Danh mục IFS HRES đầy đủ](https://www.ecmwf.int/en/forecasts/datasets/set-i)

## Ảnh radar để đối chiếu phạm vi ngập

Danh mục Copernicus Data Space có hai cảnh Sentinel-1A IW GRD phủ toàn
bộ polygon của basin ứng viên `4121027490`. Cặp cảnh cách nhau 12 ngày,
được chụp trước lũ lúc 05:59 ngày 15/07/2025 và sau đỉnh mực nước tại
Xã Là lúc 05:59 ngày 27/07/2025, theo giờ Việt Nam.
[Cảnh trước lũ](https://catalogue.dataspace.copernicus.eu/odata/v1/Products(8e540d95-2dea-4a91-aab2-084d503aef1d)) · [Cảnh sau đỉnh lũ](https://catalogue.dataspace.copernicus.eu/odata/v1/Products(3a69b767-95f5-42dc-85e0-ca81da45b6fd))

Kiểm tra độ phủ bằng giao `GeoFootprint` của từng cảnh với polygon
trong EPSG:32648. Hai cảnh là đầu vào để đối chiếu dấu vết ngập còn
lại ở thời điểm vệ tinh qua.
[Ứng dụng radar Sentinel-1 cho bản đồ ngập](https://science.data.nasa.gov/disasters/data-gallery/hydrosar-s1-classifications)

Copernicus Global Flood Monitoring (GFM) có sản phẩm 20 m tương ứng
với cảnh 05:59 ngày 27/07. Catalogue ghi `created` lúc 08:36:35
cùng ngày (UTC+7), khoảng 2 giờ 37 phút sau lúc chụp. Đây là mốc tạo
item của nguồn. Độ trễ nhìn thấy trên dashboard còn phụ thuộc thời điểm
hệ thống phát hiện và xử lý item.
[Item GFM](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20250726T225920_VV_AS020M_E051N018T3)

Đọc `ensemble_flood_extent`, `exclusion_mask` và
`ensemble_likelihood` theo cửa sổ raster giao lưu vực, rồi chỉ đếm
pixel có tâm nằm trong polygon. Trong 437.790 pixel có 24.196 pixel
có dữ liệu ngập và nằm ngoài vùng loại trừ (5,53%). GFM đánh dấu
140 pixel trong số đó là ngập, tương đương khoảng 0,056 km² theo
diện tích danh nghĩa của lưới 20 m. Đây là dấu hiệu ngập tại thời
điểm chụp. Phần lớn basin bị mặt nạ loại trừ, nên ước tính này chỉ
mô tả các pixel GFM đánh dấu và cần đối chiếu với vị trí có ghi nhận
lũ. Dùng riêng trạng thái chưa đủ quan sát khi tổng hợp lên basin.
[Các lớp chất lượng của GFM](https://extwiki.eodc.eu/GFM/PUM/Products)

## Chạy lại

Dùng [công cụ offline Weather](../../tools/calibration/offline_weather.py),
[tính tín hiệu PDIR](../../tools/calibration/live_pdir_signals.py) và
[chọn cửa sổ GFS](../../tools/calibration/gfs_runoff_reference.py) với
`--event-start 2025-07-26T00:00:00+07:00 --event-end 2025-07-29T00:00:00+07:00`.
Lượt chạy này dùng Silver Weather snapshot `8161221020004381761`,
snapshot nguồn GFS `8100461224838998942` và cùng các phiên bản basin/CN
đã ghim trong [lượt hiệu chỉnh mùa mưa](son-la-live-rainy-reference-20261216.md).
Hai lô riêng có 120 giờ PDIR và 180 giờ GFS theo cycle, kể cả phần
cần cho khởi tạo và bộ lọc khả dụng.

```bash
out=dataset/qa/weather_calibration/live-event-20250726
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.review_live_event \
  --reference dataset/qa/weather_calibration/live-reference-20261216/experimental-reference.json \
  --pdir "$out/pdir-signals.parquet" --gfs "$out/gfs-current-3h.parquet" \
  --gfs-report "$out/gfs-coverage.json" --focus-basin 4121027490 \
  --output "$out/event-review.json"
```

`event-review.csv` lưu tất cả basin–giờ, gồm giá trị, ngưỡng, tỷ lệ và
trạng thái từng tín hiệu. `event-review.json` lưu tổng hợp và riêng
72 mốc của basin được dùng để đối chiếu.

Ghép nhãn với hai lượt chấm đã tạo để xuất các checkpoint theo cùng
quy tắc làm tròn giờ.

```bash
out=dataset/qa/weather_calibration/live-event-20250726
PYTHONPATH=src:. .venv/bin/python -m tools.calibration.score_live_flood_labels \
  --labels docs/calibration/son-la-flood-labels-2025-07-25-28.json \
  --review "$out/event-review.json" --review "$out/event-review-dry-gap-5h.json" \
  --output "$out/labeled-checkpoints.json"
```
