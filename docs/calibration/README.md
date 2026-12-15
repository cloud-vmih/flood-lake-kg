# Hồ sơ đầu vào hiệu chỉnh ngưỡng lũ Sơn La

## Các file dùng lại

| File | Nội dung |
| --- | --- |
| [son-la-vu-ba-thao-bui-xuan-viet-2023.csv](son-la-vu-ba-thao-bui-xuan-viet-2023.csv) | Năm sự kiện Sơn La trích từ Bảng 1 của bài báo năm 2023, có ID ổn định, giờ gốc, giờ UTC, mức chi tiết địa điểm và tọa độ trạm mưa tách riêng. |
| [son-la-inventory-2026-12-09.json](son-la-inventory-2026-12-09.json) | Kết quả truy vấn lakehouse, snapshot Iceberg, ID truy vấn, độ phủ tín hiệu và lý do từng hồ sơ Silver chưa đủ điều kiện. |
| [son-la-silver-review-2025-07-26.json](son-la-silver-review-2025-07-26.json) | Bằng chứng bổ sung cho đúng ba revision đang có ở Silver, cùng một mã đợt mưa. Lưu thông tin theo địa điểm, loại quan sát và URL nguồn. |
| [inventory.py](../../tools/calibration/inventory.py) | Công cụ chỉ đọc để chạy lại kiểm kê và đối chiếu các mốc trong CSV với Silver Weather. |
| [live-source-readiness.md](live-source-readiness.md#phép-thử-live-ngày-14122026) | Kết quả thử một giờ Live bằng snapshot đã audit, độ phủ ba cửa sổ và điều kiện để công bố. |
| [son-la-assessment-2025-07-26.md](son-la-assessment-2025-07-26.md) | Hồ sơ chạy lại Gold Assessment cho đợt 26–27/07/2025, phiên bản đầu vào và cách đọc kết quả. |
| [son-la-assessment-2025-07-26-receipt.json](son-la-assessment-2025-07-26-receipt.json) | Audit 33 bộ kết quả, truy vấn kiểm tra các tín hiệu và chẩn đoán chuỗi mưa khởi tạo. |
| [son-la-site-overlay-2025-07-26.json](son-la-site-overlay-2025-07-26.json) | Kết quả đối chiếu địa danh Mé Bon và Huổi Sài với HydroBASINS cấp 12. Có thể chạy lại từ file tham chiếu bằng [review_sites.py](../../tools/calibration/review_sites.py). |
| [son-la-dry-gap-study.md](son-la-dry-gap-study.md) | Phép thử ngưỡng mưa nhỏ cho khoảng khởi tạo SCS–CN, số liệu theo cửa sổ và cách chạy lại. |
| [son-la-policy-a.md](son-la-policy-a.md) | Chọn ngưỡng Policy A 3 giờ cho ERA5-Land, kết quả 32 phương án, bộ ngưỡng đóng băng và phép kiểm tra 2025. |
| [So sánh cách chia mùa](seasonal-threshold-study/README.md) | Phép thử tháng 6–9 cho P99 mưa 1/3/6 giờ và Policy A 3 giờ, kèm cách chạy lại và báo cáo JSON/CSV. |
| [son-la-era5-trace-repair-receipt.json](son-la-era5-trace-repair-receipt.json) | Snapshot và kết quả đối chiếu 33 cửa sổ mưa 3 giờ sau khi tính lại Silver tháng 6/2022, tháng 6/2023 và giờ giáp ranh UTC. |

## Cách trích từ PDF

Nguồn là Vũ Bá Thao và Bùi Xuân Việt (2023), *Phân tích ngưỡng mưa phát sinh
một số trận lũ quét, lũ bùn đá thuộc các tỉnh Lai Châu, Điện Biên, Yên Bái,
Sơn La*. Dùng **Bảng 1, trang in 99, dòng 12–16** trong
[PDF người dùng cung cấp](<../tckttv,+8.+Proofreading.pdf>).
Bản kiểm tra có SHA-256
`d36f5337951bfc0866a26b0f961cc34918a70d0e1695b8c44c0ee9dffac1147a`.
Có thể đối chiếu bản được công bố. [DOI bài báo](https://doi.org/10.36335/VNJHM.2023(749).96-110)

```bash
sha256sum 'docs/tckttv,+8.+Proofreading.pdf'
pdftotext -f 4 -l 4 -layout 'docs/tckttv,+8.+Proofreading.pdf' -
```

Giờ trong bảng được diễn giải theo giờ địa phương Việt Nam UTC+7. Nếu nguồn
đối chiếu cho biết khác ngày hoặc khác giờ, giữ cả hai bằng chứng trong hồ sơ
rà soát. Các cột tọa độ trong Bảng 1 thuộc **trạm mưa**. Việc gán basin cần
tư liệu riêng về vị trí dòng lũ hoặc phạm vi ảnh hưởng. Bảng 1 tập hợp lũ
quét và lũ bùn đá, do đó CSV giữ trạng thái chờ phân loại cho từng trận.

| Dòng PDF | Giờ được báo cáo, UTC+7 | Địa điểm được báo cáo | Phạm vi |
| --- | --- | --- | --- |
| 12 | 23:00 04/09/2015 | Phiêng Ban, Bắc Yên | Trước giai đoạn 2020–2026 |
| 13 | 05:00 20/07/2017 | Toàn huyện Bắc Yên | Trước giai đoạn 2020–2026 |
| 14 | 16:00 06/08/2020 | Mường Khoa và Tạ Khoa, Bắc Yên | Trong giai đoạn |
| 15 | 02:00 03/08/2017 | Nậm Păm, Mường La | Trước giai đoạn 2020–2026 |
| 16 | 05:00 25/08/2021 | Nậm Păm, Mường La | Trong giai đoạn |

## Nguồn bổ sung ưu tiên

| Đợt | Bằng chứng đã tìm được | Phần cần xác minh trước khi gán basin |
| --- | --- | --- |
| 06/08/2020, Bắc Yên | Trận số 14 từ PDF. Một luận án ghi cụ thể bản Co Muông trong Bảng 2–12 và phụ lục dòng 52. [Luận án Lê Văn Thìn](https://vawr.org.vn/Upload/Daotao/NCS/2026/tvla_le_van_thin_2026.pdf#page=199) | Đối chiếu tên hành chính cũ và mới. Xác định CRS của tọa độ phẳng trong phụ lục và vị trí thực tế trước khi gán basin. |
| 24–25/08/2021, Nậm Păm | PDF ghi 05:00 ngày 25/08. TTXVN ghi đợt lũ từ đêm 24 đến rạng sáng 25/08. Một báo cáo chính thức ghi rạng sáng 24/08. [TTXVN](https://baotintuc.vn/son-la-khan-truong-khac-phuc-thiet-hai-do-mua-lu-tai-muong-la-post1348058.html) · [Báo Chính phủ](https://baochinhphu.vn/mua-lon-sat-lo-dat-gay-nhieu-thiet-hai-cho-cac-tinh-mien-nui-phia-bac-102299098.htm) | Đối chiếu nhật ký địa phương hoặc trạm. Chọn vị trí lũ dọc suối Nậm Păm với bằng chứng rõ ràng. |
| 16/09/2022, Nậm Păm, Ít Ong | Bảng 2–12 và phụ lục dòng 61 của luận án ghi thêm trận này. [Luận án Lê Văn Thìn](https://vawr.org.vn/Upload/Daotao/NCS/2026/tvla_le_van_thin_2026.pdf#page=199) | Bổ sung giờ xảy ra; số lưu lượng trong bảng là kết quả khôi phục bằng mô hình. |
| Đầu tháng 09/2024, Ngọc Chiến | Báo Sơn La nêu nước lũ về bản Pú Dảnh khoảng nửa đêm 06/09. VTV tường thuật mưa lũ đêm 07 đến rạng sáng 08/09 trong cùng đợt bão. [Báo Sơn La](https://sonlatv.vn/ngoc-chien-khac-phuc-hau-qua-sau-anh-huong-bao-so-3-23208.html) · [VTV](https://vtv.vn/xa-hoi/lu-quet-gay-thiet-hai-tai-mien-co-tich-son-la-2024092819103786.htm) | Đối chiếu các mốc theo từng bản trong cùng đợt bão trước khi quyết định phạm vi nhãn. |
| 26–27/07/2025, Sông Mã | Một nhân chứng ở bản Mé Bon mô tả lũ bắt đầu về khoảng 20:00 ngày 26/07, nước tràn đường khoảng 21:30–22:00. Nguồn cũng nêu cầu ở bản Công, Chiềng Sơ bị lũ làm hư hại. [Báo Sơn La](https://sonlatv.vn/mua-lu-gay-thiet-hai-nang-ne-tai-son-la-28947.html) | Lấy mốc riêng cho từng bản. Giữ thời điểm đỉnh lũ trạm Xã Là ở hồ sơ thủy văn riêng. |

Mỗi đợt mưa có thể có nhiều nguồn, điểm ảnh hưởng và bản ghi Silver. Khi
chia tập, giữ cùng một đợt ở cùng một tập. Thời gian cảnh báo, giờ đăng bài,
giờ mưa tăng, giờ nước tràn và giờ đỉnh lũ ở trạm là các mốc khác nhau.

## Rà soát ba hồ sơ Silver của đợt 26–27/07/2025

Ba hồ sơ đang có cùng khoảng thời gian 26–27/07/2025, liên kết theo địa giới
và cùng trích một bài của Báo Sơn La. Công cụ đọc được liên kết này từ trường
`Link minh chứng` trong metadata lịch sử. Bản kiểm kê ban đầu chỉ đọc cột
`source_url` nên đã bỏ sót URL đó. Công điện 123/CĐ-TTg xác nhận đợt mưa
liên quan nhiều xã. Dùng một `storm_id=son-la-2025-07-26-27` khi chia tập
và giữ ba revision Silver để truy nguồn theo địa điểm. [Nguồn lịch sử](https://baosonla.vn/xa-hoi/khan-truong-khac-phuc-thiet-hai-do-mua-lu-UEVkPNQHR.html) · [Công điện 123/CĐ-TTg](https://vanban.chinhphu.vn/?classid=2&docid=214730&pageid=27160)

| Hồ sơ Silver | Mưa và runoff đủ 3 giờ | Bằng chứng bổ sung và độ chính xác | Phần còn thiếu |
| --- | --- | --- | --- |
| Sông Mã | 6/6 basin ứng viên | Bản Mé Bon có lời kể lũ bắt đầu về khoảng 20:00 ngày 26/07; nước tràn đường khoảng 21:30–22:00. Phỏng vấn khác ghi hoạt động cứu người trong dòng lũ gần 22:00. [Báo Sơn La](https://sonlatv.vn/mua-lu-gay-thiet-hai-nang-ne-tai-son-la-28947.html) · [Dân trí](https://dantri.com.vn/doi-song/hanh-dong-dut-khoat-cua-nguoi-hung-o-son-la-cuu-nguoi-bi-nuoc-lu-cuon-20250728083942996.htm) | Định vị điểm nước tràn hoặc phần suối/đường nơi người dân quan sát lũ. |
| Chiềng Sơ | 6/6 basin ứng viên | Nhân chứng bản Huổi Sài thấy lũ về nhiều lúc 21:00 ngày 26/07. Nguồn khác ghi có lũ cuốn người ở khu vực Nà Cần 2, với thời gian đêm 26 đến rạng sáng 27/07. [Báo Sơn La](https://sonlatv.vn/huoi-sai-sau-con-lu-28997.html) · [VOV](https://vov.vn/xa-hoi/tim-thay-thi-the-nan-nhan-bi-lu-quet-cuon-troi-tai-xa-chieng-so-son-la-post1218317.vov) | Xác định vị trí lũ ở từng bản. 21:00 là giờ thấy nước đã về. Điểm tìm thấy nạn nhân ở Nà Cần 2 cách nơi bị cuốn hơn 4 km. |
| Sốp Cộp và vùng biên giới lân cận | 13/13 basin ứng viên | Công điện có nhắc Sốp Cộp trong đợt mưa lũ chung. Cục Đường bộ xác nhận sạt lở taluy trên QL4G sáng 27/07. [Công điện 123/CĐ-TTg](https://vanban.chinhphu.vn/?classid=2&docid=214730&pageid=27160) · [Cục Đường bộ](https://drvn.gov.vn/tin-tuc/hoat-dong-nganh-duong-bo/khan-truong-ung-pho-khac-phuc-hau-qua-con-bao-so-3-wipha-hang-tram-vi-tri-sat-lo-gay-ach-tac-tai-nghe-an.html) | Cần bằng chứng lũ tại bản, cầu hoặc suối cụ thể và giờ quan sát. Giữ loại `flood` của hồ sơ cũ. |

Các tỷ lệ trên đúng cho **từng giờ đích** từ 20:00 ngày 26/07 đến 06:00
ngày 27/07 theo giờ Việt Nam. Tất cả basin ứng viên cũng có mưa và runoff
đủ 48 giờ trước mỗi mốc. Mẫu số tính theo các liên kết hành chính của từng
revision Silver, có thể giao nhau giữa các xã. Đây là độ phủ thời tiết để
ưu tiên bổ sung hồ sơ. Mưa dư SCS–CN và nhãn lũ theo basin vẫn cần đối chiếu
riêng.

Tra tên Mé Bon, Huổi Sài, Suối Cài, Nà Cần và bản Công trong trường `name`
của các node/địa điểm ở snapshot `bronze.osm_feature_raw`
`9005145565579374261` chưa cho kết quả trong truy vấn
`20261209_091927_00020_j42j6`. Tên bản trong báo giúp thu hẹp địa điểm
tìm kiếm. Các polygon xã và vị trí tài sản trong khu vực vẫn cần nguồn
xác nhận vị trí nước lũ trước khi gán nhãn theo basin. Khoảng vắng tin báo
giữ là `unlabeled`.

## Chạy lại kiểm kê

Từ thư mục gốc, chạy khi Trino đã bật.

```bash
.venv/bin/python -m tools.calibration.inventory \
  --review-cases docs/calibration/son-la-vu-ba-thao-bui-xuan-viet-2023.csv \
  --silver-review docs/calibration/son-la-silver-review-2025-07-26.json \
  --output /tmp/son-la-calibration-inventory.json
```

Thêm `--snapshots-from docs/calibration/son-la-inventory-2026-12-09.json` để
đối chiếu lại trên các snapshot cũ còn giữ. Dùng cùng CSV và cấu hình
Assessment khi so kết quả. ID truy vấn và thời điểm thực thi sẽ đổi. Nếu
tồn tại nhiều phiên bản basin trong Gold, dùng `--basin-version` để chọn
một phiên bản hồi cứu.

Công cụ chỉ lấy Assessment CURRENT 3 giờ toàn phạm vi có audit thành công
và có snapshot ref. Nó chọn revision mới nhất theo basin, giờ đích và cấu
hình mô hình. Để đưa một sự kiện sang bước rà soát chia tập, mặc định công cụ
yêu cầu hồ sơ lũ quét đã duyệt, thời điểm rõ hoặc khoảng tối đa sáu giờ,
URL nguồn hỗ trợ, basin gắn bằng điểm hoặc footprint đã kiểm chứng, và ít
nhất một basin-giờ tương ứng có đủ mưa dư và runoff. Có thể thay giới hạn rà
soát bằng `--max-event-hours`. Các liên kết theo phạm vi hành chính vẫn hiện
trong JSON để truy vết.

Đối chiếu Weather quanh mốc trong CSV áp dụng bộ lọc nguồn, đơn vị, cửa sổ
và coverage của cấu hình hồi cứu. Kết quả đếm số basin có chuỗi mưa và runoff
48 giờ trước mốc, cùng số basin đủ cặp tín hiệu thời tiết ở ba giờ cuối.
Bước này chưa giải quyết revision xung đột, chưa tính mưa dư và chưa khẳng
định basin nào đã xảy ra lũ.

Khi có `--silver-review`, công cụ xác minh từng ID và revision còn hiện
hành ở snapshot Silver, từ chối sự kiện bị gán vào hai đợt, rồi kiểm từng
giờ trong khoảng rà soát đã khai báo. Mẫu số lúc này là tập basin ứng viên
lấy từ `silver.event_basin` của revision tương ứng.

## Kết quả kiểm kê trước lượt hồi cứu ngày 09/12/2026

- Snapshot Gold lúc kiểm kê có **6 giờ đích** ngày 24/06/2022 cho từng phiên bản mô hình đã audit.
  Ở mô hình multi-window có **1.062/1.074 basin-giờ** đủ mưa dư và runoff.
  Các dòng thuộc cùng đợt và từ nhiều basin, nên số này chưa nói lên số đợt
  mưa độc lập.
- Silver có **3 hồ sơ hiện hành** cùng khoảng ngày 26–27/07/2025. Các hồ sơ
  đều gắn theo địa giới hành chính và chưa khớp với đợt Gold trên.
  **0/3** qua các điều kiện để vào bước rà soát chia tập.
- Hai trận trong PDF ở năm 2020 và 2021 có **179/179 basin** đủ cặp mưa và
  runoff ở ba giờ trước mốc báo cáo. Cả hai có mưa đủ 48 giờ ở 179 basin.
  Runoff đủ 48 giờ ở **179 basin** cho trận 2020 và **150 basin** cho trận
  2021. Xem số liệu kèm snapshot và ID truy vấn trong
  [bản kiểm kê](son-la-inventory-2026-12-09.json).

## Kết quả lượt hồi cứu 26–27/07/2025

Gold đã ghi thêm 33 bộ kết quả theo giờ và cửa sổ cho đợt này. Có mưa và
runoff ở cả 5.907 dòng, còn mưa dư SCS–CN đều `null` do chuỗi khởi tạo
chưa có sáu giờ liên tiếp đúng 0 mm. Đối chiếu địa danh thu hẹp Mé Bon và
Huổi Sài về basin ứng viên `4121027490`. Chưa có nhãn basin đã xác minh
để đưa đợt này vào hiệu chỉnh. [Hồ sơ lượt chạy](son-la-assessment-2025-07-26.md)

Hai mốc PDF vẫn cần chạy Assessment và kiểm tra ghép nhãn.
`classification_thresholds_file` giữ giá trị `null`.
[Kế hoạch Policy A và B](../FloodLakeKG_Threshold_Calibration_and_Decision_Policy_Plan.md)
