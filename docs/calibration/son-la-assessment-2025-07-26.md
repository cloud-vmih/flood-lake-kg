# Assessment hồi cứu đợt 26–27/07/2025 tại Sơn La

Lượt `retrospective_son_la_20250726_review_v1` tính số liệu thủy văn cho
`storm_id=son-la-2025-07-26-27`. Giờ đích từ **20:00 ngày 26/07 đến
06:00 ngày 27/07** theo giờ Việt Nam, tổng cộng 11 giờ. Kết quả cửa sổ 3 giờ
là đầu vào đánh giá Policy A. DAG cũng tính cửa sổ 1 giờ và 6 giờ theo cấu
hình hiện tại.

## Đầu vào và cách chạy

| Đầu vào | Phiên bản hoặc snapshot |
| --- | --- |
| Phạm vi | `basins-2c75c47118ca1bb22cf92dbd`, 179 basin |
| `silver.dim_basin` | `8428447966213941176`, `basin-0a49319fd6108824` |
| `silver.basin_curve_number` | `6953583125825904357`, build `7c9f4f15a05f8d8981cc5b4f32f72b1381b13cc951f90223b487d391b59e66ba` |
| `silver.basin_weather_value` | `3136145827116157398`, đúng snapshot đã kiểm kê |
| Assessment | `scs-cn-multi-window-retrospective-v2-ef481d8f5f11434e` |

File cấu hình trigger ghim mốc khả dụng dữ liệu lịch sử `as_of_time` và
khoảng khởi tạo 48 giờ. Cấu hình này để trống bộ tham chiếu ẩm và file
ngưỡng phân loại. Mốc `as_of_time` cho phép đọc dữ liệu được bổ sung sau
trận lũ, nên lượt chạy phục vụ đối chiếu hồi cứu.
[Cấu hình trigger](son-la-assessment-2025-07-26-conf.json)

```bash
assessment_conf_json=$(cat docs/calibration/son-la-assessment-2025-07-26-conf.json)
docker compose exec -T airflow-scheduler airflow dags trigger \
  --run-id retrospective_son_la_20250726_review_v1 \
  --conf "$assessment_conf_json" gold_basin_flood_assessment
```

Airflow yêu cầu ID run mới khi gọi lại một run ID đã có. Giữ cùng JSON để
kiểm tra cơ chế dùng lại Assessment set nếu phiên bản lưu vực, cấu hình
pipeline và các đầu vào khác vẫn trùng bảng trên.

## Kết quả Gold

Bốn task Airflow đều thành công. Gold ghi **33 bộ kết quả, 5.907 dòng**
trong khoảng 5 phút 34 giây. Audit đánh dấu cả 33 bộ là
`succeeded_with_warning` và liên kết tới snapshot `5299790524633460107`.
[Kết quả kiểm tra và SQL truy vết](son-la-assessment-2025-07-26-receipt.json)

| Cửa sổ | Tổng số dòng | Có mưa | Có runoff bề mặt | Có mưa dư SCS–CN |
| --- | ---: | ---: | ---: | ---: |
| 1 giờ | 1.969 | 1.969 | 1.969 | 0 |
| 3 giờ | 1.969 | 1.969 | 1.969 | 0 |
| 6 giờ | 1.969 | 1.969 | 1.969 | 0 |

Cấu hình hiện tại yêu cầu **6 giờ liên tiếp có lượng mưa đúng 0 mm** để
xác định trạng thái tích lũy ban đầu của SCS–CN. Cả 179 basin đều chưa có
chuỗi này trong dữ liệu đủ điều kiện qua giờ đích cuối cùng, kể cả khi
mở rộng kiểm tra lên 7 ngày trước giờ đích đầu, giới hạn mà DAG cho phép.
Basin `4121027490` có đủ 58 giờ trong lượt chạy và mưa ERA5-Land lớn hơn
0 ở tất cả các giờ đó. Trong Gold, 11 dòng cửa sổ 3 giờ của basin này
có cờ `STORM_WARMUP_UNCONFIRMED` và `EXCESS_WINDOW_INCOMPLETE`.
CN II nền là 76,98, trạng thái đợt mưa vẫn chưa khởi tạo.
[Kiểm tra chuỗi khởi tạo và ID truy vấn](son-la-assessment-2025-07-26-receipt.json)

Mưa 3 giờ ở basin ứng viên là **1,76 mm** tại mốc 22:00 ngày 26/07 và
đạt **29,32 mm** tại mốc 04:00 ngày 27/07 trong 11 giờ đã tính. Mỗi mốc
là **giờ kết thúc** của cửa sổ. Đây là lượng mưa ERA5-Land tổng hợp theo
basin. Giờ nước tràn trong lời kể là một loại quan sát khác và có thể
chịu ảnh hưởng từ dòng chảy thượng nguồn.

## Đối chiếu địa điểm

Công cụ đọc tọa độ theo CRS đã khai báo, chuyển sang WGS84 rồi lấy giao
của các điểm và ranh HydroBASINS cấp 12 trên snapshot Silver đã ghim.
Danh sách ứng viên là giao của kết quả này với các basin đã liên kết
cho đúng revision sự kiện trong `silver.event_basin`.

| Địa điểm | Điểm tham chiếu | Basin sau đối chiếu |
| --- | --- | --- |
| Mé Bon, Sông Mã | Nghị quyết nhập bản xác nhận Mé Bon gồm Bản Mé và Bản Bon. Tọa độ Bản Mé cũ và hai đầu suối Huổi Mé đều nằm trong cùng basin. Nhân chứng nhắc suối khi kể vụ nước lũ tràn đường. [Nghị quyết 119](https://storage-vnportal.vnpt.vn/sla-ubnd/sitefolders/root/4858/nq-so-119.pdf#page=14) · [Dân trí](https://dantri.com.vn/doi-song/hanh-dong-dut-khoat-cua-nguoi-hung-o-son-la-cuu-nguoi-bi-nuoc-lu-cuon-20250728083942996.htm) | Từ 6 ứng viên còn `4121027490` |
| Huổi Sài, Chiềng Sơ | Huổi Sài gồm Huổi Hịa và hai bản Sài Lương cũ. Ba điểm địa danh này nằm cùng basin. Người dân kể nước lũ đã về lúc 21:00. [Nghị quyết 134](https://dulieuphapluat.vn/van-ban/bo-may-hanh-chinh-van-ban/nghi-quyet-134nq-hdnd-nam-2022-ve-sap-nhap-va-dat-ten-ban-thon-tieu-khu-to-dan-pho-tren-dia-ban-tinh-son-la-dot-5-1130304.html) · [Sơn La TV](https://sonlatv.vn/huoi-sai-sau-con-lu-28997.html) | Từ 6 ứng viên còn `4121027490` |

Hai điểm Huổi Mé từ Quyết định 241 lệch khoảng một độ kinh khi chuyển
theo thông số VN-2000 ghi trong bảng. Hồ sơ giữ các điểm đó để truy vết và
loại chúng khỏi danh sách dùng để khoanh basin.
[Danh mục địa danh](https://luatminhkhue.vn/van-ban/thong-tu-so-45-2013-tt-btnmt.aspx) ·
[Quyết định 241, dòng 436](https://thuvienphapluat.vn/van-ban/Tai-nguyen-Moi-truong/Quyet-dinh-241-QD-UBND-2025-Danh-muc-nguon-nuoc-noi-tinh-nguon-nuoc-mat-Son-La-641892.aspx)

Cả hai hồ sơ vẫn ở trạng thái `unverified` vì cần vị trí nước lũ thực tế.
Hai địa điểm thuộc cùng đợt và đang cùng chỉ về một basin. Khi chia tập
hiệu chỉnh, giữ toàn bộ hồ sơ cùng mã đợt mưa trong một tập. Khoảng vắng
tin báo giữ là `unlabeled`.

Chạy lại đối chiếu khi Trino đã bật và các snapshot còn được giữ.

```bash
.venv/bin/python -m tools.calibration.review_sites \
  docs/calibration/son-la-site-references-2025-07-26.json \
  --output /tmp/son-la-site-overlay-2025-07-26.json
```

[Mã đối chiếu](../../tools/calibration/review_sites.py) ·
[Điểm gốc và nguồn](son-la-site-references-2025-07-26.json) ·
[Kết quả đối chiếu](son-la-site-overlay-2025-07-26.json)

Đợt này giúp phát hiện một điều kiện loại mẫu trong Policy A. Nếu muốn
dùng đợt cho hiệu chỉnh, cần xác minh vị trí lũ và kiểm chứng cách nhận
diện khoảng ngắt mưa với chuỗi tái phân tích. Cả 1.969 dòng CURRENT 3 giờ
hiện chưa có đủ cặp mưa dư và runoff.
