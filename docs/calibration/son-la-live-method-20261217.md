# Phương pháp Live thử nghiệm chốt ngày 17/12/2026

Phạm vi là 179 basin HydroBASINS cấp 12 trong cấu hình Sơn La. Quy tắc
đánh giá được chốt cho bản thử nghiệm và dùng ngưỡng đúng nguồn, mùa,
cửa sổ, phiên bản lưới và cấu hình SCS–CN.

## Quy tắc Live

1. Dùng một nguồn mưa nhất quán cho các cửa sổ 1, 3 và 6 giờ. Đọc
   GSMaP NOW để theo dõi thời tiết khi nguồn còn mới. Khung đánh giá
   thử nghiệm dùng **PDIR‑Now** trong tháng 6–9 theo giờ Việt Nam, vì
   bộ ngưỡng cùng nguồn này đã có. Các giờ dùng GSMaP NOW, hồ sơ mưa
   trộn nguồn hoặc các tháng khác cần bộ tham chiếu tương ứng.
2. Đánh dấu tín hiệu mưa khi ít nhất một trong ba cửa sổ chạm hoặc
   vượt **P99** của basin. Đánh dấu tín hiệu mưa dư khi mưa dư 3 giờ
   từ **SCS–CN, CN II, khoảng khô 5 giờ** chạm hoặc vượt **P95**.
   Tín hiệu mưa gộp ba cửa sổ bằng OR và chỉ tính một lần. Mưa dư
   cùng dùng chuỗi mưa PDIR‑Now, nên hai tín hiệu có tương quan.
3. Hai tín hiệu vượt thì **Ưu tiên rà soát**. Một tín hiệu vượt thì
   **Theo dõi**. Hai tín hiệu hợp lệ đều dưới ngưỡng thì **Không gắn cờ**.
   Nếu thiếu một tín hiệu, hiển thị trạng thái thiếu cùng kết quả có
   thể rút ra từ tín hiệu còn lại. Nếu chưa có tham chiếu phù hợp, đưa
   ra trạng thái **Chưa có ngưỡng áp dụng**. Bộ hiện tại có P99 mưa trên
   179 basin và P95 mưa dư trên 107 basin.
4. Hiển thị riêng **Bằng chứng thượng nguồn trực tiếp** từ KG `FLOWS_TO`,
   kèm ID basin nguồn, cửa sổ mưa và giờ vượt P99. Phép thử offline
   dùng lookback 3 giờ để chọn bằng chứng cho người đọc. Khoảng này
   chưa được hiệu chỉnh thành thời gian truyền lũ. GFS/IFS dùng như
   dữ liệu dự báo tham khảo. Kết quả chủ động nâng mức từ thượng
   nguồn cần kiểm chứng ngoài ca phát triển.

Grid worker chạy thử nghiệm trên mưa PDIR‑Now theo giờ, lấy tối đa
48 giờ cho SCS–CN. Các giờ chưa có trong Redis có thể lấy từ snapshot
Silver đã audit, cùng lưới, sản phẩm, phiên bản basin và mốc khả dụng.
Worker đọc CN II từ snapshot đã ghim trong bộ ngưỡng và đọc các cạnh
`FLOWS_TO` từ một phiên bản graph `READY` cùng phạm vi basin. Kết quả
lưu tạm trong Redis theo phạm vi. Nếu giờ cũ đến muộn, worker tính lại
mốc gần nhất còn hiệu lực và phát revision mới cho trình duyệt qua SSE.

API ghi kèm giờ kết thúc cửa sổ, giờ nguồn khả dụng ghi nhận, giờ
collector phát hiện, giờ công bố, phiên bản ngưỡng, graph và các
snapshot sử dụng. `PARTIAL` thể hiện chỉ có một tín hiệu đủ điều kiện
so ngưỡng. Nếu tín hiệu đó dưới ngưỡng, kết quả là **Chưa phân loại**.
Thẻ Live hiển thị kết quả thử nghiệm theo lưu vực được chọn.
Gold Impact và định tuyến dùng release Gold. Historical Replay
tiếp tục tra theo release lịch sử đã ghim.
[Kết quả ngưỡng và phép thử thượng nguồn](son-la-live-rainy-reference-20261216.md).

DAG `gold_basin_scs_cn_reference` có chế độ `publish_live_pdir_trial`
để lưu phiên bản P99 mưa và P95 mưa dư thử nghiệm, thống kê mẫu và
provenance vào Iceberg. Bộ PDIR mang loại `live_pdir_experimental_v1`.
[Hướng dẫn chạy](../../src/flashflood_data/pipelines/gold_scs_cn_reference/README.md).

## Dùng được gì trong ngày 17/12/2026

| Nguồn / thành phần | Kiểm tra | Giá trị dùng ngay |
| --- | --- | --- |
| PDIR‑Now | Snapshot Silver đã audit `3985658356965297812` có 179 basin, giờ hiệu lực mới nhất 23:00 ngày 16/12 UTC+7. Kho CHRS trả gzip hợp lệ cho ba giờ gần nhất đã thử, đến cửa sổ kết thúc 14:00 ngày 17/12. | Nguồn mưa có thể bổ sung hiện trạng trong ngày. |
| GSMaP NOW | Cùng snapshot Silver có 179 basin, giờ hiệu lực mới nhất 00:00 ngày 17/12 UTC+7. HTTPS dự phòng trả 200 cho file bắt đầu 06 UTC (13:00 UTC+7); file bắt đầu 07 UTC trả 404 ở thời điểm thử. | Mưa quan sát gần hiện tại khi kích hoạt đường tải đúng cấu hình. Cần lịch sử chính Gauge NOW để hiệu chỉnh. |
| GFS SSRUN | Giờ hiệu lực dự báo cuối trên snapshot là 07:00 ngày 17/12 UTC+7. | Tham khảo lịch sử gần đây, cần cycle mới cho dự báo buổi chiều. |
| Grid streaming và Gold Live | Lúc kiểm tra, các source được cấu hình giao quyền tải cho grid collector, nhưng ba service grid collector/worker/archive không chạy. Silver incremental vẫn thành công theo lịch. API Live chưa trả release Gold operational. | Giải thích vì sao UI còn dùng số liệu tối qua. Cấu hình bật lại các dịch vụ được ghi trong [runbook grid](../runbooks/live_grid_weather.md). |
| Bộ tham chiếu tháng 12 | Silver có chuỗi ERA5-Land tháng 12 năm 2020–2025, nhưng PDIR‑Now và Gauge NOW trong tháng 12 chỉ có dữ liệu 2026 ở snapshot đã audit. Lấy mẫu tám object PDIR tháng 12 các năm 2022–2025 đều tải được, trung bình 4,21 MB/object. | Có thể bắt đầu chuẩn bị số liệu tháng 12 từ PDIR. Chưa có bộ ngưỡng tháng 12 đủ điều kiện áp dụng. ERA5-Land dùng đối chiếu ngoại tuyến theo hồ sơ riêng. |

Nguồn công khai dùng để thử [kho PDIR‑Now theo giờ của CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow1hourly/) và [máy chủ GSMaP NOW dự phòng](https://ghrsst.jaxa.jp/nrt/gsmap/rainmap/).

Đã dùng công cụ QA ngoại tuyến để kéo bảy lát PDIR ngày 17/12, từ cửa
sổ kết thúc lúc 08:00 đến 14:00 UTC+7. Kết quả có 1.253/1.253 giá
trị hợp lệ (7 giờ × 179 basin), xử lý khoảng 32 giây. Tại 14:00, cả
179 basin có đủ tổng mưa 1/3/6 giờ và giá trị đều bằng 0 mm. Kết quả
lưu vào Parquet QA để kiểm tra độ phủ và phép tổng hợp, chưa phải
release trên dashboard.
[Biên nhận QA](../../dataset/qa/weather_calibration/live-readiness-20261217/pdir_now/2026/live_readiness_pdir_20261217T0000.json)

Pilot một bộ tháng 12 cho PDIR với hai năm fit 2022–2023 và một năm
giữ riêng 2024 cần khoảng 2.232 file giờ, thêm giờ khởi tạo cho CN và
các cửa sổ. Mẫu tải cho thấy khoảng 9,4 GB dữ liệu nén; chưa kiểm
kê được từng giờ của cả ba tháng. Cần chạy thêm kiểm tra độ phủ,
phân vị dương và ổn định, tải gắn cờ, rồi đối chiếu các sự kiện
có nhãn nếu có. Dữ liệu sẵn để tải và policy đã kiểm chứng là hai
mốc nghiệm thu khác nhau.

## Kịch bản báo cáo

- **Live hôm nay** cho thấy thời tiết gần hiện tại khi nguồn được
  cập nhật, độ phủ và giờ nhận. Mức ưu tiên tháng 12 hiển thị trạng
  thái chưa có ngưỡng áp dụng.
- **Đối chiếu phương pháp** dùng kết quả PDIR‑Now tháng 7/2025 và
  thống kê tải gắn cờ mùa 2024. Báo rõ kết quả ca lũ hồi cứu dùng giờ
  hiệu lực PDIR từ archive, chưa kiểm chứng được thời gian công bố
  lịch sử. Lượt gắn cờ trong 2024 là số liệu tải vận hành.

## Kiểm thử luồng dashboard với ca 26–28/07/2025

Phát 72 giờ từ Parquet PDIR đã đối soát qua grid worker và Redis tách
riêng, sau đó mở lớp **Nguy cơ thử nghiệm** trên dashboard. Tổng
12.888 basin–giờ gồm 9 lượt **Ưu tiên rà soát**, 474 lượt **Theo dõi**,
5.914 lượt **Không gắn cờ** và 6.491 lượt **Chưa phân loại**. Tại lưu
vực ứng viên `4121027490`, cả ba mốc 20:00, 21:00 và 22:00 ngày 26/07
đạt **Theo dõi**.

Lượt kiểm thử dùng bộ ngưỡng từ Iceberg, 150 cạnh trực tiếp của graph
Neo4j và một bộ đánh giá đủ 179 lưu vực ở bước chuẩn bị Gold. Receipt
lặp được bỏ qua và giờ đến muộn tạo revision mới ở đúng mốc đang xem.
Độ trễ phát hành lịch sử của nhà cung cấp chưa xác định, nên các phép
đo thời gian xử lý dùng giờ nhận mô phỏng. Ca lịch sử được phục vụ qua
lớp mô phỏng. Gold Live dùng mốc đang hiệu lực trong mùa áp dụng.
[Mở mô phỏng và chạy lại](../runbooks/live_grid_weather.md).
