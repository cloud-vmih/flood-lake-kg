# Độ phủ GFM trên bảy đợt lũ Sơn La

Rà soát ngày 17/12/2026 làm cơ sở đánh giá khả năng dùng radar cho
khóa luận. Chọn bảy đợt đã có đầu mối về thời gian và địa danh, từ
06/08/2020 đến 27/07/2025. Danh sách được chọn theo hồ sơ sẵn có,
chưa phải danh mục đầy đủ các trận lũ ở Sơn La.
[Hồ sơ hiệu chỉnh](README.md#nguồn-bổ-sung-ưu-tiên) · [Hồ sơ 2022–2024](son-la-live-event-review-2022-2024.md).

## Kết quả

STAC trả 39 item giao bbox của ít nhất một phạm vi tìm kiếm theo từng
đợt. Sau khi cắt raster theo vùng nghiên cứu và áp lớp loại trừ, tám
item có pixel phân loại được, phủ từ 2,99% đến 6,97% diện tích của
vùng tương ứng theo tỷ lệ tâm pixel. Hai trong bảy đợt có cảnh phân
loại được ngay trong cửa sổ sàng lọc, năm trong bảy nếu mở thêm 24 giờ
và sáu trong bảy nếu mở thêm 72 giờ. Một đợt có pixel ngập do GFM
đánh dấu trong vùng đã kiểm tra.

| Đợt và phạm vi cắt | Cửa sổ tìm kiếm ban đầu, giờ Việt Nam | Cảnh hữu dụng đầu tiên | Độ phủ hợp lệ của cảnh đầu tiên | Pixel ngập lớn nhất trong một cảnh |
| --- | --- | --- | ---: | ---: |
| 06/08/2020, hai xã cũ Mường Khoa và Tạ Khoa | 06/08 16:00 đến 07/08 00:00 | 07/08 18:06 | 6,97% | 0 |
| 24–25/08/2021, xã cũ Nậm Păm | 24/08 00:00 đến 26/08 00:00 | 26/08 18:06 | 2,99% | 0 |
| 16/09/2022, Nậm Păm và Ít Ong | 16/09 00:00 đến 17/09 00:00 | 17/09 05:59 | 3,42% | 0 |
| 22–24/07/2024, xã cũ Chiềng Nơi | 22/07 00:00 đến 25/07 00:00 | Chưa có trong phạm vi rà soát | — | — |
| 06–08/09/2024, xã Ngọc Chiến | 06/09 00:00 đến 09/09 00:00 | 08/09 18:14 | 4,26% | 0 |
| Sáng 16/09/2024, xã cũ Chiềng Khoong | 16/09 00:00 đến 16/09 12:00 | 18/09 05:59 | 3,46% | 0 |
| 26–27/07/2025, Sông Mã, basin ứng viên `4121027490` | 26/07 20:00 đến 27/07 07:00 | 27/07 05:59 | 5,53% | 140 |

Các cửa sổ nhiều giờ hoặc nhiều ngày dùng để tìm cảnh khi hồ sơ chỉ
nêu đợt mưa. Cảnh nằm trong cửa sổ vẫn có thể cách giờ lũ tại từng bản
nhiều giờ. Số 0 trong bảng nghĩa là GFM không đánh dấu pixel ngập
trong phần ảnh phân loại được của các cảnh đã đọc. Những phần bị
loại trừ và các giờ giữa hai lần chụp cần giữ trạng thái chưa quan sát.
Vùng đánh dấu năm 2025 xấp xỉ 0,056 km² ở lưới 20 m, vẫn cần kiểm
chéo với vị trí xảy ra lũ tại từng bản.
[Ca Sông Mã và sản phẩm GFM](son-la-live-event-review-2025-07-26-28.md#ảnh-radar-để-đối-chiếu-phạm-vi-ngập).

## Cách kiểm tra lại

1. Lấy hợp polygon địa giới cũ từ
   `dataset/harmonized/admin/admin_commune_historical.geoparquet` theo tên
   xã trong bảng. Riêng ca Sông Mã lấy polygon basin `4121027490` từ
   `dataset/replay_demo/replay.json`, phiên bản `basin-0a49319fd6108824`.
2. Query collection `GFM` của [EODC STAC](https://catalogue.services.eodc.eu/collections/GFM)
   theo bbox mỗi polygon. Chuyển đầu cửa sổ sang UTC và tìm từ đầu cửa
   sổ đến 72 giờ sau cuối cửa sổ. Gộp theo item ID.
3. Đọc hai asset `ensemble_flood_extent` và `exclusion_mask` theo
   cửa sổ raster bao polygon. Chuyển polygon sang CRS asset. Dùng
   `geometry_window` với `boundless=True`, giá trị đệm 255, rồi áp
   `geometry_mask` để lấy pixel có tâm trong polygon.
4. Lọc pixel hợp lệ với `extent ∈ {0,1}` và `exclusion == 0`.
   Đếm pixel ngập với `extent == 1` trong tập hợp lệ. Chia số pixel
   hợp lệ cho tổng số pixel theo tâm trong polygon để tính độ phủ.
   Phân loại cảnh theo giờ chụp, dùng cuối khoảng để tách trong đợt,
   sau đợt tối đa 24 giờ và sau đợt tối đa 72 giờ.

| Ví dụ để kiểm tra | Item STAC |
| --- | --- |
| Bắc Yên, cảnh sau đợt | [07/08/2020 18:06](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20200807T110619_VV_AS020M_E054N018T3) |
| Ngọc Chiến, cảnh trong cửa sổ rộng | [08/09/2024 18:14](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20240908T111444_VV_AS020M_E054N018T3) |
| Sông Mã, cảnh có dấu hiệu ngập | [27/07/2025 05:59](https://catalogue.services.eodc.eu/collections/GFM/items/ENSEMBLE_FLOOD_20250726T225920_VV_AS020M_E051N018T3) |

## Hệ quả cho khóa luận

- Phân vùng ngập từ SAR có thể bắt đầu bằng tập nhãn ngoài khu vực,
  rồi kiểm thử chuyển miền trên Sơn La. Nhãn GFM là kết quả thuật toán
  trên ảnh, có thể dùng làm nhãn yếu ở vùng quan sát được. Bằng chứng
  hiện trường hoặc gán nhãn độc lập vẫn cần cho tập kiểm thử.
  [Sen1Floods11](https://openaccess.thecvf.com/content_CVPRW_2020/html/w11/Bonafilia_Sen1Floods11_A_Georeferenced_Dataset_to_Train_and_Test_Deep_Learning_CVPRW_2020_paper.html).
- Phương án CNN dự báo mưa ngắn hạn có thể học trên chuỗi mây và
  chuỗi mưa, với GFM đóng vai trò đối chiếu bổ sung sau khi đưa mưa
  dự báo qua SCS–CN. Với mô hình dự báo lũ trực tiếp, cần thu thêm
  các đợt có giờ và vị trí đủ chi tiết, rồi chia theo đợt thay vì chia
  các pixel hoặc lát cắt của cùng một trận.
