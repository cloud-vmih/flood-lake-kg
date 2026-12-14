# Tình trạng pipeline Adaptive Streaming

**15/12/2026 · Pilot Sơn La**

Luồng mở phiên thủ công đã chạy đầu-cuối với dữ liệu Tomorrow.io thật.
Phiên tự động theo cờ ưu tiên đã được triển khai và kiểm thử với đợt lũ
lịch sử. Lịch tự động vẫn mặc định tắt, chờ nghiệm thu với bản đánh giá
Gold Live đủ điều kiện.

## Đối chiếu với kế hoạch

| Mốc | Kết quả hiện tại |
| --- | --- |
| **S0 · Nguồn dự báo** | Lấy được dự báo từng phút tại `sonla-pilot-01`, lưu vực `4120068000`. Phiên thực tế sau khi sửa collector có 6 lượt HTTP 200, cả 6 đã gửi thông báo sang Kafka. |
| **S1 · Phiên, hạn mức và dữ liệu gốc** | Có mở và đóng phiên bằng tay, lịch lấy dự báo, giới hạn lượt gọi, lưu phản hồi gốc trên MinIO và gửi lại sự kiện Kafka khi cần. Đã kiểm tra hạn mức khi API hết thời gian chờ và việc dừng lên lịch khi phiên đóng. |
| **S2 · Spark và Redis** | Spark kiểm tra dữ liệu, chuẩn hóa và phục vụ bản còn hiệu lực qua Redis. Bài thử phục hồi giữ đúng bản mới nhất khi bản cũ đến muộn và dựng lại cache với hạn dùng gốc. |
| **S3 · API và dashboard** | Dashboard Live chọn được lưu vực và điểm, hiển thị dự báo thật theo phút. Đã kiểm tra mưa dương, mưa bằng 0 và phút thiếu dữ liệu. Có mốc đo lúc biểu đồ vẽ xong. Mục tiêu 60 giây còn chờ đo với một lượt thật. |
| **S4 · Lưu lịch sử và nhật ký** | Airflow đã tự chạy trong môi trường thử, ghi 360 dòng Bronze và nhật ký 5 lượt gọi. Bài chạy lại cùng nhóm đọc Kafka ghi thêm 0 dòng. Lịch archive mặc định tắt. Nhật ký lượt gọi đã có trong Iceberg, còn lịch sử từng trạng thái phiên theo thiết kế vẫn nằm ở SQLite. |
| **S5 · Tự mở phiên và tổng hợp theo lưu vực** | Đã triển khai tự mở và đóng phiên theo đánh giá `CURRENT` 3 giờ. Bài phát lại Sơn La xác nhận mốc 02:00 ngày 27/07/2025 mở đúng một phiên, đọc lại không mở trùng và phiên hết hạn đúng giờ. Với phản hồi giả lập, bài thử ghi 60 mốc Bronze và 60 mốc Silver. |

## Phần còn lại

- **Nghiệm thu vận hành tự động.** Bật lịch trong môi trường thử. Khi Gold
  Live công bố cờ `PRIORITY_REVIEW` còn hiệu lực cho lưu vực đã cấu hình
  điểm, theo dấu cùng một phiên từ lúc tự mở đến lúc Tomorrow.io trả dữ liệu,
  biểu đồ cập nhật và Airflow lưu lịch sử. Đo thời gian từ phản hồi đến lúc
  hiển thị.
- **Đánh giá dự báo trước khi dùng cho Gold.** Các mẫu Sơn La đã rà có cường
  độ bằng 0 và chưa có số liệu mưa cùng vị trí, cùng phút để tính sai số.
  Cần dữ liệu đối chiếu và đánh giá độ đại diện của điểm lấy mẫu trong lưu
  vực trước khi dùng dự báo để tính tín hiệu hoặc đổi mức cảnh báo.

Dữ liệu mưa tại thời điểm hiện tại không phải điều kiện để chạy lại bài
kiểm thử kỹ thuật. Dùng một bản đánh giá Live đủ điều kiện để nghiệm thu
chuỗi tự động trên môi trường vận hành.

- [Kế hoạch Adaptive Streaming](FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)
- [Hướng dẫn pilot và các kết quả kiểm thử](tomorrow_pilot_manual.vi.md)
- [Bài thử phát lại Sơn La](../tools/smoke/tomorrow_adaptive_replay.py)
