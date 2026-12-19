# Live Simulation cho FloodLakeKG tại Sơn La

Ngày 18/12/2026 · Đặc tả đề xuất để triển khai và nghiệm thu.

## Nhu cầu

Trình diễn vào tháng 12 hoặc khi trời không mưa. Người xem cần thấy một bản tin làm thay đổi màu lưu vực, xem căn cứ thượng nguồn, truy ra đối tượng phơi nhiễm và so sánh tuyến đường ở đúng mốc. Thí nghiệm kiểm tra hoạt động của phần mềm. Các ngưỡng giả định không có giá trị cảnh báo lũ thực tế.

Người điều khiển chọn trên bản đồ một hoặc nhiều lưu vực thuộc tập 179 lưu vực Sơn La, mốc đầu, lượng mưa từng giờ, tốc độ phát và các mốc cần tính tác động. Có thể bắt đầu, tạm dừng, bước từng giờ, tiếp tục, dừng, xem lại kết quả đã lưu và dọn từng phiên. Mỗi phiên cố định cấu hình và bộ dữ liệu nền. Đổi kịch bản tạo phiên mới.

| Chế độ | Mưa và tham chiếu | Cách nhận biết |
| --- | --- | --- |
| Live | Số liệu nguồn. Quy tắc PDIR-Now tháng 6–9 khi đủ điều kiện | operational |
| Historical Replay | Phiên hồi cứu gắn sự kiện đã lưu | retrospective |
| Live Simulation | Mưa tự tạo theo lưu vực hoặc bản sao mưa PDIR thực với ngưỡng giả định | simulation và simulation_id |

Mặc định tắt tính năng. Khi bật, mọi màn hình, thẻ tác động, đồ thị và tuyến đường của phiên phải có nhãn **MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH** và ghi nguồn mưa. Không gửi cảnh báo ra ngoài, không mở phiên Tomorrow.io, không dùng làm hướng dẫn sơ tán thực tế.

## Hành vi bắt buộc

- Ưu tiên kịch bản tổng hợp có thể lặp lại, kể cả khi nguồn mưa gián đoạn. Tùy chọn thứ hai sao chép dữ liệu PDIR đã tổng hợp để thử tác động của ngưỡng. Không đổi nguồn thành GSMaP hoặc thay số liệu thiếu bằng 0.
- Dùng Kafka, worker Python, Redis, SSE, hai DAG Gold, Neo4j, API và web hiện có. Mưa giả lập vào sau bước ô lưới → lưu vực. Phạm vi kiểm thử này không bao gồm tải vệ tinh, giải mã raster và tính trọng số ô lưới.
- Dùng CN II thực, cùng hàm tính mưa dư và cùng quy tắc đếm tín hiệu Live. Mưa 1/3/6 giờ là một tín hiệu. Mưa dư 3 giờ là tín hiệu thứ hai. Thiếu CN, lịch sử, độ phủ hoặc graph phải hiện lý do.
- Tách topic Kafka, nhóm đọc, khóa Redis, sự kiện SSE, đầu ra và bộ nhớ đệm theo phiên. Cấm ghi mưa giả vào Raw, Bronze, Silver, bảng ngưỡng đã hiệu chỉnh và Neo4j. Giữ thông tin đủ dựng lại kịch bản ở Meta.
- Lưu Assessment và ba bảng Impact theo mốc được chọn, ghi audit và manifest. Không cho phép công bố Impact từ một tập lưu vực con. Kết quả tính chậm không chặn tua mưa và không được gắn vào giờ khác.
- Tác động dùng cả mạng, xét trực tiếp và một bước hạ lưu theo chính sách hiện hành. Mưa thượng nguồn là bằng chứng hỗ trợ. Không mặc định đường bị ngập, cơ sở mất khả năng tiếp cận hay lưu vực hạ lưu có lũ.
- Chuẩn bị trước một phiên đã công bố để trình diễn phần tác động nếu lượt tính mới chưa xong. Hiển thị rõ đó là phiên đã lưu.

## Tài liệu nền

- [Quy tắc Live hiện có](../../calibration/son-la-live-method-20261217.md)
- [Luồng Kafka, Redis và Gold](../../runbooks/live_grid_weather.md)
- [Hợp đồng dữ liệu](../../schema_contract/data.md)
- [Kế hoạch triển khai](../plans/2026-12-18-live-simulation.vi.md)
