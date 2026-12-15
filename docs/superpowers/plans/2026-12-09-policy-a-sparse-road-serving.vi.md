# Policy A và phục dựng trạng thái đường theo release

**Mục tiêu** là áp dụng Policy A cho cửa sổ CURRENT 3 giờ và kiểm tra trạng thái của mỗi chiều đường khi Gold chỉ lưu các ngoại lệ.

**Thiết kế** dùng bảng Assessment hiện tại, bộ ngưỡng có phiên bản và một adapter cho Impact. API ghim đúng topology, travel profile, bảng ngoại lệ và coverage của release đã công bố.

**Đặc tả** ở [kế hoạch Policy A](../../FloodLakeKG_Threshold_Calibration_and_Decision_Policy_Plan.md) và [thiết kế Gold Impact v1.1](<../../FloodLakeKG_Gold_Impact_Design_and_Implementation_Plan (1).md>).

- [x] Kiểm thử các tổ hợp vượt ngưỡng, thiếu tín hiệu, nguồn khác và thời kỳ tham chiếu chồng lấn. Nạp bộ ngưỡng chỉ khi được cấu hình, ghim checksum trong kế hoạch và ghi kết quả vào các cột sẵn có của Assessment.
- [x] Chuẩn hóa dữ liệu Impact qua adapter. Dùng quan hệ KG trực tiếp cho `MONITOR` và `PRIORITY_REVIEW`, mở rộng một bước hạ lưu cho `PRIORITY_REVIEW`. Chỉ dùng kết quả đã kiểm chứng và đủ dữ liệu để xác lập điều kiện đi qua.
- [x] Đọc Iceberg theo snapshot trong manifest, kiểm SHA-256 coverage, đối chiếu khóa cạnh × chiều × phương tiện, ưu tiên thông tin đóng đường rồi đến tín hiệu nguy cơ và trạng thái thiếu dữ liệu. Kiểm thử phục dựng cả trường hợp không có dòng Gold cho hướng đủ điều kiện và trường hợp toàn mạng ở quy mô 401.685 chiều.
- [x] Chạy test Assessment, Impact, serving, kiểm diff và cập nhật hướng dẫn cấu hình bộ ngưỡng cùng cách gọi API.

Kiểm tra trên một release hồi cứu đã công bố của lakehouse trả về đủ 401.685
chiều của profile ô tô. Release lịch sử có tất cả chiều ở trạng thái
`EXCLUDED_UNKNOWN`. Bộ test có dữ liệu giả lập cho ba trạng thái còn lại và
kiểm tra giữ đúng snapshot khi bảng hiện tại đã đổi. Ngưỡng đã hiệu chỉnh cho
Sơn La là đầu vào riêng để kích hoạt Policy A.
