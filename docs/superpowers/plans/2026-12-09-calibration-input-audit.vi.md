# Kiểm kê đầu vào hiệu chỉnh ngưỡng Sơn La

**Mục tiêu** là tạo hồ sơ kiểm kê chạy lại được trước khi chọn ngưỡng mưa dư và runoff 3 giờ.

**Thiết kế** dùng một công cụ chỉ đọc Trino để ghim các snapshot Iceberg, lấy kết quả CURRENT 3h đã audit, đối chiếu sự kiện Silver và xuất JSON. Hồ sơ tìm thêm nguồn chỉ giữ bằng chứng và tình trạng cần xác minh.

**Đặc tả** [kế hoạch hiệu chỉnh Policy A và B](../../FloodLakeKG_Threshold_Calibration_and_Decision_Policy_Plan.md).

- [x] Tạo `tools/calibration/inventory.py` để đếm coverage theo bản cấu hình, kiểm riêng thời gian, loại lũ, nguồn và liên kết basin của từng sự kiện. Dùng test để bảo đảm xã/bản chưa định vị, mốc giờ rộng và thiếu tín hiệu không được tính thành mẫu kiểm chứng.
- [x] Chạy công cụ trên lakehouse, lưu JSON kèm snapshot ID và query ID. Trích năm sự kiện từ PDF người dùng gửi, đối chiếu Weather cho hai trận trong giai đoạn hiện tại và lưu các nguồn công khai bổ sung.
- [x] Ghi quy trình chạy lại, lý do nhận/loại mẫu và điều kiện để bước hiệu chỉnh có thể chạy. Giữ bộ ngưỡng tắt vì Gold hiện có sáu giờ đích và chưa có hồ sơ Silver đủ điều kiện.
- [x] Đối chiếu đợt 26–27/07/2025 trên các basin đã liên kết với đúng ba revision Silver. Truy nguồn URL lịch sử nằm trong metadata gốc, lưu thời gian và địa điểm có bằng chứng, gom ba hồ sơ vào một đợt và giữ trạng thái chưa có nhãn cho các cửa sổ khác.
