# So sánh cách chia mùa cho P99 mưa và Policy A

- Ghim lại các snapshot của phép thử Policy A. Tính các cửa sổ tháng 6–9
  theo giờ Sơn La, đọc thêm bảy ngày để khởi tạo. Dùng cùng bộ chọn revision
  và tính riêng hồ sơ ERA5-Land đủ điều kiện.
- Fit trên 2022–2023, so trên 2024, đóng băng đề xuất rồi kiểm tra 2025.
  Cố định P99 cho mưa 1/3/6 giờ và P95/P95 cho Policy A 3 giờ để phép thử
  chỉ thay đổi cách nhóm tháng.
- So gộp 6–9, tách tháng 6, tách tháng 9 và tách cả hai. Đếm đủ mẫu và
  số đợt độc lập, kiểm tra độ ổn định khi giữ riêng mỗi năm tham chiếu,
  rồi so tải theo dõi và độ phủ trên cùng tập giờ.
- Xuất CSV so sánh và CSV chi tiết theo basin. JSON ghim các phiên bản,
  ghi cách chọn, số liệu 2024 và kiểm tra 2025. Phép thử chạy offline.
