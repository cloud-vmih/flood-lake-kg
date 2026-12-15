# Chọn ngưỡng Policy A hồi cứu

Tính tín hiệu CURRENT 3 giờ từ snapshot Silver đã dùng cho thử nghiệm khoảng
khô. Ghim cấu hình hồi cứu 7 ngày, ngưỡng mưa nhỏ 0,20 mm/giờ và 0,80 mm/6
giờ cùng phiên bản CN. Dùng ERA5-Land cho phép thử này và giữ nguyên hồ sơ
nguồn, kể cả phần khởi tạo SCS–CN. [Kế hoạch chính](../../FloodLakeKG_Threshold_Calibration_and_Decision_Policy_Plan.md)

- [x] Dùng cùng bộ tính Gold để lưu các target tháng 7–8 năm 2022–2025. Chia
  theo năm. Tháng kề nhau dùng chung chuỗi, chỉ bắt đầu lại ở ranh giới giữa
  các năm. Ghi số giờ mất tín hiệu và không tái sử dụng bản chạy khác cấu hình.
- [x] Tính chính xác P90, P95, P97.5 và P99 riêng cho từng basin, signal và
  hồ sơ nguồn. So sánh toàn bộ giờ hợp lệ và giờ có mưa thuộc đợt đã khởi
  tạo. Đếm số đợt độc lập và tail. Ghi rõ độ phủ tối thiểu và trường hợp
  ngưỡng 0 hoặc thiếu bằng chứng.
- [x] So sánh 16 cặp phân vị mỗi cohort trên năm 2024. Nếu chưa đủ nhãn lũ
  đã xác minh, chọn bộ nghiên cứu theo độ phủ cùng cấu hình và độ ổn định
  ngưỡng, ghi số cờ và giờ chuyển mức. Không suy tỷ lệ phát hiện từ cửa sổ
  chưa có tin lũ. Giữ P95/P95 là quy tắc ưu tiên khi nhiều cặp có cùng độ
  phủ và độ ổn định tương đương.
- [x] Đóng băng JSON có phiên bản, thực thi trên năm 2025 và kiểm tra bằng
  hàm phân loại runtime. Lưu tỷ lệ phân loại, workload và kết quả chẩn đoán
  tại đợt 26–27/07. Nếu chưa đủ ground truth thì artifact giữ experimental
  và để trống đường dẫn ngưỡng chính thức.

[Kết quả và cách chạy lại](../../calibration/son-la-policy-a.md)
