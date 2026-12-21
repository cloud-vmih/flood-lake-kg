# Minh chứng nghiệm thu dashboard Sơn La

Kiểm tra ngày 21/12/2026 trên Chrome. Mọi giờ trong bảng dùng UTC+7. Phần phát lại đọc dữ liệu đã công bố trên lakehouse, qua tài khoản OIDC của chuyên viên và cán bộ. Màn người dân được mở khi chưa đăng nhập.

## Phát lại lịch sử

Phiên từ 19:00 ngày 26/07 đến 06:00 ngày 27/07/2025 có 12 mốc, mỗi mốc có một tham chiếu CURRENT. Các ảnh dùng mốc **03:00 ngày 27/07/2025**, cửa sổ 3 giờ và phạm vi 179 lưu vực. [ID phiên, release và số liệu đối chiếu](replay.json)

| Màn hình | Kết quả đối chiếu | Minh chứng |
| --- | --- | --- |
| Chuyên viên · Tác động và KG | Lưu vực `4120068000` có 10 nút và 9 quan hệ trong đồ thị. Lọc **Đoạn đường** trên bản đồ giữ 4 nút đường và 1 nút lưu vực đang xem. | [Bộ lọc KG](01-chuyen-vien-kg-loc-doan-duong.png) |
| Cán bộ · Tổng hợp nguy cơ | Lọc **Ưu tiên rà soát** hiển thị 78/179 lưu vực. Chú giải toàn tỉnh giữ 78 ưu tiên, 17 theo dõi, 78 không gắn cờ và 6 thiếu dữ liệu. | [Bản đồ khi lọc](02-can-bo-loc-luu-vuc-uu-tien.png) |
| Cán bộ · Điều phối di chuyển | Tuyến chính từ Xốp Cộp đến Bệnh viện Đa khoa khu vực Phù Yên dài 180,2 km, ETA 247,2 phút. Tuyến có 59,6% mặt nhựa, 2,3% bê tông và 83,8% chiều dài đã xác định đi qua vùng núi. | [Thẻ tuyến](03-can-bo-the-tuyen.png) · [Độ phủ và cách tính](04-can-bo-do-phu-tuyen.png) |
| Người dân · Tra cứu trên điện thoại | Tìm Chiềng Sơ ra lưu vực `4121025390`, mức **Cần chú ý**, mưa 3 giờ 20,21 mm và đúng giờ đánh giá. Chiều rộng trình duyệt 390 px. | [Tra cứu Chiềng Sơ](05-nguoi-dan-tra-cuu-di-dong.png) |

Mặt đường OpenStreetMap có dữ liệu trên khoảng 62% chiều dài tuyến chính. Con số dốc lên 72,4% trong thẻ là giá trị P95 lớn nhất của một đoạn theo chiều đi, ước tính từ DEM. Phần mô tả độ phủ nằm trong mục thu gọn của tuyến.

## Mô phỏng mưa tự tạo

Dùng lưu vực `4121024750`, giả định nền khô 48 giờ và bộ ngưỡng `demo-dec-v1`. API tạo phiên, worker xử lý qua Kafka và lưu ba revision vào Redis mô phỏng. Trên dashboard đã mở lại từng revision bằng bộ chọn **Mốc mô phỏng**. Hai chức năng KG và định tuyến được đối chiếu với bản phát lại ở trên. Lượt mô phỏng này chỉ kiểm chứng luồng mưa và phân loại, cấu hình công bố Gold được tắt khi chạy. [Thông số, ID phiên và từng revision](simulation.json)

| Mốc ngày 18/12/2026 | Mưa 1 giờ | Mưa dư 3 giờ | Mức của lưu vực | Minh chứng |
| --- | ---: | ---: | --- | --- |
| 08:00 | 0 mm | 0 mm | Không gắn cờ | [Mốc 1](06-mo-phong-moc-1.png) |
| 09:00 | 3 mm | 0 mm | Theo dõi | [Mốc 2](06-mo-phong-moc-2.png) |
| 10:00 | 75 mm | 27,242 mm | Ưu tiên rà soát | [Mốc 3](06-mo-phong-moc-3.png) |

Mỗi revision có 179 bản ghi lưu vực và giao diện ghi **MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH**. Kết quả này phục vụ trình diễn và nghiệm thu kỹ thuật phần mềm.

## Chạy lại

1. Mở phiên 12 giờ theo [runbook phát lại](../../runbooks/historical-replay.md), chọn mốc 03:00 rồi dùng [các tài khoản theo vai trò](../../runbooks/dashboard-access.vi.md#mở-dashboard-đăng-nhập-local-để-dùng-thử) để đối chiếu các mục trên.
2. Chạy [kịch bản mô phỏng ba giờ](../../runbooks/live_simulation.vi.md#2-kịch-bản-trình-diễn-ba-giờ) với `LIVE_SIMULATION_GOLD_ENABLED=false` và không chọn giờ tính tác động. Mỗi lượt mới được cấp ID phiên và revision riêng.
