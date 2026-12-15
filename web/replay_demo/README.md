# Historical Replay Sơn La

Demo tái dựng đợt lũ 26–27/07/2025. Timeline hiển thị 96 mốc giờ từ
25 đến 28/07 theo giờ Việt Nam. Ba hồ sơ đã duyệt mô tả địa bàn
Chiềng Sơ, Sông Mã và Sốp Cộp. Vị trí liên quan lấy từ liên kết hành
chính trong Silver.

## Chạy tại máy local

Chạy từ thư mục gốc với môi trường Python của project và Trino đang chạy.

```bash
.venv/bin/python -m tools.replay_demo.build
.venv/bin/python -m tools.replay_demo.server
```

Mở <http://127.0.0.1:8098/>. Nếu cổng bận, thêm `--port 8099` vào lệnh
server. Trình duyệt chạy giao diện và API từ cùng một server localhost.
Sau khi đã có file bundle, lệnh server chỉ cần Python và file local.

Để xem dự báo phút trong cùng dashboard, bật
`docker compose --profile live up -d --wait live-api` rồi chọn **Live**
ở thanh trên. Tab nhúng biểu đồ Sơn La từ Live API cổng 8092. Quay về
**Phát lại** sẽ giữ lưu vực và mốc lịch sử đã chọn. Việc mở tab Live chỉ
đọc forecast đã có và không mở phiên theo dõi.

Lệnh build dùng `docker compose exec -T trino` để đọc snapshot Iceberg.
Nó xuất `dataset/replay_demo/replay.json`, được gitignore theo thư mục
`dataset/`. Có thể chạy trong lúc backfill Silver. Build lại sẽ lấy snapshot
hiện hành, nên hãy giữ file cũ khi cần phát lại đúng phiên bản đã báo cáo.
Để ghim file riêng, dùng `build --output <path>` và `server --bundle <path>`.

## Trong demo

- Play, tua hoặc bước từng giờ. Bản đồ, biểu đồ, lớp phơi nhiễm và tuyến
  dùng cùng slot. Giờ trong UI là UTC+7.
- Mở **Khi nào được gắn cờ?** dưới bản đồ để xem ngưỡng và cách đọc từng
  mức ưu tiên. Mục **Lớp phủ** cho bật/tắt tên huyện cũ theo GADM 4.1 và
  tên xã/phường theo dữ liệu Sơn La 2025. Phóng to để hiện thêm nhãn xã.
- Khí tượng từ ERA5-Land trong Bronze, tổng hợp bằng trọng số grid–basin
  trong Silver. Mưa và surface runoff về lượng theo giờ qua sai phân
  accumulation. Độ ẩm đất 0–7 cm hiển thị kèm nguồn. Slot có độ phủ thấp
  giữ giá trị thiếu.
- Batch tính mưa dư SCS–CN theo đợt, dùng CN II cố định và cửa sổ đánh giá
  3 giờ. Mưa dư và runoff dùng hai ngưỡng thử nghiệm riêng (8 mm và 3 mm).
  Cấu hình thử nghiệm xác định khoảng khô bằng sáu giờ liên tục có mưa
  không quá 0,1 mm/giờ. Lượng mưa nhỏ vẫn được giữ trong chuỗi khí tượng.
  Bản đồ hiển thị mức ưu tiên rà soát. Tham số chưa được hiệu chỉnh để
  đánh giá năng lực cảnh báo. Dữ liệu dùng trạng thái lịch sử ERA5-Land.
- Lớp phơi nhiễm đọc dân số, cơ sở và đường từ các snapshot Silver,
  có năm hoặc phiên bản trong UI. Chiều dài tuyến phơi nhiễm là độ dài
  các cạnh gặp basin có tín hiệu, còn chiều dài thiếu dữ liệu hiển thị
  riêng. Hai tuyến theo cùng graph và thời điểm. Phạm vi route là mạng
  con giao 21 basin liên quan đến hồ sơ lũ.

## File chính

| File | Vai trò |
| --- | --- |
| `tools/replay_demo/build.py` | Ghim snapshot, lấy bằng chứng sự kiện, khí tượng, topology, hạ tầng và tạo bundle. |
| `tools/replay_demo/labels.py` | Đặt nhãn huyện và xã bên trong phần ranh giới giao vùng nghiên cứu. |
| `tools/replay_demo/weather.py` | Chuẩn hóa ERA5 và trọng số theo ô lưới. |
| `tools/replay_demo/assessment.py` | Tính trạng thái đợt, mưa dư và kết quả 3 giờ. |
| `tools/replay_demo/routing.py` | Tính baseline và risk-aware route trên road graph đã xuất. |
| `tools/replay_demo/server.py` | Phục vụ API và giao diện dựa trên bundle local. |
| `web/replay_demo/static/` | Giao diện map, timeline, phân tích basin, phơi nhiễm và so sánh tuyến. |

Kiểm tra logic cục bộ bằng `.venv/bin/pytest -q tests/unit/test_replay_demo_*.py`.
