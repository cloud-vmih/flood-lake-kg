# Bật, tắt và theo dõi FloodLakeKG

Chạy các lệnh từ thư mục gốc của repo. Bước bật nhóm tự khởi tạo cấu hình môi trường cần thiết. Bước tắt nhóm giữ container, volume và trạng thái pause của DAG.

| Nhóm | Bật | Tắt | Phạm vi |
| --- | --- | --- | --- |
| Nền | `make core-up` | `make core-down` | PostgreSQL, MinIO, Polaris và Airflow. Polaris bootstrap hoàn tất trước khi Airflow bắt đầu. |
| Dashboard | `make dashboard-up` | `make dashboard-down` | Trino, Neo4j và Redis dùng chung. Khi tắt chỉ dừng web, API và routing. |
| Live | `make live-up` | `make live-down` | Bật Airflow, Spark, Kafka, Redis và worker theo nguồn đã cấu hình. Khi tắt chỉ dừng worker và API của Live. |
| Mô phỏng | `make simulation-up` | `make simulation-down` | Kafka và dashboard dùng chung. Mô phỏng có Redis, API và worker riêng. Dispatcher chỉ chạy khi bật Gold mô phỏng. |
| Toàn bộ | `make stack-up` | `make stack-down` | Bật các dịch vụ cần cho demo theo cấu hình. Khi tắt dừng mọi profile, gồm CloudBeaver và Spark maintenance. |

`make core-down` từ chối dừng nền nếu vẫn có container phụ thuộc đang chạy. `make stack-down` dừng cả những dịch vụ dùng chung mà lệnh tắt một nhóm giữ lại.

Bật lưới thời tiết bằng `WEATHER_GRID_STREAM_SOURCES`, xem [quy trình Live](live_grid_weather.md). Một cấu hình bỏ trống để các worker grid tắt. `DASHBOARD_TOMORROW_ENABLED` điều khiển nhóm Tomorrow.io trong `live-up` và `stack-up`. Khi bật pilot, cấu hình thông tin truy cập theo tài liệu Live. Để bật mô phỏng, đặt `LIVE_SIMULATION_ENABLED=true` và `LIVE_SIMULATION_OPERATOR_TOKEN`. Bật thêm `LIVE_SIMULATION_GOLD_ENABLED=true` nếu cần công bố Gold trong môi trường thử. Xem [các điều kiện dữ liệu của mô phỏng](live_simulation.vi.md).

## Đọc trạng thái

Trong góc nhìn **Khí tượng thủy văn**, tab **DataOps** kiểm tra Trino, Airflow, Redis, Neo4j và API định tuyến. Tab cũng đọc lần chạy mới nhất trong audit lakehouse của toàn stack cùng tình trạng công bố Live và Replay theo địa bàn. Màn hình cập nhật mỗi phút khi mở và có nút **Làm mới**. Tài khoản nội bộ cần quyền `dataops.read`. Chế độ xem thử cục bộ có thể mở tab. Kiểm tra bật/tắt container, xung đột ghi và độ trễ Kafka bằng báo cáo vận hành bên dưới.

```bash
make ops-status
make ops-status OPS_HISTORY=/tmp/floodlakekg-operations.json
```

Báo cáo JSON gồm `checked_at` theo UTC, trạng thái từng thành phần và `reason_code`. Có các thông tin sau khi dịch vụ tương ứng đang chạy.

- Docker cung cấp trạng thái tiến trình, health check và số lần restart. Worker có heartbeat và thời gian kể từ lần xử lý gần nhất. Worker chưa nhận bản tin vẫn có thể còn sống.
- Trino cung cấp lần chạy thành công gần nhất từ Meta, tiến độ dữ liệu Silver theo nguồn và tình trạng Gold operational.
- Airflow cung cấp số lỗi import DAG. Neo4j được kiểm tra phiên bản `READY` theo phạm vi công khai khi Dashboard API và Neo4j cùng chạy. Release vẫn kiểm tra graph version đã ghim riêng khi được đọc.
- Kafka cung cấp độ trễ consumer group theo partition. Offset chưa ghi và offset ngoài khoảng lưu trữ có trạng thái riêng.
- Báo cáo đếm xung đột, hết lượt retry và commit cần đối soát từ phần log Docker đọc được trong 15 phút gần đây. Khi cần điều tra một DAG, xem thêm log task tương ứng trong Airflow.

`OPS_HISTORY` lưu tối đa 20 lần đọc. Một cảnh báo xuất hiện khi cùng mã lỗi ở trạng thái `DOWN` hoặc `DEGRADED` lặp lại qua hai lần kiểm tra liên tiếp. Có thể gọi định kỳ lệnh trên từ môi trường vận hành của dự án.

Dashboard API trả `/health` khi tiến trình phản hồi và dùng `/ready` để kiểm tra đường đọc manifest qua Trino. Catalog mới chưa có bảng manifest có thể báo `NO_DATA`. API mô phỏng trả `DISABLED` nếu cờ tắt và trả HTTP 503 khi đã bật nhưng mất kết nối Redis. Cờ `enabled` từ đường dẫn capabilities công khai chịu cả phân quyền và trạng thái cổng web. Dùng báo cáo vận hành để xác định nguyên nhân.

## Đối soát khi ghi Iceberg gặp lỗi

Nếu thấy `iceberg_write outcome=conflict`, xem tên bảng, số lần thử và thời gian chờ. Writer cho các bảng Meta dùng chung đọc lại khóa sau xung đột trước khi quyết định ghi tiếp. `reconciled` cho biết đã đối chiếu lại các khóa và nội dung trong catalog sau khi mất phản hồi commit.

Nếu thấy `unknown` hoặc `exhausted`, kiểm tra run gốc, snapshot và lịch sử của đúng bảng trong catalog. Đối chiếu toàn bộ khóa dự kiến của lô. Với Gold, kiểm tra cả audit, manifest và coverage đã ghim. Giữ kết quả đã xác nhận, tiếp tục bằng thao tác retry của DAG hoặc runbook của nguồn nếu trạng thái commit đã được xác định. Giữ log và snapshot đang được tham chiếu trong lúc kiểm tra.

## Nghiệm thu trước khi áp dụng

Dùng project Compose và dữ liệu riêng. Bật Dashboard ở catalog mới và kiểm tra readiness. Bật mô phỏng, kiểm tra API và worker, chạy thử một frame rồi tắt nhóm. Kiểm tra Kafka và dashboard dùng chung còn chạy. Lặp lại khi mô phỏng tắt trong cấu hình. Kiểm tra một lỗi phụ thuộc và quá trình phục hồi ở stack thử. Không dùng dữ liệu vận hành cho bài kiểm tra gián đoạn.
