# Mô phỏng Live trên dashboard Sơn La

Dùng chế độ **Mô phỏng** để trình diễn thay đổi theo giờ ngoài mùa có ngưỡng hiệu chỉnh. Các kết quả mang nhãn **MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH**. Các giá trị này chỉ phục vụ thử phần mềm. Không dùng để phát cảnh báo hoặc hướng dẫn sơ tán thực tế.

## 1. Bật tính năng

Cần stack đã khởi tạo và có dữ liệu Silver Sơn La. Trino phải đọc được ranh giới cấp 12 và snapshot CN của [cấu hình Live](../../config/pipelines/gold/live_pdir_gfs_trial.json). Để xem tác động và tuyến, cần graph Neo4j READY đã audit của cùng phạm vi, dữ liệu đường, hồ sơ định tuyến, điểm tiếp cận, dân số và hai DAG Gold. Trên máy đã có stack, chờ các task đang chạy xong trước khi tạo lại scheduler.

Tạo mã riêng bằng `openssl rand -hex 32`. Sửa ba biến sau trong `.env` ở thư mục gốc. Thay giá trị minh họa của token bằng mã vừa tạo. Không đưa mã lên Git, vào URL hay vào cấu hình Vite.

```dotenv
LIVE_SIMULATION_ENABLED=true
LIVE_SIMULATION_GOLD_ENABLED=true
LIVE_SIMULATION_OPERATOR_TOKEN=thay_bang_ma_vua_tao
```

Có thể đặt `LIVE_SIMULATION_GOLD_ENABLED=false` để chỉ xem mưa, mưa dư và quan hệ thượng nguồn. Giữ nguyên `LIVE_PDIR_GOLD_ENABLED` và ngưỡng Live. Không cần cấu hình tài khoản vệ tinh hoặc Tomorrow.io để phát mưa tự tạo.

**Bật lại sau khi đã cấu hình cả hai cờ và mã điều khiển** bằng `make simulation-up`.
Lệnh bật các dịch vụ phục vụ mô phỏng, chờ API nội bộ trả về trạng thái tính năng
và giữ nguyên trạng thái pause của các DAG. Để mở mô phỏng ở cổng 8097,
đăng nhập bằng tài khoản có quyền `simulation.run` hoặc dùng chế độ xem thử trên loopback.
Lệnh bật Live và streaming có danh sách dịch vụ riêng nên có thể thiếu tab **Mô phỏng**.
Nếu API khởi động sau web, trang tự kiểm tra lại. Khi cần kiểm tra ngay, mở
[đường dẫn mô phỏng](http://127.0.0.1:8097/?mode=simulation).

**Lần đầu thiết lập** dùng các lệnh dưới đây với image Airflow kèm Kafka, Redis và Neo4j. Nếu máy còn dùng image cũ thiếu các thư viện này, chạy `make lakehouse-airflow-build` trước. Các file DAG và Python được mount từ repo. Dashboard API và web cần build lại.

```bash
docker compose --profile query build dashboard-api dashboard-web
docker compose --profile live --profile simulation --profile query --profile kg up -d \
  trino neo4j kafka simulation-api simulation-worker dashboard-routing dashboard-api dashboard-web
```

Nếu bật Gold, áp dụng cả các biến môi trường cho Airflow và worker rồi mở hai DAG.

```bash
docker compose --profile kg up -d --wait \
  airflow-api-server airflow-scheduler airflow-dag-processor gold-impact-worker
docker compose exec -T airflow-scheduler airflow dags unpause gold_live_assessment
docker compose exec -T airflow-scheduler airflow dags unpause gold_impact_and_publish
docker compose --profile live --profile simulation up -d simulation-dispatch
```

Airflow coi tên DAG mới là một định danh mới. Lịch sử cũ không tự chuyển sang và trạng thái pause cũ không được kế thừa. Nếu CLI chưa tìm thấy tên mới, chờ DAG processor đọc lại file và kiểm tra `airflow dags list-import-errors`. Mở DAG Impact cũng cho phép các lượt chạy thực theo cấu hình của nó. Không cần tự trigger hai DAG cho từng giờ mô phỏng.

```bash
curl -fsS http://127.0.0.1:8097/api/v1/simulations/capabilities
docker compose --profile live --profile simulation ps
```

Khi bật cả hai cờ, API trả `{"enabled":true,"gold_enabled":true}`. Câu trả lời này xác nhận cấu hình API. Kiểm tra thêm worker và dispatcher ở trạng thái running. Nếu chỉ mở trực tiếp cổng 8098, các endpoint mô phỏng sẽ không đi qua Nginx.

## 2. Kịch bản trình diễn ba giờ

1. Mở [dashboard](http://127.0.0.1:8097/?mode=simulation), chọn **Mô phỏng** và nhập mã điều khiển. Chọn **Mưa tự tạo**.
2. Chọn giờ kết thúc đầu tiên 08:00 ngày 18/12/2026, số giờ 3 và tốc độ 5–10 giây mỗi giờ. Chọn lưu vực `4121024750` trên bản đồ hoặc qua ô chọn. Nhập lần lượt **0, 3, 75 mm**. Mốc 08:00 biểu diễn mưa từ 07:00 đến 08:00 giờ Việt Nam.
3. Xác nhận giả định nền khô 48 giờ và 0 mm ở các lưu vực ngoài vùng mưa tự tạo. Nếu có Gold, chỉ đánh dấu giờ thứ ba để giảm thời gian chờ. Bấm **Tạo phiên**. Lưu mã `sim-...` để mở lại.
4. Bấm **Bước 1 giờ** hoặc **Bắt đầu**. Theo dõi màu bản đồ và bảng tín hiệu. Có thể tạm dừng, tiếp tục, chọn mốc đã phát và chọn **Tính tác động** cho một mốc bổ sung.
5. Trong lúc phát mưa, mở **Tác động và KG** hoặc **Định tuyến**. Web ghim mốc gần nhất có kết quả. Nếu chưa có kết quả nào, web giữ mốc đầu tiên đang tính và tự hiện kết quả khi sẵn sàng. Bạn cũng có thể chọn một mốc cụ thể trong **Mốc mô phỏng**. Bấm **Tính tác động** để yêu cầu và ghim mốc đang xem. Đồng hồ mưa vẫn chạy. Bấm **Theo giờ đang phát** để trở lại bản đồ mưa hiện tại.
   Khi thấy **Có tác động tạm · Đang chờ Gold**, chọn lưu vực để xem dân số, công trình, điểm giao sông – đường và chiều dài đường có khả năng phơi nhiễm. Các số này tính theo phạm vi lưu vực, chưa xác nhận ngập.
6. Ngay khi có bản tạm, mở **Liên quan**, **Thượng lưu** hoặc **Hạ lưu** để xem đồ thị. Danh sách công trình dùng các quan hệ trực tiếp trong lưu vực phơi nhiễm. Bấm vào tên hoặc mã để định vị khi có hình học. Bản đồ tạm hiển thị tối đa 60 đoạn đường kèm các chiều bị ảnh hưởng. Đồ thị hiển thị tối đa 80 kết quả mỗi truy vấn.
7. Chọn **Định tuyến**, chọn hai điểm A/B trên bản đồ rồi bấm **Tìm tuyến**. Hệ thống tính theo yêu cầu trên toàn mạng đường. Có thể xem tuyến thay thế nếu tìm được. Tuyến tạm dùng cùng quy tắc với Gold, gồm các lưu vực dọc tuyến, tình trạng đóng đường, dữ liệu thiếu, hướng đi và hồ sơ tốc độ. Kết quả chỉ dùng cho mô phỏng.
8. Khi trạng thái đổi sang **Đã công bố tác động**, giao diện chuyển sang Gold. Nếu bạn đang xem tuyến đã tìm, hệ thống giữ cặp điểm và tính lại khi cả hai điểm còn hợp lệ. Nếu sửa mưa làm đổi phiên bản mốc, kết quả cũ sẽ ẩn.

Bản tạm dùng Redis riêng của mô phỏng. Chỉ các mốc yêu cầu tính tác động mới được xử lý. Nếu KG hoặc Iceberg chưa sẵn sàng, dispatcher thử tính tạm lại sau 30 giây trong khi hai DAG vẫn chạy. Khi Gold thất bại, chọn lại đúng mốc và bấm **Tính tác động** để thử lại. Kiểm tra log bằng `docker compose --profile live --profile simulation logs --tail 100 simulation-dispatch` và tìm `Preview ready` hoặc `Preview unavailable`.

**Kết quả thử trên máy ngày 18/12/2026.** Dùng Kafka và Redis mô phỏng, API và các phiên bản CN, KG thực. Cả ba giờ có 179 kết quả. Lưu vực trên chuyển từ Không gắn cờ sang Theo dõi rồi Ưu tiên rà soát. Có 178/179 lưu vực có CN II đạt điều kiện. Lưu vực `4121027110` thiếu CN II, vẫn xem được mưa. Lượt thử này không ghi vào Gold của dự án. Các kiểm thử Gold dùng Iceberg tạm và đồ thị kiểm thử.

**Thử PDIR.** Chọn **Bản sao PDIR-Now**, dùng giờ đầu 16:00 ngày 16/12/2026 và 8 giờ. Khi kiểm tra Silver trên máy này, các mốc kết thúc 16:00–23:00 đều có mưa hợp lệ ở 179 lưu vực. Mốc 08:00 ngày 17/12/2026 không có mưa hợp lệ. Giá trị thiếu được giữ nguyên. Có mưa ở một giờ chưa đảm bảo đủ lịch sử để tính mưa dư.

## 3. Tính toán và lưu dữ liệu

[Ngưỡng demo-dec-v1](../../config/pipelines/gold/live_demo_thresholds.json) do nhóm giả định cho trình diễn. Đổi phiên bản trong JSON khi sửa giá trị và tạo phiên mới để áp dụng. Các phiên đã tạo giữ cấu hình lúc tạo.

| Tín hiệu | Điều kiện minh họa |
| --- | --- |
| Mưa | Một trong ba tổng 1, 3, 6 giờ đạt lần lượt 0,5 / 1 / 2 mm. Dù vượt cả ba vẫn chỉ tính một tín hiệu. |
| Mưa dư | Mưa dư SCS–CN tích lũy trong 3 giờ đạt 0,1 mm. Dùng CN II theo lưu vực, tỷ lệ tổn thất ban đầu 0,2 và khoảng khô 5 giờ. |
| Kết luận | Đủ hai tín hiệu để so sánh, 0 lần đạt là Không gắn cờ, 1 là Theo dõi, 2 là Ưu tiên rà soát. Nếu chỉ có một tín hiệu và tín hiệu đó đạt thì Theo dõi với dữ liệu một phần. Thiếu căn cứ còn lại thì hiện thiếu dữ liệu. |

Mưa thượng nguồn lấy từ quan hệ FLOWS_TO trực tiếp, dùng làm thông tin bổ sung. Runoff không tham gia chính sách hai tín hiệu này. Giờ đầu vào API dùng UTC, giao diện hiển thị UTC+7.

| Thành phần | Nhiệm vụ |
| --- | --- |
| [API](../../src/flashflood_data/serving/live/simulation_api.py) và [phiên](../../src/flashflood_data/live/simulation.py) | Nginx chuyển `/api/v1/simulations` tới tiến trình riêng. Bearer token bảo vệ thao tác ghi. Máy chủ cấp ID, ghim CN, graph và dữ liệu mưa đã tổng hợp. |
| [Worker](../../src/flashflood_data/live/simulation_worker.py) | Topic riêng `floodlake.simulation.rain.v1`. Tính bằng `assess_scope` của Live, lưu kết quả tạm và bản bất biến theo revision ở Redis riêng 256 MB. TTL 24 giờ từ hoạt động, SSE báo thay đổi. Web đọc lại mỗi 5 giây nếu mất sự kiện. |
| [Điều phối](../../src/flashflood_data/live/simulation_dispatch.py) | Kiểm tra các mốc đã chọn mỗi 5 giây, ưu tiên lượt đang xử lý. Gửi tham chiếu phiên, thứ tự, revision tới Airflow REST, tái dùng run ID nếu gửi lại. |
| [Tác động tạm](../../src/flashflood_data/live/simulation_preview.py) | Một luồng trong `simulation-dispatch` đọc mốc bất biến, kiểm tra phiên bản KG và snapshot, dùng cùng hàm phơi nhiễm với Gold. Chỉ ghi tóm tắt và báo thay đổi vào Redis nếu phiên, giờ, revision và graph còn khớp. Không tạo release. |
| [Chi tiết và định tuyến tạm](../../src/flashflood_data/serving/routing/preview.py) | `simulation-api` kiểm tra mốc trước và sau khi gọi `dashboard-routing`. Dịch vụ này đọc lại mốc bất biến trong Redis, kiểm tra snapshot và KG, tính tác động theo yêu cầu. Kết quả tạm có `preview_id`, `result_stage=PROVISIONAL`, không ghi Gold. |
| [gold_live_assessment](../../airflow/dags/gold_live_assessment.py) | Nhánh thủ công `publish_selected_frame` kiểm tra checksum, tập 179 mã lưu vực, tính lại kết quả rồi ghi 179 dòng CURRENT 3h vào `gold.basin_flood_assessment`. Căn cứ 1/3/6h ở `source_refs.classification`. Lưu bằng chứng ở `s3://warehouse/artifacts/gold/simulation/<id>/` và audit. Nhánh Live giữ lịch 5 phút tháng 6–9 khi được bật. |
| [gold_impact_and_publish](../../src/flashflood_data/pipelines/gold_impact/airflow.py) | Dùng đúng tập Assessment và graph đã ghim. Ghi `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility` theo release. `publish_simulation_release` xác nhận manifest rồi trả ID cho phiên. |

Mưa giả đi vào sau bước tổng hợp theo lưu vực. Raw, Bronze, Silver, bảng ngưỡng và Neo4j không nhận bản ghi giả. Hai nhánh công bố thử không phát sự kiện asset vận hành. Assessment và manifest dùng `run_mode=simulation` và `simulation_id`. Khi ghi lần đầu, Iceberg bổ sung cột nullable. Không cần nạp lại bảng cũ. Ba bảng tác động dùng khóa release. Truy vấn SQL trực tiếp cần lọc theo manifest. API yêu cầu `X-Simulation-ID` khớp release khi xem thử.

## 4. Kiểm tra, khôi phục và dọn phiên

```bash
docker compose --profile live --profile simulation logs --tail 60 \
  simulation-worker simulation-api simulation-dispatch
SID='thay_bang_ma_phien_day_du'
docker compose run --rm --no-deps -T --entrypoint python airflow-init \
  /opt/flashflood/tools/calibration/verify_live_simulation.py "$SID"
docker compose run --rm --no-deps -T --entrypoint python airflow-init \
  /opt/flashflood/tools/calibration/cleanup_live_simulation.py "$SID"
```

Các lệnh trên thay entrypoint để chỉ chạy script. Lệnh dọn mặc định chỉ thống kê. Khi thật sự cần xóa, dừng phiên, chờ các DAG ghi xong và thêm `--confirm` sau mã phiên vào lệnh cuối. Công cụ kiểm tra tham chiếu chéo, gỡ manifest, xóa các hàng và tệp riêng của phiên, giữ audit và snapshot chung. Dừng đồng hồ không xóa kết quả đã công bố. Redis hết TTL thì không mở lại phiên trên web được, kể cả khi Gold vẫn còn.

- Nếu không thấy tab, kiểm tra capabilities, profile, bản build web và cấu hình Nginx. HTTP 403 khi ghi thường do token trống hoặc sai.
- Nếu tác động chờ lâu, xem trạng thái hai DAG, pool `gold_writer`, graph READY và log dispatcher. Lượt chưa gửi bị hủy khi dừng phiên. Lượt đã gửi được theo dõi đến khi xong. Nếu lỗi, khắc phục nguyên nhân rồi yêu cầu tính lại cùng giờ.
- Bản tin đến muộn có revision cao hơn khiến các mốc đã nhận từ giờ đó được tính lại. Web không gắn release cũ vào kết quả mới. Đối chiếu revision trước khi đọc tác động.
- Để ngừng sử dụng, đặt hai cờ về `false`, dừng `simulation-worker`, `simulation-dispatch`, `simulation-api` và `simulation-redis` bằng `docker compose --profile live --profile simulation stop` kèm bốn tên dịch vụ. Áp dụng lại môi trường cho Airflow, Gold worker, dashboard-routing và dashboard-api. Không dùng `down -v` để dọn một phiên.

## 5. Kiểm thử lại khi sửa code

Cần môi trường dev của dự án. Để bổ sung thư viện test mà không đổi bộ package đang cài, dùng thư mục tạm.

```bash
SIM_LIBS=$(mktemp -d)
.venv/bin/python -m pip install --target "$SIM_LIBS" -r requirements/live-api.txt 'fakeredis[lua]==2.41.0'
PYTHONPATH="src:$SIM_LIBS" .venv/bin/python -m pytest -q \
  tests/unit/live/test_simulation*.py tests/unit/serving/test_simulation_api.py \
  tests/contract/storage/test_simulation_schema.py \
  tests/integration/pipelines/test_simulation_release.py \
  tests/integration/pipelines/test_live_simulation_e2e.py
(cd web/dashboard && npm test -- simulation.spec.ts live-weather.spec.ts release.spec.ts --workers=1)
```

Các bài trình duyệt dùng API giả lập. Chạy tuần tự để tránh nhiều tiến trình Chrome cùng vẽ bản đồ khi stack Docker đang chạy.
