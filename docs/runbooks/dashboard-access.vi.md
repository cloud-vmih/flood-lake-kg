# Phân quyền dashboard FloodLakeKG

Dashboard khởi động với cổng **Tra cứu người dân**. Hai góc nhìn nội bộ sử dụng phiên đăng nhập và quyền cấp theo địa bàn. Việc chọn góc nhìn trên web chỉ thay đổi cách trình bày. API kiểm tra quyền khi đọc từng tài nguyên.

## Mở cổng công khai

```bash
docker compose --profile query up -d --build --wait dashboard-api dashboard-web
```

Mở [Tra cứu người dân](http://127.0.0.1:8097/tra-cuu). Trên bản đồ chọn **Mưa đã qua** hoặc **Mưa dự báo**, rồi chọn cửa sổ và mốc. Bản đồ mưa dùng mưa trung bình theo lưu vực. Thiếu giá trị có màu riêng với mưa 0 mm. Dự báo mưa IFS và dự báo nguy cơ `PROJECTED` là hai sản phẩm riêng.

`DASHBOARD_PUBLIC_SCOPE` chọn phạm vi công khai. `DASHBOARD_PUBLIC_PRODUCTS` chọn các loại release được đọc từ API công khai. `DASHBOARD_PUBLIC_RELEASES` có thể giới hạn thêm theo danh sách ID phân tách bằng dấu phẩy. Khi để trống danh sách này, cổng dùng các release đã công bố thuộc phạm vi và loại sản phẩm đã cho phép. Tài nguyên công khai được chọn lọc theo trường và bỏ nội dung tác nghiệp.

## Bật đăng nhập nội bộ

1. Tạo confidential client ở IdP OIDC đang dùng. Bật Authorization Code với PKCE S256. Đăng ký redirect URI chính xác `<DASHBOARD_PUBLIC_ORIGIN>/api/v1/auth/callback`. Khi triển khai ngoài máy cá nhân, dùng origin HTTPS.
2. Điền `DASHBOARD_OIDC_ISSUER`, `DASHBOARD_OIDC_CLIENT_ID`, `DASHBOARD_OIDC_CLIENT_SECRET`, `DASHBOARD_OIDC_STATE_SECRET` và `DASHBOARD_PUBLIC_ORIGIN` vào `.env`. Issuer và origin phải là địa chỉ chính xác mà IdP công bố và trình duyệt dùng. Sinh state secret ngẫu nhiên bằng `openssl rand -hex 32`. Redis hiện có lưu phiên web theo namespace riêng với phiên quản lý thời tiết.
3. Sau khi biết claim `sub` do IdP cung cấp, tạo `$LAKEHOUSE_DATA_ROOT/staging/dashboard-access/grants.json` với cấp quyền như ví dụ dưới đây. Với Compose mặc định, đường dẫn là `dataset/lakehouse/staging/dashboard-access/grants.json`. Thay hai khóa mẫu bằng `sub` thực. File quyền được đọc lại trong mỗi yêu cầu. Xóa tài khoản khỏi file để thu hồi quyền truy cập, kể cả phiên đang mở.

```json
{
  "oidc-sub-cua-chuyen-vien": {
    "roles": ["analyst"],
    "scopes": ["basins-2c75c47118ca1bb22cf92dbd"],
    "permissions": []
  },
  "oidc-sub-cua-can-bo": {
    "roles": ["officer"],
    "scopes": ["basins-2c75c47118ca1bb22cf92dbd"],
    "permissions": []
  }
}
```

4. Recreate API và web sau khi đổi cấu hình. Mở [màn cán bộ](http://127.0.0.1:8097/dieu-phoi) hoặc chọn góc nhìn chuyên viên từ cổng công khai. Quyền `event.review`, `event.publish`, `simulation.run` và `pilot.control` được gán riêng theo nhiệm vụ. Publish kết quả duyệt sự kiện còn cần quyền `event.review`. `event.publish` gửi batch bằng chứng đã duyệt vào luồng Silver hiện có.

```bash
docker compose --profile query up -d --build --wait dashboard-api dashboard-web
```

Khi triển khai, chỉ công bố cổng web qua gateway. Giữ các cổng Dashboard API, Live API, Simulation API, dịch vụ định tuyến và database ở mạng tin cậy. Nginx kiểm tra phiên trước khi chuyển sang simulation, pilot và danh mục điểm định tuyến. Các yêu cầu ghi dựa trên cookie cần Origin trùng `DASHBOARD_PUBLIC_ORIGIN`. Các công cụ điều khiển mô phỏng và Tomorrow.io hiện vẫn dùng thêm mã vận hành của dịch vụ.

## Trình diễn trên một máy

Nếu chưa có IdP, có thể bật chế độ xem thử cục bộ để giữ đường chạy demo cả ba góc nhìn trong môi trường kiểm soát. Phiên này dành cho localhost.

```bash
DASHBOARD_LOCAL_PREVIEW=true docker compose --profile query up -d --wait dashboard-api dashboard-web
```

Khi kết thúc trình diễn, chạy lại lệnh với `DASHBOARD_LOCAL_PREVIEW=false` để kỳ truy cập tiếp theo áp dụng chính sách quyền. Nghiệm thu quyền ở chế độ xác thực, dùng các tài khoản thử nghiệm có `sub` riêng.

## Cách đọc báo cáo điều phối

Trong **Tổng hợp nguy cơ**, chọn **Xã/phường** để xem địa bàn theo mức ưu tiên. Chọn một địa bàn để định vị lưu vực cần rà soát trên bản đồ, rồi chọn mã lưu vực để xem chi tiết. Cao nhất là nhóm xã/phường có ít nhất một lưu vực **Ưu tiên rà soát**. **Xuất báo cáo theo xã/phường (CSV)** nằm ở đầu panel và dùng giờ của bản đang mở. Khi Live chưa có bản công bố, vẫn có thể mở **Sự kiện lũ đã ghi nhận** hoặc chọn một mốc Hồi cứu để tải báo cáo.

- Số xã/phường tính theo giao không gian với lưu vực ở mốc đã công bố. Danh sách hiển thị các lưu vực thuộc từng xã/phường; một lưu vực có thể giao nhiều xã. CSV ghi release, giờ, snapshot địa giới và mã lưu vực khử trùng theo từng xã.
- Khi manifest chưa ghim nguồn địa giới, màn hình dùng snapshot địa giới hiện hành và ghi rõ số snapshot. Chỉ tiêu dân số và công trình tiếp tục đọc theo lưu vực. Tổng hợp cấp xã cần contribution đủ chi tiết về dân số và đối tượng.
- Khả năng tiếp cận đọc theo release, giờ, nhóm đích và hồ sơ phương tiện. Lớp map ghim điểm có kết quả cần rà soát khi có snapshot điểm truy cập tương ứng. Màn định tuyến đọc cùng release để so sánh phương án.

## Đọc ô mưa nguồn

Ở góc nhìn **Chuyên viên**, chọn **Mưa đã qua** rồi mở **Độ phân giải mưa → Ô lưới Bronze**. Chọn GSMaP Standard, GSMaP NOW, PDIR‑Now, ERA5-Land hoặc IFS. Khi xem một giờ cụ thể, API tìm lát có giờ kết thúc tương ứng. Khi xem Live mà chưa chọn giờ, API tìm lát mới nhất đã có hiệu lực của nguồn đó. Chú thích ghi thời đoạn của lát, đơn vị gốc, số ô có giá trị, trạng thái DQ và snapshot Bronze. Mỗi tile giữ nguyên giá trị theo ô lưới, các vị trí thiếu dữ liệu trong lát trong suốt. Để xem tổng mưa 1, 3 hoặc 6 giờ theo lưu vực, chọn lại **Trung bình theo lưu vực**.

Bản đồ ô mưa phục vụ đối chiếu cho AOI Sơn La. API ghim snapshot Bronze đã audit và snapshot lưới dùng cho từng lần tải; hai ID nằm trong phản hồi `/api/v1/analysis/raster/frame`. Khi phân tích replay, lớp đối chiếu có thể chứa bản sửa được xuất bản sau sự kiện. Căn cứ tính của replay vẫn nằm trong manifest của release. API lưu tối đa 16 lát trong bộ nhớ phục vụ tile và giao diện tự làm mới lớp đang mở.

## Lưu kịch bản và xử lý báo cáo đường

Các quyền sau được thêm vào `permissions` của tài khoản phù hợp trong file cấp quyền. Cổng công khai và chế độ xem thử cục bộ không có phiên ghi hồ sơ.

| Quyền | Thao tác |
| --- | --- |
| `dataops.read` | Mở tab **DataOps** trong góc nhìn Khí tượng thủy văn. Xem trạng thái phụ thuộc, audit các pipeline của stack và bản công bố của địa bàn được cấp. |
| `scenario.write` | Tại **Định tuyến → Kịch bản đã lưu**, đặt tên và lưu phương án từ release đã công bố. Có thể trở về release cũ, xem kết quả đã lưu và mở lại điểm đi/đích cùng chính sách định tuyến. |
| `road_status.report` | Tạo báo cáo từ release Live còn hiệu lực. Chọn mã cạnh từ tuyến vừa tính hoặc nhập mã cạnh. API đối chiếu phiên bản đường và địa bàn của release. Điền thời gian hiệu lực theo giờ Việt Nam, tình trạng và liên kết bằng chứng. |
| `road_status.verify` | Dùng tài khoản khác để mở báo cáo, đối chiếu bằng chứng và lưu quyết định kèm căn cứ. |
| `road_status.publish` | Gửi báo cáo đã xác minh vào DAG `road_status_ingest` và theo dõi mã run ngay trên dashboard. |

Hồ sơ lưu trong `$LAKEHOUSE_DATA_ROOT/staging/dashboard-operations`. Kịch bản ghim release, giờ, graph và phiên bản đường. Báo cáo, quyết định và lượt gửi lưu riêng, gắn người xử lý và thời điểm. Gửi lại cùng nội dung tạo cùng mã hồ sơ. Công bố lặp lại dùng cùng mã run. Khi run thất bại, kiểm tra log và Clear task bị lỗi trong run đó. Chỉ giữ thư mục staging này cho các dịch vụ nội bộ có quyền.

Cấu hình tài khoản Airflow riêng trước khi công bố lần đầu:

```bash
make lakehouse-init
docker compose run --rm --no-deps airflow-init bash -c 'sh /opt/flashflood/tools/bootstrap/init_road_status_airflow.sh'
docker compose up -d --no-deps --build dashboard-api dashboard-web
```

Mở DAG `road_status_ingest` trong Airflow và unpause khi sẵn sàng nhận báo cáo. DAG kiểm tra checksum SHA‑256, đưa CSV bằng chứng đã xác minh vào Raw, parse Bronze, ghép cạnh đường và ghi Silver. Sau audit, DAG phát asset `road_status_updated` để pipeline tác động và khả năng tiếp cận theo cấu hình tạo release tiếp theo. Dashboard tiếp tục dùng release đang xem trong lúc chờ, sau đó đọc trạng thái đường từ release mới.

## Nghiệm thu đăng nhập và kịch bản trên máy local

Chạy script sau ở thư mục gốc. Cần Docker, `htpasswd`, môi trường Python của dự án và dữ liệu đã nạp cho mốc 03:00 ngày 27/07/2025. Hai cổng thử 15556 và 18097 dùng loopback.

```bash
docker compose --profile query up -d --wait dashboard-api dashboard-web
.venv/bin/python tools/smoke/dashboard_oidc.py
PYTHONPATH=src .venv/bin/python -m pytest -q \
  tests/integration/pipelines/test_road_access_status.py \
  tests/integration/pipelines/test_gold_impact_publish.py
```

Script tạo một [Dex](https://dexidp.io/docs/connectors/local/), một Redis và một dashboard thử. Nó đi qua trang đăng nhập OIDC, kiểm tra PKCE, quyền theo tài khoản, địa bàn, Origin, tile raster và thu hồi phiên. Ca định tuyến đọc một release hồi cứu thật và lưu kịch bản vào thư mục tạm. Các container, quyền cấp và dữ liệu thử được dọn lúc kết thúc. Hai bộ test Python dùng Iceberg cách ly để kiểm tra outbox, checksum, ghép báo cáo theo phiên bản đường, chạy lại và đọc ảnh hưởng từ snapshot Gold.

### Mở dashboard đăng nhập local để dùng thử

```bash
docker compose --profile query up -d --wait dashboard-api dashboard-web
.venv/bin/python tools/smoke/dashboard_oidc.py --serve
```

Mở [dashboard đăng nhập local](http://localhost:18097). Nếu dùng `127.0.0.1:18097`, dịch vụ chuyển về `localhost:18097` trước khi đăng nhập để trình duyệt giữ đúng cookie. Lệnh in đường dẫn file `accounts.json` chứa mật khẩu tạm. Dùng `analyst@floodlake.test` để [đăng nhập KTTV](http://localhost:18097/api/v1/auth/login?workspace=analyst) và `operator@floodlake.test` để [đăng nhập cán bộ](http://localhost:18097/api/v1/auth/login?workspace=officer). Tài khoản `reviewer@floodlake.test` và `publisher@floodlake.test` có quyền xác minh và công bố tương ứng trong giao diện thử. Cổng người dân mở được khi chưa đăng nhập.

Cổng 18097 đọc dữ liệu của lakehouse hiện có và lưu kịch bản thử trong thư mục tạm. Bản đồ mưa dùng Redis streaming chung qua `DASHBOARD_REDIS_URL`. Phiên đăng nhập thử dùng Redis riêng qua `DASHBOARD_SESSION_REDIS_URL`. Script lấy cấu hình kết nối Neo4j từ container `dashboard-api` của Compose để hiển thị đồ thị đúng phiên bản của bản hồi cứu. Công bố báo cáo đường cần môi trường vận hành có Airflow riêng theo hướng dẫn ở trên. Khi kết thúc, nhấn Ctrl+C ở terminal chạy lệnh để dọn phiên Dex, Redis và dashboard thử.

### Kết quả ngày 21/12/2026

- [Bộ minh chứng dashboard](../screenshots/dashboard-acceptance-2026-12-21/README.md) có ảnh và số liệu đối chiếu cho cả ba vai trò trên bản phát lại, bộ lọc KG, thẻ tuyến và ba mốc mưa tự tạo.
- Đọc được 179 lưu vực và Neo4j trả graph đúng phiên bản của release Replay lúc 03:00 ngày 27/07/2025. Kịch bản định tuyến lưu và mở lại theo release.
- Báo cáo đường thử đã đi từ outbox qua Raw và Bronze đến Silver. Lần gửi lại giữ một đối tượng và một bản ghi trạng thái cạnh. Các ca dựng lại trạng thái tuyến từ snapshot Gold đều đạt.
- Lakehouse local có 24 release hồi cứu và 7 release mô phỏng, chưa có release operational. Silver có mưa GSMaP NOW đến 01:00 ngày 21/12 theo giờ Việt Nam. Bộ ngưỡng Live thử nghiệm hiện áp dụng tháng 6–9. Nghiệm thu Live trên bản operational cần một mốc thuộc phạm vi bộ ngưỡng và release Gold đã công bố cho mốc đó. [Điều kiện chạy Live](live_mode.md#ngưỡng-live-tác-động-và-định-tuyến-thử-nghiệm)
