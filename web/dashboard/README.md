# FloodLakeKG Web GIS

Trong **So sánh tuyến → Tìm thêm bản, trường học theo xã**, tìm có dấu hoặc không dấu và chọn A hoặc B. Các [địa danh bổ sung](../../docs/runbooks/road_access_study/README.md) được kiểm tra như ghim mô phỏng trên mạng đường của giờ đang xem. Có thể kết hợp với điểm gốc và ghim thủ công.

Mở [dashboard Sơn La](http://127.0.0.1:8097/) sau khi bật các service phục vụ web.

```bash
docker compose --profile query up -d --build --wait dashboard-routing dashboard-api dashboard-web
```

## Cách dùng

![Tổng quan 179 lưu vực Sơn La trong phiên phát lại lúc 01 giờ ngày 27/07/2025](../../docs/screenshots/dashboard-v2-son-la.png)

1. Mở [Tổng quan](http://127.0.0.1:8097/) và nhấn **Theo dõi** để lọc đồng thời bản đồ và danh sách. Nhấn lại để bỏ lọc. Nút mũi tên trong bảng thứ hạng mở bảng đối chiếu tất cả lưu vực đang lọc.
2. Gõ mã lưu vực hoặc địa danh như `Moc Chau`, chọn kết quả để đưa bản đồ đến vị trí đó. Bấm **Lớp bản đồ** để bật tắt địa giới xã, ranh lưu vực, địa hình, địa danh, sông và đường. Nút ngắm đưa về toàn vùng.
3. Chọn lưu vực, đổi cửa sổ và xem từng tín hiệu so với ngưỡng. Cuộn khung phải để mở biểu đồ. Chọn một mốc trên biểu đồ hoặc thanh phát lại để đồng bộ giờ trên bản đồ.
4. Mở **Tác động** để phóng to, lọc đồ thị và xem bằng chứng của từng quan hệ. Trong **Định tuyến**, chọn A/B từ danh sách hoặc bấm nút ghim cạnh từng ô. Phóng to và chọn chấm có sẵn hoặc bấm trên đường. Có thể kết hợp cả hai cách. Khi đổi giờ, hệ thống đối chiếu lại điểm và ghim với mạng đường của bản công bố mới.
5. Mở [Sự kiện](http://127.0.0.1:8097/events) để lọc hồ sơ theo năm, loại sự kiện hoặc **Có bản phát lại**. Với hồ sơ có phiên tương ứng, chọn **Mở phát lại trận này**.

## Cách đọc dữ liệu

**Hiện tại** là giờ trên thiết bị quy đổi sang UTC+7, tự cập nhật mỗi phút. **Giờ hiệu lực** là mốc của bản đánh giá hoặc phiên phát lại. Khi Live chỉ có thời tiết, **Mốc nguồn** lấy mốc mới nhất giữa giờ kết thúc cửa sổ mưa và giờ phát hành dự báo. Xem khung bên phải để biết khoảng đo, tuổi số liệu mưa và thời hạn dự báo của từng nguồn.

Khi đổi lưu vực, chờ thông báo đang tải biến mất. Nếu mốc nguồn vẫn cũ, kiểm tra [luồng Live và các DAG cập nhật](../../docs/runbooks/live_grid_weather.md). Mở trang web không tự kích hoạt thu nhận dữ liệu.

- **Tổng quan, bản đồ và lưu vực** hiển thị thứ hạng, mưa, CN, mưa dư, runoff và độ ẩm theo cửa sổ 1/3/6 giờ. Chọn lưu vực để xem nguồn, độ phủ, ngưỡng và căn cứ đánh giá đã lưu.
- **Phơi nhiễm và KG** đọc tác động đã công bố, mở lớp sông, công trình và đường có trong kết quả, và truy vấn quan hệ lân cận hoặc thượng/hạ lưu tối đa hai bước theo phiên bản graph của release.
- **Sự kiện lịch sử** hiển thị hồ sơ, bằng chứng và liên kết tới các phiên **Phát lại lịch sử** tương ứng. Có thể phát, tạm dừng và tua từng giờ. Bản đồ, biểu đồ, tác động và tuyến cùng ghim theo mốc. Giờ thiếu release vẫn giữ ranh giới và hiện trạng thái thiếu đánh giá.
- **So sánh tuyến** ghim A/B tại điểm nối vào mạng. Đường xanh là tuyến theo mức cảnh báo, tím là tuyến phụ khi có, nét chấm là tuyến ngắn nhất để đối chứng. Có thể bật chính sách bảo thủ và xét trước 1–6 giờ. Khi thiếu mốc xét trước, giao diện báo thiếu căn cứ cho tuyến theo rủi ro. Release thử nghiệm hiện nhãn **Mô phỏng**.
- **Trực tiếp** theo dõi cập nhật qua SSE và kiểm tra định kỳ. Kết quả thời tiết tạm hoặc Silver có nhãn riêng. Phần CURRENT/PROJECTED hiển thị trạng thái chờ khi chưa có Gold tương ứng.
- **Dự báo mưa theo phút** trong chế độ Trực tiếp lấy dữ liệu Tomorrow.io tại điểm đã cấu hình. Chọn lưu vực và điểm, nhập mã `LIVE_MONITOR_OPERATOR_TOKEN` rồi bấm **Xem dự báo** để mở phiên 30 phút hoặc dùng lại phiên đang mở. Bản mới cập nhật trên biểu đồ qua SSE. Phần này hiển thị được khi chưa có release Gold.
- Dùng `/events`, `/impact`, `/routing` hoặc `/basins/<basin_id>` để mở thẳng màn hình. Mở timeline cụ thể qua `?replay=<replay_run_id>`, release hồi cứu qua `?release=<release_id>` và Live qua `?mode=live`. Với release nhiều mốc, thêm `&target=<ISO-8601>`.

Nginx phục vụ UI và chuyển các request `/api/` tới FastAPI qua mạng Compose.
Các request dự báo tại điểm đi qua `live-api`. Xem [cách khởi tạo ledger,
bật streaming và mở phiên Tomorrow.io](../../docs/tomorrow_pilot_manual.vi.md#chạy-trên-dashboard-chính).

FastAPI chuyển hai request định tuyến sang `dashboard-routing`, dịch vụ dùng lại
graph và thuật toán của panel định tuyến. Cả ba service chạy trong profile `query`.
[Công bố và kiểm tra timeline Historical Replay](../../docs/runbooks/historical-replay.md) · [Kiểm tra API và release mẫu](../../docs/runbooks/dashboard-release-smoke.md).

Đánh giá 1/6 giờ dùng để đối chiếu. Tác động và định tuyến vẫn theo đánh giá chính 3 giờ. Thời gian hiển thị theo UTC+7. Mô phỏng phục vụ nghiên cứu.

Ghim tự chọn dùng cho mô phỏng. Mỗi ghim cần ghép được với một đoạn đường hợp lệ trong 100 m. Khi có nhiều đường ở khoảng cách tương đương, hãy ghim lại xa giao lộ. Sau khi tính tuyến, A/B nằm tại vị trí đã ghép. ETA chỉ tính quãng đường trên mạng. Điểm gốc thiếu tên được xếp cuối danh sách và ghi loại kèm tọa độ. [Độ phủ và cách kiểm tra](../../docs/runbooks/road_coverage_son_la.md).

## Bản đồ chuyên đề

![Bản đồ độ cao, ranh xã, đường, sông và công trình y tế tại Thuận Châu](../../docs/screenshots/dashboard-map-thuan-chau.png)

Chọn một chỉ số trên thanh bản đồ. Nút phóng to mở bản đồ toàn màn hình, nhấn Esc để trở lại. Di chuột qua bản đồ để xem tên xã, mã lưu vực và giá trị tại vị trí đó. Các nét đứt trắng là địa giới xã, nét tối là ranh lưu vực, màu cam là đường, màu xanh lam là sông. Đường nhánh chỉ tải khi phóng to.

| Lớp | Dữ liệu hiển thị |
| --- | --- |
| Nguy cơ | Mức ưu tiên của bản công bố Gold. Bộ chọn lớp còn có mưa dư, CN, tỷ lệ so với ngưỡng và dân số. |
| Lượng mưa | Replay theo Gold 1, 3 hoặc 6 giờ. Live chọn cửa sổ mới nhất của GSMaP NOW hoặc PDIR-Now, ưu tiên GSMaP khi cùng mốc. Có thể chọn từng nguồn hoặc dự báo IFS. |
| Runoff | Replay theo Gold. Live dùng dòng chảy bề mặt GFS theo giờ. Dự báo mặc định chọn giờ sắp tới gần nhất có dữ liệu. Nếu chỉ còn dự báo cũ, bản đồ ghi **Đã qua**. Chọn +1 đến +6 giờ để tra đúng mốc. |
| Độ ẩm | ERA5-Land tầng 0–7 cm từ Silver, đúng giờ phát lại hoặc giờ gần nhất có trong 60 ngày qua khi xem Live. Đây là lớp tham khảo độc lập với độ ẩm đầu đợt của Gold. |
| Lớp phủ và độ cao | ESA WorldCover 2021 và Copernicus DEM GLO-30 đã giảm độ phân giải để hiển thị. Giá trị khi trỏ chuột là nhóm của ô hiển thị. |

Chú giải đi theo lớp và mốc giờ đang chọn. Với mưa và runoff, thang màu theo cực đại của từng bản đồ. So sánh số đo khi chuyển thời điểm. Xám biểu thị thiếu dữ liệu. Một bản đồ thời tiết Live dùng chung nguồn, cửa sổ và kỳ dự báo cho mọi lưu vực. Xem thời gian ngay trên lớp để biết độ mới.

Bật **Công trình** trên bất kỳ lớp nào, chọn từng nhóm để ẩn hoặc hiện, tìm tên trong ô tìm kiếm rồi bấm vào đối tượng. Dữ liệu lấy từ `silver.dim_facility` và `silver.facility_basin`, theo snapshot khi có bản công bố. Đường dây điện vẽ bằng nét đứt tím. Các công trình chưa gắn lưu vực vẫn hiển thị. Muốn xem riêng đối tượng có khả năng chịu tác động, mở **Tác động**.

## Lớp nền Sơn La

Web đóng gói font và [các lớp tham khảo](public/geography/credits.txt) để trình duyệt không cần dịch vụ bản đồ bên ngoài. Nhãn chỉ địa điểm trong lưu vực. Ranh giới 75 xã, phường năm 2025 đã giản lược. Các lớp này độc lập với phạm vi HydroBASINS, dữ liệu phơi nhiễm và trạng thái đường theo từng giờ. Kiểm tra điều kiện phân phối dữ liệu địa giới trước khi công khai.

Không cần dựng lại lớp nền để chạy web. Khi cập nhật nguồn địa lý, từ gốc repo có đủ dữ liệu harmonized, chạy

```bash
.venv/bin/python tools/dashboard/build_geography.py --input dataset/harmonized
.venv/bin/python tools/dashboard/build_themes.py
.venv/bin/python -m pytest -q tools/dashboard/test_geography.py
docker compose --profile query up -d --build --no-deps dashboard-web
```

## Kiểm thử local

Từ thư mục `web/dashboard`, chạy các lệnh sau.

```bash
npm ci
npm run build
npx playwright install chromium
npm test
```

Đặt `DASHBOARD_CHROME=/usr/bin/google-chrome` nếu dùng Chrome có sẵn.
`npm run dev` chuyển các request API tới `127.0.0.1:8098`.

Khi stack local đã có phiên hồi cứu 26–27/07/2025, chạy bài kiểm thử dùng
trực tiếp release, graph và mạng đường đã công bố.

```bash
DASHBOARD_DATA_SMOKE=1 DASHBOARD_TEST_URL=http://127.0.0.1:8097 \
  npx playwright test published-data.spec.ts --workers=1
```
