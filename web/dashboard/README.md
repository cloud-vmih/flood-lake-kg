# FloodLakeKG Web GIS

Mở [dashboard Sơn La](http://127.0.0.1:8097/) sau khi bật các service phục vụ web.

```bash
docker compose --profile query up -d --build --wait dashboard-routing dashboard-api dashboard-web
```

## Cách dùng

Đăng nhập nội bộ và cấp quyền theo [runbook phân quyền dashboard](../../docs/runbooks/dashboard-access.vi.md). Cổng người dân mở mặc định, còn các API phân tích và điều phối kiểm tra phiên cùng địa bàn được cấp.

Chọn một trong ba góc nhìn ở đầu trang. Các góc nhìn dùng chung bản đánh giá, mốc giờ và lưu vực đang chọn.

- **Khí tượng thủy văn** mở dashboard phân tích với cửa sổ 1, 3 và 6 giờ, lớp dữ liệu chuyên đề, nguồn, ngưỡng, độ phủ, KG, định tuyến và mô phỏng.
- **Cán bộ điều phối** tổng hợp số lượng và tỷ lệ lưu vực theo mức ưu tiên, lọc theo địa bàn và xem dân số, công trình, điểm qua sông, chiều dài đường có khả năng phơi nhiễm theo từng lưu vực. Mở **Tác động theo lưu vực** để xem KG hoặc **Điều phối di chuyển** để chọn điểm đi, điểm đến và so sánh tuyến theo mốc. Mở trực tiếp tại [`/dieu-phoi`](http://127.0.0.1:8097/dieu-phoi).
- **Tra cứu người dân** có bản đồ nguy cơ 3 giờ, tìm theo địa danh, mưa vệ tinh gần nhất, danh mục sự kiện lũ và thông tin Sơn La. Trong Trực tiếp, mục **Dự báo lũ** dùng bản đánh giá `PROJECTED` đã công bố. Mục **Thời tiết** lấy nhiệt độ, độ ẩm không khí, gió, lượng mưa và xác suất mưa theo giờ từ mô hình tại một điểm tham chiếu trong địa bàn chọn. Mở trực tiếp tại [`/tra-cuu`](http://127.0.0.1:8097/tra-cuu). [Nguồn thời tiết Open-Meteo](https://open-meteo.com/en/docs).

![Tổng quan 179 lưu vực Sơn La trong phiên phát lại lúc 01 giờ ngày 27/07/2025](../../docs/screenshots/dashboard-v2-son-la.png)

1. Mở [Tổng quan](http://127.0.0.1:8097/) và nhấn **Theo dõi** để lọc đồng thời bản đồ và danh sách. Nhấn lại để bỏ lọc. Nút mũi tên trong bảng thứ hạng mở bảng đối chiếu tất cả lưu vực đang lọc.
2. Gõ mã lưu vực hoặc địa danh như `Moc Chau`, chọn kết quả để đưa bản đồ đến vị trí đó. Trong **Lớp bản đồ**, chọn nền tối, sáng hoặc ảnh vệ tinh Sentinel‑2 năm 2020, chỉnh độ đậm của lớp chuyên đề và bật các lớp tham chiếu. Nút ngắm đưa về toàn vùng.
3. Chọn lưu vực, đổi cửa sổ và xem từng tín hiệu so với ngưỡng. Cuộn khung phải để mở biểu đồ. Chọn một mốc trên biểu đồ hoặc thanh phát lại để đồng bộ giờ trên bản đồ.
4. Mở **Tác động** để phóng to, lọc đồ thị và xem bằng chứng của từng quan hệ. Trong **So sánh tuyến**, bật ghim A hoặc B rồi bấm lên một điểm có sẵn hoặc một đoạn đường. Có thể dùng ô tìm kiếm trên bản đồ để zoom đến địa điểm trước khi ghim. Mở phần đồ thị dưới kết quả tuyến để xem các quan hệ giữa đoạn đường và lưu vực. Khi đổi giờ, hệ thống đối chiếu lại điểm với mạng đường của bản công bố mới.
5. Mở [Sự kiện](http://127.0.0.1:8097/events) để lọc hồ sơ theo năm, loại sự kiện hoặc **Có bản phát lại**. Với hồ sơ có phiên tương ứng, chọn **Mở phát lại trận này**.
6. Mở [Thông tin Sơn La](http://127.0.0.1:8097/sonla) để xem dân số, sông, đường và công trình từ dữ liệu Silver đã công bố. Bảng dân số ghi độ phủ WorldPop theo từng xã, phường. Mở [Phương pháp](http://127.0.0.1:8097/methods) để đọc công thức và tài liệu tham khảo.

## Cách đọc dữ liệu

**Hiện tại** là giờ trên thiết bị quy đổi sang UTC+7, tự cập nhật mỗi phút. **Giờ hiệu lực** là mốc của bản đánh giá hoặc phiên phát lại. Khi Live chỉ có thời tiết, **Mốc nguồn** lấy mốc mới nhất giữa giờ kết thúc cửa sổ mưa và giờ phát hành dự báo. Xem khung bên phải để biết khoảng đo, tuổi số liệu mưa và thời hạn dự báo của từng nguồn.

Khi đổi lưu vực, chờ thông báo đang tải biến mất. Nếu mốc nguồn vẫn cũ, kiểm tra [luồng Live và các DAG cập nhật](../../docs/runbooks/live_grid_weather.md). Mở trang web không tự kích hoạt thu nhận dữ liệu.

- **Tổng quan, bản đồ và lưu vực** hiển thị thứ hạng, mưa, CN, mưa dư, runoff và độ ẩm theo cửa sổ 1/3/6 giờ. Chọn lưu vực để xem nguồn, độ phủ, ngưỡng và căn cứ đánh giá đã lưu.
- **Phơi nhiễm và KG** đọc tác động đã công bố, mở lớp sông, công trình và đường có trong kết quả, và truy vấn quan hệ lân cận hoặc thượng/hạ lưu tối đa hai bước theo phiên bản graph của release.
- **Tác động** chồng lớp KG lên bản đồ nguy cơ 3 giờ. Từ bản đồ nguy cơ, chọn **Xem tác động và KG** để xem lưu vực đang chọn. Mỗi nút có vị trí trong mạng đã mở có một điểm đại diện, kể cả đoạn đường và đoạn sông. Bấm điểm để mở tiếp nhánh. Màu lưu vực thể hiện mức ưu tiên, mũi tên xanh chỉ chiều về hạ lưu. Tắt **Liên kết KG** để xem riêng lớp nguy cơ.
- **Đồ thị tri thức** ở bảng bên cạnh dùng cùng mạng đã mở. Bấm **Phóng to** để xem chi tiết, kể cả các nút thiếu tọa độ. **Tải thêm quan hệ** mở trang tiếp theo cho nút có nhiều liên kết. Nhãn cạnh mô tả quan hệ dòng chảy, giao cắt hoặc tiếp cận. Số liệu phơi nhiễm tiềm năng nằm trong phần tác động.
- Cả hai chế độ KG có mặt trong Replay, Live khi đã có bản công bố, và Mô phỏng khi đã có tác động tạm. Các nhánh của mốc mô phỏng tạm được đọc theo đúng phiên, revision và phiên bản đồ thị.
- **Sự kiện lịch sử** hiển thị hồ sơ, bằng chứng và liên kết tới các phiên **Phát lại lịch sử** tương ứng. Có thể phát, tạm dừng và tua từng giờ. Bản đồ, biểu đồ, tác động và tuyến cùng ghim theo mốc. Giờ thiếu release vẫn giữ ranh giới và hiện trạng thái thiếu đánh giá.
- **So sánh tuyến** ghim A/B tại điểm nối vào mạng. Đường xanh là tuyến theo mức cảnh báo, tím là tuyến phụ khi có, nét chấm là tuyến ngắn nhất để đối chứng. Có thể bật chính sách bảo thủ và xét trước 1–6 giờ. Khi thiếu mốc xét trước, giao diện báo thiếu căn cứ cho tuyến theo rủi ro. Release thử nghiệm hiện nhãn **Mô phỏng**.
- **Trực tiếp** theo dõi cập nhật qua SSE và kiểm tra định kỳ. Kết quả thời tiết tạm hoặc Silver có nhãn riêng. Phần CURRENT/PROJECTED hiển thị trạng thái chờ khi chưa có Gold tương ứng.
- **Xem lại trong Trực tiếp** chọn ngày giờ hoặc lùi, tiến từng giờ theo UTC+7. Mưa và runoff đọc dữ liệu lưu tại giờ được chọn. Tác động dùng bản công bố đúng giờ nếu có. **Về hiện tại** tiếp tục nhận cập nhật trực tiếp.
- **Dự báo mưa theo phút** trong chế độ Trực tiếp lấy dữ liệu Tomorrow.io tại điểm đã cấu hình. Chọn lưu vực và điểm, nhập mã `LIVE_MONITOR_OPERATOR_TOKEN` rồi bấm **Xem dự báo** để mở phiên 30 phút hoặc dùng lại phiên đang mở. Bản mới cập nhật trên biểu đồ qua SSE. Phần này hiển thị được khi chưa có release Gold.
- Dùng `/events`, `/impact`, `/routing` hoặc `/basins/<basin_id>` để mở thẳng màn hình. Mở timeline cụ thể qua `?replay=<replay_run_id>`, release hồi cứu qua `?release=<release_id>` và Live qua `?mode=live`. Với release nhiều mốc, thêm `&target=<ISO-8601>`.

Nginx phục vụ UI và chuyển các request `/api/` tới FastAPI qua mạng Compose.
Các request dự báo tại điểm đi qua `live-api`. Xem [cách khởi tạo ledger,
bật streaming và mở phiên Tomorrow.io](../../docs/tomorrow_pilot_manual.vi.md#chạy-trên-dashboard-chính).

FastAPI chuyển hai request định tuyến sang `dashboard-routing`, dịch vụ dùng lại
graph và thuật toán của panel định tuyến. Cả ba service chạy trong profile `query`.
[Công bố và kiểm tra timeline Historical Replay](../../docs/runbooks/historical-replay.md) · [Kiểm tra API và release mẫu](../../docs/runbooks/dashboard-release-smoke.md).

Đánh giá 1/6 giờ dùng để đối chiếu. Tác động và định tuyến vẫn theo đánh giá chính 3 giờ. Thời gian hiển thị theo UTC+7. Mô phỏng phục vụ nghiên cứu.

Ghim tự chọn và [địa danh bổ sung](../../docs/runbooks/road_access_study/README.md) dùng cho mô phỏng. Mỗi ghim cần ghép được với một đoạn đường hợp lệ trong 100 m. Khi có nhiều đường ở khoảng cách tương đương, hãy ghim lại xa giao lộ. Sau khi tính tuyến, A/B nằm tại vị trí đã ghép. ETA tính theo các đoạn mạng đường. [Độ phủ và cách kiểm tra](../../docs/runbooks/road_coverage_son_la.md).

## Ngưỡng Live thử nghiệm

Bật `DASHBOARD_LIVE_TRIAL_ENABLED=true` trong `.env` và chọn basin
trong chế độ **Trực tiếp** để xem khung **Thử nghiệm ngưỡng Live**.
Kết quả tạm thời từ Redis so mưa PDIR‑Now 1/3/6 giờ với P99 và mưa dư
3 giờ với P95. Thẻ hiển thị mốc nhận và công bố cùng bằng chứng P99
của lưu vực thượng nguồn trực tiếp từ KG. Bộ ngưỡng dùng CN II,
khoảng khô 5 giờ và áp dụng tháng 6–9 theo giờ Việt Nam. Khi chưa
có kết quả tạm, phép đối chiếu từ Silver có thêm dòng Policy A dùng
runoff GFS. Mưa GSMaP NOW vẫn có thẻ thời tiết riêng.

Chọn lớp **Nguy cơ thử nghiệm** để xem toàn bộ 179 lưu vực trong
cùng một revision. Chú giải tách trạng thái thiếu dữ liệu, chưa đủ
điều kiện phân loại và chưa có ngưỡng áp dụng. Có thể xem
[mô phỏng 26–28/07/2025](http://127.0.0.1:8097/?mode=live&threshold_demo=2025-07)
và đổi từng mốc giờ sau khi tạo hồ sơ kiểm thử theo
[runbook Live](../../docs/runbooks/live_grid_weather.md).

[Quy trình và kết quả hiệu chỉnh](../../docs/calibration/son-la-live-rainy-reference-20261216.md)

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

Web đóng gói font, địa danh và [các lớp tham khảo](public/geography/credits.txt). Lớp ranh xã hiển thị 75 xã, phường năm 2025. Lớp ranh huyện hiển thị 12 huyện, thành phố theo địa giới năm 2020. Khi chọn nền vệ tinh, trình duyệt tải ảnh Sentinel‑2 năm 2020 từ EOX qua Internet.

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

Bộ test mặc định dùng fixture Playwright. Vite trả 404 cho yêu cầu API chưa có
fixture trong lần chạy test. GitHub Actions chạy bộ này với Node.js 22 và
Chromium. Job kiểm thử Compose chỉ đọc cấu hình đã sinh.

### Kiểm tra replay qua cổng công khai

Lấy ID phiên đã công bố từ `/api/v1/public/replays?scope_id=<scope_id>`.
Đặt `DASHBOARD_REPLAY_ID` theo phiên muốn kiểm và chạy từ `web/dashboard`.

```bash
DASHBOARD_DATA_SMOKE=1 DASHBOARD_TEST_URL=http://127.0.0.1:8097 \
  DASHBOARD_REPLAY_ID="$DASHBOARD_REPLAY_ID" \
  npx playwright test published-data.spec.ts --workers=1 --grep 'only public API'
```

### Kiểm tra KG và định tuyến bằng tài khoản thử nghiệm

Trên stack thử nghiệm đã có dữ liệu phát lại, chạy
`.venv/bin/python tools/smoke/dashboard_oidc.py --serve` từ thư mục gốc.
Giữ phiên này hoạt động trong khi chạy Playwright. Dùng trường `dashboard`
trong JSON của công cụ làm `DASHBOARD_TEST_URL`, trường `analyst_state`
làm `DASHBOARD_ANALYST_STATE` và trường `officer_state` làm
`DASHBOARD_OFFICER_STATE`. Các tệp phiên chứa cookie thử nghiệm và nằm trong
thư mục tạm của công cụ.

Đặt `DASHBOARD_REPLAY_ID` cho phiên ngắn của bộ mẫu 26–27/07/2025.
Đặt thêm `DASHBOARD_FULL_REPLAY_ID` cho phiên đủ 12 mốc của cùng bộ mẫu
để chạy ca điều phối. Mặc định bài kiểm tra dùng hai lưu vực `4120068000`
và `4121025390` tương ứng. Các biến `DASHBOARD_SHORT_REPLAY_BASIN` và
`DASHBOARD_FULL_REPLAY_BASIN` đổi lưu vực khi cần.
Đặt `DASHBOARD_EXPECT_WINDOWS=1,3,6` khi kiểm release ghim đủ ba cửa sổ.
Bài test kiểm giá trị mưa thực trong từng cửa sổ được yêu cầu.

```bash
DASHBOARD_DATA_SMOKE=1 npx playwright test published-data.spec.ts --workers=1
```

Bỏ qua bài kiểm thử dữ liệu đã công bố khi thiếu ID hoặc thiếu phiên OIDC
cần thiết. Workflow có lượt chạy lakehouse thử theo yêu cầu để kiểm tra nạp
DAG, Spark ghi Iceberg và cổng dashboard với catalog tạm. Bộ đó dùng dữ liệu
mẫu của smoke Spark.
