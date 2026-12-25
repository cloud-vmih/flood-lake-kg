# Review FloodLakeKG Sơn La ngày 24/12/2026

## Kết luận

**Phần thuyết phục nhất là khả năng giải thích một kết quả hồi cứu từ dữ liệu nguồn đến từng lưu vực và đối tượng hạ tầng.** Nhóm đã dựng được lakehouse có dữ liệu thật, quy trình xử lý theo phiên bản, đồ thị tri thức và ứng dụng tra cứu. Có thể dùng dự án để trình diễn kỹ thuật dữ liệu, phân tích một sự kiện đã xảy ra và thử kịch bản giả định.

**Chưa đủ bằng chứng để kết luận về khả năng cảnh báo sớm hoặc hướng dẫn sơ tán ngoài thực địa.** Thiếu nhãn lũ đã xác minh theo lưu vực và thời gian, chưa công bố đánh giá Live trên máy được kiểm tra và chưa có điểm sơ tán được xác minh trong bộ khảo sát. Ưu tiên trước mắt là làm cho dữ liệu trên màn hình khớp với bản công bố, phục hồi luồng chạy ổn định và thiết lập phép đánh giá độc lập.

**Ba việc nên làm trước demo** là làm rõ nguồn và độ phủ 1/3/6 giờ, xử lý 12 test Python đang lỗi và kiểm tra lại luồng mô phỏng cùng quyền truy cập nội bộ. Bảng ưu tiên ở mục 6 có tiêu chí nghiệm thu cho từng nhóm việc.

Phạm vi gồm nhánh `main` tại `7dcb33b` cùng thay đổi chưa commit, cấu hình, các luồng xử lý chính, API, web, test và tài liệu. Số liệu vận hành được đọc trên máy local vào tối 24/12/2026 theo giờ Việt Nam. Số đếm toàn bảng có thể chứa nhiều phiên bản. Kết quả kiểm tra API phản ánh các container đang chạy, có thể khác mã nguồn chưa build lại. Không chạy lại ingest, ghi vào lakehouse, kích hoạt DAG hay thay đổi trạng thái dịch vụ.

## 1. Các phần đạt được

| Hạng mục | Kết quả kiểm tra | Giá trị đối với đồ án |
| --- | --- | --- |
| Khu vực nghiên cứu | Lệnh `audit-aoi-coverage` xác nhận bộ AOI đã chốt, hình học hợp lệ, đủ 179 lưu vực L12 trong AOI quốc gia, diện tích chưa phủ 0 m². Trino cũng trả 179 ID lưu vực riêng biệt. | Có kiểm tra đầu vào không gian tái lập được. Phép đo này chỉ xác nhận quan hệ bao phủ giữa hai AOI. |
| Lakehouse và chất lượng | Trino có 10 bảng Bronze, 29 Silver, 8 Gold, 13 Meta, 2 Quarantine. Có kiểm tra checksum, quy tắc chặn công bố, tách dòng lỗi và ghi nguồn gốc dữ liệu. | Có thể truy ngược bản kết quả tới các phiên bản bảng đầu vào và kiểm tra lại khi xử lý lỗi. |
| Tích hợp địa không gian | Silver có 43.512 dòng sông, 335.820 dòng cạnh đường, 27.972 dòng giao cắt, 277 dòng công trình và 2.461.357 dòng lưới dân số. | Nhiều lớp dữ liệu dùng chung đơn vị phân tích lưu vực. Muốn thống kê đối tượng thực tế cần lọc đúng phiên bản và ranh giới. |
| Thời tiết và streaming | API công khai trả 179 ID lưu vực cùng ba nguồn tạm tính GSMaP NOW, PDIR-Now và GFS. Collector có hàng đợi SQLite, Kafka xác nhận sau xử lý, bản tin không hợp lệ có luồng cách ly. Redis có hạn dùng, Silver hỗ trợ tra cứu lại. | Có thể hiển thị quan trắc và dự báo thời tiết trong lúc chờ kết quả chính thức của pipeline. Cần kiểm tra độ phủ giá trị theo từng nguồn và giờ. |
| Phương pháp Gold | Tính mưa, mưa dư SCS–CN và runoff theo cửa sổ. Bộ thử nghiệm PDIR có P99 mưa 1/3/6 giờ cho 179/179 lưu vực, P95 mưa dư 3 giờ cho 107/179. [Cấu hình](../config/pipelines/gold/live_pdir_gfs_trial.json) | Có thể giải thích nguồn, mùa, điều kiện đủ dữ liệu và ngưỡng. Hàm quyết định Live giữ trạng thái chưa phân loại nếu chỉ có một tín hiệu hợp lệ và tín hiệu đó dưới ngưỡng. |
| KG và tác động | Đồ thị có phiên bản, bước dựng, kiểm tra và công bố `READY`. 24 bản công bố hồi cứu tham chiếu 3 phiên bản graph và 1 phiên bản đường. Trạng thái đường có chiều, căn cứ đóng đường và lý do thiếu dữ liệu. | Có cơ chế giải thích quan hệ lưu vực, sông, đường, công trình và so sánh tuyến theo cùng bản công bố. Chưa xác minh trực tiếp toàn bộ đồ thị đang phục vụ. |
| Replay, mô phỏng và web | Manifest có 24 bản hồi cứu trên 13 mốc đích riêng biệt và 7 bản mô phỏng. API công khai liệt kê 3 timeline, dài 4, 4 và 12 mốc. Cả 20 mục đều có tham chiếu bản công bố. | Có thể kể lại diễn biến theo giờ. Các timeline chồng thời gian và cùng thuộc một sự kiện, không thể tính thành ba trận lũ độc lập. |
| Phân quyền và kiểm thử | Có cổng người dân, chuyên viên và cán bộ. API tách dữ liệu công khai, kiểm tra vai trò và địa bàn. Có unit test, contract test, integration test, Playwright và hướng dẫn vận hành. | Kiểm tra được nhiều tầng. Cần bổ sung kiểm thử có phiên đăng nhập và kiểm tra nội dung dữ liệu thật. |

Các điểm vào để đọc code gồm [chất lượng](../src/flashflood_data/shared/quality/coordinator.py), [streaming](../src/flashflood_data/live/grid_services.py), [ngưỡng Live](../src/flashflood_data/live/threshold_policy.py), [đồ thị](../src/flashflood_data/pipelines/knowledge_graph/README.md), [phân loại tác động](../src/flashflood_data/pipelines/gold_impact/exposure.py) và [phân quyền](../src/flashflood_data/serving/access.py).

## 2. Hạn chế cần xử lý trước khi demo

### 2.1. Bản đồ trả đủ hình học dù thiếu đánh giá Gold 1 và 6 giờ

Đối chiếu cùng bản hồi cứu `risk-release-76a61da4b3b9d801580f4f44ea7916d417776aab1def0623b0cf59efb73535ea`, mốc 06:00 ngày 27/07/2025 giờ Việt Nam. Đếm giá trị khác null, có tính cả lượng mưa 0 mm.

| Cửa sổ | Hình lưu vực từ `public/basins` | Có mưa trong đánh giá Gold | Có mưa từ `public/rain` | Nguồn lớp mưa | Thời gian gọi lớp mưa |
| --- | ---: | ---: | ---: | --- | ---: |
| 1 giờ | 179 | 0 | 179 | Silver ERA5-Land, PARTIAL | 10,68 giây |
| 3 giờ | 179 | 179 | 179 | Gold, PUBLISHED | 1,93 giây |
| 6 giờ | 179 | 0 | 179 | Silver ERA5-Land, PARTIAL | 31,19 giây |

Đây là một lượt đo trên máy đang chạy test, chưa phải thống kê hiệu năng. Mưa từ Silver có giá trị ở cả 179 lưu vực vẫn mang nhãn `PARTIAL` theo cách trả kết quả của API. Ở 3 giờ, 173 dòng đánh giá có trạng thái `OK` và 6 dòng `PARTIAL`.

- [Gold tạo ID riêng theo cửa sổ](../src/flashflood_data/pipelines/gold_basin_flood_assessment/publish.py#L188). [Impact](../src/flashflood_data/pipelines/gold_impact/inputs.py#L244) chỉ ghim bộ 3 giờ, đúng với mục đích tính tác động. Cả 24 manifest hồi cứu đều chỉ tham chiếu một bộ 3 giờ. Bảng Gold hiện có cả số đo 1 và 6 giờ ở mốc đã kiểm tra, với nhiều bộ khác nhau và trạng thái chưa hiệu chỉnh.
- [Truy vấn bản đồ](../src/flashflood_data/serving/impact/repository.py#L224) lọc theo cả ID đã ghim và cửa sổ yêu cầu. Phép nối trái vẫn giữ ranh giới khi không có bản ghi đánh giá khớp. [Chuỗi Replay](../src/flashflood_data/serving/replay/series.py#L48) cũng phụ thuộc danh sách ID này. [Bài smoke](../web/dashboard/tests/published-data.spec.ts#L25) đếm hình, chưa kiểm tra số đo.
- [Lớp mưa riêng](../src/flashflood_data/serving/rain.py#L81) có thể lấy lại dữ liệu từng giờ từ [Silver](../src/flashflood_data/serving/live/grid.py#L85). Snapshot được lấy theo lần audit gần nhất khi nạp dữ liệu. Kết quả dự phòng có thể thay đổi sau backfill dù ID hồi cứu giữ nguyên. [Runbook hiện có](runbooks/dashboard-release-smoke.md) đã ghi nhận thiếu cửa sổ trên bản cũ.

**Đề xuất.** Giữ tác động và định tuyến theo 3 giờ. Với màn phân tích, ghim riêng bộ số đo 1/3/6 giờ tương thích về thời gian, phiên bản lưu vực, dữ liệu đầu vào và cấu hình. Với bản cũ, công bố rõ cửa sổ nào có dữ liệu và nguồn dự phòng, trả kèm phiên bản Silver. Đọc cả khoảng 6 giờ trong một truy vấn trên cùng snapshot để tránh gọi nối tiếp từng giờ. Không nối bừa các bộ cùng thời điểm.

**Nghiệm thu.** Một bộ thử có đủ ba cửa sổ phải khớp số đo tại các lưu vực mẫu với Gold. Bộ chỉ có 3 giờ phải báo thiếu 1/6 giờ hoặc ghi rõ nguồn thay thế. Kiểm tra giá trị null, 0 mm và dữ liệu một phần. Chạy lại cùng bản đã ghim sau khi có dữ liệu mới và đối chiếu kết quả.

### 2.2. Độ ổn định của Airflow và các dịch vụ phụ thuộc

Khoảng 21:26 ngày 24/12, bảng metadata có 42 bản ghi DAG, 20 đang mở, không có lỗi import được lưu. Theo thời điểm bắt đầu trong 24 giờ trước lần đọc, có 83 lượt thành công, 7 thất bại và 3 đang chạy. Các lượt chạy thất bại gồm 2 thu thập tin lũ, 2 GFS, 1 GSMaP NOW và 2 cập nhật Silver thời tiết. Một số luồng thời tiết đã chạy thành công sau đó.

Log task có lỗi đọc/ghi MinIO quá hạn, PostgreSQL đang phục hồi, xung đột ghi `pipeline_runs` và `object_lifecycle`, cùng lỗi nạp DAG quá 30 giây. Đây là các lỗi quan sát được ở nhiều lần thử. Chưa có bằng chứng quy tất cả về một nguyên nhân. [Cơ chế ghi Meta](../src/flashflood_data/storage/iceberg_tables.py#L568) đã thử lại với thời gian chờ tăng dần cho một số bảng. [Cấu hình đang sửa](../compose.yaml#L668) tăng timeout riêng cho DAG processor. Cần đo thêm tiến trình nạp DAG khi task bắt đầu.

**Đề xuất.** Theo dõi lần thành công cuối theo nguồn, thời gian từ lúc có dữ liệu đến khi công bố, số lần xung đột ghi và độ trễ Kafka. Kiểm tra các dịch vụ phụ thuộc trước khi xử lý lô. Gom các lần ghi Meta, giới hạn ghi đồng thời vào bảng có xung đột, đối soát trạng thái sau lỗi chưa rõ kết quả commit. Với tin lũ, kiểm tra các bài đã ghi trước khi xử lý lại phần tồn. Kiểm tra độ mới của graph vì `kg_graph_sync` đang tạm dừng trên máy này.

**Nghiệm thu.** Chạy thử trên môi trường tách biệt qua một chu kỳ thu thập tin và nhiều chu kỳ thời tiết. Ghi nhận kết quả khi một dịch vụ tạm ngắt rồi khôi phục, kiểm tra không thiếu giờ, không tạo bản ghi trùng và mỗi kết quả có audit tương ứng.

### 2.3. Trạng thái mô phỏng thiếu đồng bộ

`simulation-worker` liên tục khởi động lại do không phân giải được `simulation-redis:6379`. Redis mô phỏng và API mô phỏng đã dừng, dispatcher vẫn chạy. Nginx [trả về cờ tắt](../infra/docker/dashboard/default.conf#L53) cả khi dịch vụ không truy cập được. GET trả 200 ở đây không xác nhận luồng đang hoạt động. [Makefile](../Makefile#L69) có đường bật cả stack ép cờ mô phỏng, trong khi lệnh bật riêng đọc cấu hình môi trường.

**Đề xuất.** Đồng bộ cờ và vòng đời của cả nhóm dịch vụ mô phỏng. Tách trạng thái đã tắt chủ động với mất kết nối trong trang vận hành. Bổ sung tín hiệu sống của worker, thời điểm xử lý gần nhất và cảnh báo số lần khởi động lại. Khi bật, thử một mốc mưa bằng Redis mô phỏng và kiểm tra không tạo bản công bố Live. Khi tắt, xác nhận không có worker lặp khởi động.

## 3. Hạn chế về phương pháp và mức độ kiểm chứng

### 3.1. Độ phủ dữ liệu và độ chính xác của phương pháp là hai câu hỏi riêng

Trino ghi nhận 31 dòng tin báo Bronze, 3 sự kiện trong `silver.observed_flood_event` và 25 liên kết trong `silver.event_basin`. Toàn bộ 25 liên kết là `admin_reference` với `footprint_verified=false`. Một tin báo có thể được nhiều báo dẫn lại hoặc liên quan nhiều lưu vực. Không thể coi 25 liên kết là 25 ca lũ đã xác nhận. Cả 6 bản ghi chạy Replay trong Gold gắn với cùng một ID sự kiện.

| Phép thử trong hồ sơ dự án | Điều có thể kết luận | Giới hạn |
| --- | --- | --- |
| [Policy A hồi cứu ERA5-Land](calibration/son-la-policy-a.md) | Có chia giai đoạn tham chiếu 2022–2023, lựa chọn 2024 và kiểm tra 2025. Trong hai tháng 7–8/2025, 11,81% dòng phân loại được có ít nhất một cờ. | Tỷ lệ này đo khối lượng cần xem xét. Tại lưu vực ứng viên 4121027490, cờ đầu xuất hiện lúc 01:00 ngày 27/07, sau mốc lời kể tối 26/07. Vị trí chưa đủ chắc để tính độ trễ phát hiện. |
| [PDIR-Now thử nghiệm](calibration/son-la-live-method-20261217.md) | Hồ sơ 72 giờ có 12.888 lượt lưu vực–giờ, gồm 9 ưu tiên, 474 theo dõi, 5.914 không gắn cờ và 6.491 chưa phân loại, tương đương 50,36% chưa phân loại. | Hai tín hiệu mưa và mưa dư bắt nguồn từ cùng chuỗi mưa. Ngày giờ phát hành lịch sử chưa được xác định đầy đủ. Đợt này đã tham gia phát triển quy tắc, không dùng làm bằng chứng kiểm chứng độc lập. |
| [Thử khoảng khô 5 và 6 giờ](calibration/son-la-live-rainy-reference-20261216.md) | Phương án 5 giờ có thêm giờ tính được mưa dư nhưng số lưu vực đủ ngưỡng mưa dư giảm từ 113 xuống 107. | Không thể chọn phương án tốt hơn chỉ bằng cách đếm số cờ. Cần đối chiếu theo đợt lũ độc lập và lý do thiếu dữ liệu. |

**Đề xuất thực nghiệm.**

1. Chuẩn hóa từng sự kiện với thời gian bắt đầu dạng khoảng, vị trí hoặc vùng được xác minh, nguồn độc lập, mức tin cậy và người duyệt. Tách riêng liên kết hành chính, vị trí đã xác nhận và vùng ngập. Những giờ không có tin báo vẫn là chưa gán nhãn.
2. Tách dữ liệu theo đợt mưa và năm, giữ nguyên bộ kiểm tra sau khi chốt cấu hình. Chỉ sử dụng dữ liệu mà tại thời điểm giả lập hệ thống thực sự có thể nhận được. Nếu không có thời điểm phát hành lịch sử, báo riêng phần đó.
3. So sánh ngưỡng mưa đơn thuần với mưa kết hợp SCS–CN trên cùng mẫu. Thử riêng tác dụng thông tin thượng nguồn. Đo tỷ lệ sự kiện được phát hiện, báo sai trên mẫu có xác minh, phân bố thời gian báo trước, tỷ lệ chưa phân loại và khối lượng cờ theo ngày. Công bố mẫu số và số ca độc lập cho từng chỉ số. Khi chưa có nhãn phù hợp, chỉ báo cáo độ phủ, tải cờ và các ca minh họa.
4. Phân tích 72 lưu vực thiếu P95 mưa dư theo độ ổn định, CN, chuỗi mưa và lịch sử khởi tạo. Bổ sung mùa dữ liệu trước khi cân nhắc nới điều kiện. Hiệu chỉnh riêng từng sản phẩm và mùa.

### 3.2. Dự báo thời tiết, đánh giá hiện tại và dự báo nguy cơ lũ

API Live trả `NO_DATA` cho bản đánh giá operational mới nhất. [Lịch Gold PDIR](../airflow/dags/gold_live_assessment.py#L18) phụ thuộc cờ tính năng và chạy trong tháng 6–9. [Lịch Gold tổng quát](../config/pipelines/gold/basin_flood_assessment.yaml) mặc định tắt. Kết quả tháng 12 phù hợp với giới hạn này. Chưa thể kiểm chứng chuỗi Live đến Impact trong mùa áp dụng chỉ bằng lần kiểm tra hiện tại.

[Giao diện](../web/dashboard/src/App.tsx#L847) có lựa chọn “Dự báo lũ đã công bố”. [Mô hình Impact](../src/flashflood_data/pipelines/gold_impact/models.py#L124) chỉ nhận `CURRENT`. [DAG dự báo mưa](../airflow/dags/gold_forecast_rainfall_outlook.py) lưu số liệu thử nghiệm, không phát hành `PROJECTED`. Mọi bản trong manifest đều là `CURRENT`. [API công khai](../src/flashflood_data/serving/public.py#L25) cũng lược bỏ `calibration_status`, nên thẻ tra cứu khó phân biệt bộ ngưỡng thử nghiệm với bộ đã kiểm chứng dù web có lưu ý nghiên cứu chung.

**Đề xuất.** Chỉ cho chọn sản phẩm dự báo lũ khi có bản phù hợp hoặc giải thích rõ tính năng đang chờ dữ liệu. Trả trạng thái hiệu chỉnh và lý do chưa có kết quả theo từng sản phẩm. Phân biệt ngoài mùa, dữ liệu quá hạn, thiếu đầu vào, chưa công bố và dịch vụ gặp lỗi. Hiển thị mốc hiệu lực và nhãn thử nghiệm cạnh kết quả người dân xem. Khi có dự báo nguy cơ lũ, đánh giá riêng từng khoảng dự báo.

### 3.3. Phơi nhiễm và khả năng đi lại

[Nghiên cứu tiếp cận](runbooks/road_access_study/README.md) đã bổ sung điểm dân cư giúp cả 75/75 xã, phường có điểm đại diện trong kịch bản khảo sát. Trong [45 điểm đến cần rà soát](runbooks/road_access_study/destinations.csv), 16/22 cơ sở y tế đã ghép vào mạng, 6 còn mơ hồ và 0/45 điểm có xác nhận sơ tán. [Bản đo đường](runbooks/road_coverage_son_la.md) dùng hạ tầng OSM năm 2026 để khảo sát trận lũ năm 2025. Mạng, mặt đường, tốc độ và trạng thái thực địa có thể khác thời điểm đó.

**Đề xuất.** Ưu tiên xác minh cổng của 6 cơ sở y tế còn mơ hồ, đường vào, thời điểm hoạt động và sức chứa điểm đến. Tách phần đường bị loại vì thiếu dữ liệu khỏi phần có báo cáo đóng đường. Điểm tự ghim trong AOI có thể nối xa hơn 100 m theo [thuật toán](../src/flashflood_data/serving/routing/pins.py#L92). Hiển thị rõ khoảng nối chưa kiểm chứng ngay khi chọn điểm và đồng bộ mô tả trong [hướng dẫn định tuyến](runbooks/road_routing_accessibility.md#L157) với tài liệu khảo sát cũ. Báo cáo phơi nhiễm theo lưu vực riêng với thiệt hại quan sát được.

### 3.4. Trải nghiệm tra cứu công khai

Mở `/tra-cuu` bằng Chrome ở 1366 × 768 và 390 × 844 với dữ liệu từ localhost, chỉ cho phép yêu cầu GET nội bộ. Cả hai kích thước đều hiển thị bản đồ, không tràn ngang và không ghi nhận lỗi JavaScript ở lần mở này. Khi tìm lưu vực `4121027490` trên điện thoại, hệ thống hiển thị 0 mm GSMaP NOW tạm tính trong khoảng 20:30–21:30 và dòng “Chưa có đánh giá nguy cơ lũ mới”. Đây là cách phân biệt hợp lý giữa số đo 0 và thiếu đánh giá.

- Ở chiều rộng 390 px, ô tìm kiếm chỉ hiện được phần đầu gợi ý. Phần bản đồ bắt đầu ở khoảng 640 px tính từ đầu màn hình. Nên cho ô tìm kiếm một hàng riêng, thu gọn các nút lớp bản đồ và đưa kết quả địa bàn lên trước các điều khiển ít dùng.
- [Thẻ mưa lớn nhất](../web/dashboard/src/features/basins/ResidentSummary.tsx#L18) lấy dữ liệu Gold 3 giờ nên có thể hiện “Chưa có dữ liệu” dù đã có quan trắc tạm. Ghi rõ “Mưa 3 giờ theo đánh giá” hoặc thêm một thẻ thời tiết cùng nguồn, cùng khoảng đo và có nhãn tạm tính. Không cộng ngầm các nguồn khác nhau.
- [Danh sách lưu vực](../web/dashboard/src/features/basins/ResidentSummary.tsx#L31) sắp xếp theo `priority_rank`, nhưng trường này không có trong [dữ liệu công khai](../src/flashflood_data/serving/public.py#L26). Nếu cần ưu tiên lưu vực đáng chú ý, sắp xếp theo mức đã công khai, sau đó theo mã để ổn định thứ tự. Kiểm thử với tài khoản ẩn danh và tập dữ liệu đảo thứ tự.

## 4. Bảo trì và khả năng tái lập

- **Kiểm thử.** Bổ sung CI chạy Ruff, pytest, TypeScript, build web, Playwright và kiểm tra Compose. Tạo lượt riêng dùng đúng image Airflow, Spark/Sedona, catalog thử nghiệm và tài khoản kiểm thử có quyền. Các bài kiểm tra dữ liệu thật nên nhận ID qua cấu hình hoặc fixture có phiên bản. Giữ kiểm tra công khai riêng với luồng nội bộ yêu cầu đăng nhập.
- **Khả năng cài mới.** Hai file KG đang sửa import `JOB` từ [`knowledge_graph/__init__.py`](../src/flashflood_data/pipelines/knowledge_graph/__init__.py). File này đang untracked. Nếu chỉ đưa các file được Git theo dõi vào commit, môi trường mới sẽ thiếu định nghĩa. Chạy thử từ checkout sạch với bộ dữ liệu nhỏ có quyền phân phối. Tách hướng dẫn máy mới khỏi hướng dẫn mở dashboard trên kho đã có dữ liệu.
- **Hiệu năng.** Mỗi kết nối [SSE nội bộ](../src/flashflood_data/serving/live/grid.py#L226) kiểm tra bản công bố qua Trino sau ít nhất 5 giây. Nên chia sẻ kết quả theo phạm vi và sản phẩm với bộ nhớ đệm ngắn hoặc dùng thông báo khi công bố. Đo p50, p95 và số truy vấn khi có nhiều người xem. Ưu tiên giảm truy vấn đọc Silver nối tiếp cho lớp mưa lịch sử.
- **Cấu trúc.** [App.tsx](../web/dashboard/src/App.tsx) có 1.535 dòng, [runtime thời tiết](../src/flashflood_data/pipelines/weather_ingest/runtime.py) có 1.838 dòng. Tách các phần thường thay đổi độc lập như chọn chế độ, đồng bộ mốc thời gian, tệp đầu vào, ghi Bronze và phục hồi. Giữ kiểm thử cho từng hành vi trước khi tách. Tránh đặt mặc định 179 lưu vực ở nhiều nơi nếu định nhân rộng ra tỉnh khác.
- **Tài liệu.** Số liệu trong README là các đợt kiểm kê trước đây. Nên sinh bảng kiểm kê kèm ngày, phiên bản và phạm vi tự động. [Runbook smoke](runbooks/dashboard-release-smoke.md) còn hướng dẫn Swagger trong khi [API tắt đường dẫn tài liệu](../src/flashflood_data/serving/app.py#L87). Thay bằng lệnh gọi API công khai và ghi rõ điều kiện đăng nhập cho API nội bộ.

## 5. Kết quả kiểm tra và chẩn đoán

| Kiểm tra | Kết quả |
| --- | --- |
| `make test` | 2.167 đạt, 12 lỗi, 44 bỏ qua, 37 cảnh báo trong 217,88 giây. Có cảnh báo khả năng không tương thích nhị phân NumPy khi thử NetCDF. Nên kiểm tra lại trong môi trường dựng mới từ các file khóa phiên bản. Chưa có số liệu độ phủ mã hoàn chỉnh vì lượt đo riêng bị chặn socket nội bộ. |
| `make lint`, `pip check`, `git diff --check`, `docker compose --profile '*' config --quiet` | Đạt trong môi trường hiện tại. `make lint` chỉ quét `src` và `tests`. |
| Ruff mở rộng cho `airflow spark tools` | 3 lỗi ở `tools`. Import chưa sắp xếp tại `dashboard/build_themes.py` và hai file có shebang nhưng thiếu quyền thực thi ở `news_crawl`. |
| `npm run build` | TypeScript và Vite build thành công. Gói BasinMap 965,42 kB sau minify, 263,97 kB gzip. Nên đo thời gian hiển thị bản đồ trên điện thoại trước khi tách thêm mã. |
| Playwright mặc định, Chrome, 1 worker | 50 đạt, 1 lỗi chờ nhãn mô phỏng sau 5 giây, 2 bài dữ liệu thật bỏ qua theo cấu hình. Ca lỗi tại [simulation.spec.ts](../web/dashboard/tests/simulation.spec.ts#L87) đạt 2/2 lần chạy riêng. Một số bài gọi API pilot cổng 8092 trong khi dịch vụ tắt. Nên cô lập các request ngoài phạm vi bài test. |
| Hai bài Playwright trên dữ liệu thật | Cả hai dừng ở HTTP 401 khi gọi `/api/v1/replays/{id}/slots` do thiếu phiên nội bộ. Cùng hai ID qua `/api/v1/public/replays/{id}/slots` trả 200, có 4 và 12 mốc. Phần kiểm thử nội bộ KG và so sánh tuyến chưa chạy tới. |

**Hai nhóm kiểm thử Python cần sửa dữ liệu đầu vào.**

1. [Tám ca Weather](../tests/contract/infra/test_weather_campaign_tasks.py#L20) trích thân hàm bằng AST và gán đối tượng giả vào biến toàn cục. [Các import bên trong task](../src/flashflood_data/pipelines/weather_ingest/airflow.py#L170) giờ lấy lớp thật. Đối tượng `{}` bị từ chối trước khi tới logic cần kiểm tra. Dùng `GridRegistration.to_document()` hợp lệ và đúng kiểu ngoại lệ `RepairCampaignActive`. Tốt hơn nữa, tách phần lập kế hoạch khỏi decorator Airflow và gọi thẳng hàm Python.
2. [Bốn ca Gold Impact](../tests/integration/pipelines/test_gold_impact_publish.py#L67) dùng `aoi-v1`. Khi dựng mạng, [PinIndex](../src/flashflood_data/serving/routing/pins.py#L52) gọi [bộ đọc AOI](../src/flashflood_data/pipelines/study_area/routing.py#L137) yêu cầu tiền tố `routing-` kèm 64 ký tự hex. Tạo AOI nhỏ hợp lệ trong thư mục test, giữ riêng một ca xác nhận từ chối ID sai.

Để kiểm tra nguyên nhân, đã chạy riêng bản sao hai file test trong thư mục tạm với một tài liệu lưới hợp lệ, lớp ngoại lệ thật và phiên bản AOI hợp lệ trên máy. Cả 20 ca trong hai file đạt, không thay đổi mã ứng dụng. Đây là kết quả thử giả thuyết. Bộ test gốc trong repo vẫn cần được cập nhật và chạy lại từ checkout sạch.

## 6. Thứ tự cải tiến đề xuất

| Ưu tiên | Việc cụ thể | Tiêu chí kết thúc |
| --- | --- | --- |
| Trước demo | Sửa dữ liệu kiểm thử, đưa file KG còn thiếu vào cùng thay đổi khi commit, đồng bộ nhóm dịch vụ mô phỏng. | Checkout sạch import được DAG. Các test mặc định chạy ổn định. Mô phỏng hoặc tắt hẳn hoặc phát được một mốc trọn vẹn. |
| Trước demo | Nêu đúng phạm vi 3 giờ, nguồn dự phòng 1/6 giờ, cờ ngoài mùa, trạng thái thử nghiệm và khả năng dự phóng. | Người xem phân biệt được số đo, đánh giá hiện tại, hồi cứu và giả lập. Test kiểm tra giá trị thực trong từng cửa sổ. |
| Đợt phát triển tiếp | Ghim số đo theo cửa sổ và snapshot, tối ưu truy vấn lịch sử, bổ sung kiểm thử đăng nhập và theo dõi DAG. | Phát lại cùng một release cho kết quả nhất quán. Có số liệu tốc độ từng endpoint, độ trễ từng nguồn và bằng chứng phục hồi khi có lỗi. |
| Bắt đầu thu thập ngay, trước khi kết luận về độ chính xác | Duyệt nhãn độc lập, khảo sát điểm đến, đánh giá theo từng đợt và so với phương pháp chỉ dùng mưa. | Có tập kiểm chứng độc lập, các chỉ số kèm mẫu số, bằng chứng vị trí và thời gian. Có danh sách những trường hợp hệ thống chưa kết luận được. |

**Cách trình bày khi bảo vệ.** Chọn một mốc trong đợt 26–27/07/2025. Từ một lưu vực, chỉ ra nguồn mưa, cửa sổ, ngưỡng, lý do xếp mức và quan hệ KG tới đối tượng có thể phơi nhiễm. Sau đó đối chiếu bằng chứng sự kiện và nêu phần còn thiếu. Kết thúc bằng màn hình Live ngoài mùa để minh họa cách hệ thống giữ lại dữ liệu thời tiết mà không tự suy diễn mức nguy cơ.

## Phụ lục kiểm tra lại bằng Trino

Các truy vấn sau đọc trạng thái toàn bảng hiện tại. Khi kiểm toán một bản công bố cụ thể, cần đọc đúng snapshot được ghim trong manifest.

**Cửa sổ được tham chiếu.** Lúc review, truy vấn trả 24 bản hồi cứu và 7 bản mô phỏng, tất cả đều ở cửa sổ 3 giờ. Nếu tập tham chiếu thay đổi, đối chiếu thêm thời điểm, cấu hình và chính sách của từng bộ.

```sql
SELECT m.run_mode, a.window_hours,
       count(DISTINCT m.release_id) AS releases,
       count(DISTINCT a.assessment_set_id) AS assessment_sets,
       count(a.rainfall_mm) AS rain_values_after_join
FROM lakehouse.meta.risk_release_manifest m
CROSS JOIN UNNEST(m.assessment_set_ids) AS t(sid)
LEFT JOIN lakehouse.gold.basin_flood_assessment a ON a.assessment_set_id = t.sid
WHERE m.status = 'PUBLISHED'
GROUP BY 1, 2
```

**Bằng chứng sự kiện.** Kết quả lúc review là 25 liên kết của 3 sự kiện, cùng nhóm tham chiếu hành chính, chưa xác nhận vùng ngập.

```sql
SELECT relation_type, footprint_verified, count(*) AS links,
       count(DISTINCT flood_event_id) AS events
FROM lakehouse.silver.event_basin
GROUP BY 1, 2
```
