# FloodLakeKG | Kế hoạch chỉnh sửa báo cáo

**Tài liệu đích** — [Báo cáo → Tiểu luận (đã thêm đủ chương 1)](https://docs.google.com/document/d/1HD9UnWr0uHh-durRHCTVakm_meCJYmG-HS0KbuMbd-0/edit?tab=t.smwgar4k2iq6). Các số mục dưới đây theo bản được rà soát sau buổi góp ý 18/12. Cập nhật lại số mục, bảng, hình và tham chiếu chéo sau khi dàn trang.

**Câu hỏi dẫn dắt** — Ở một giờ cụ thể, lưu vực nào cần rà soát, chỉ số nào đạt ngưỡng, dân cư và hạ tầng nào nằm trong vùng đó, còn phương án di chuyển nào và dữ liệu nào giải thích kết quả?

## Thứ tự biên tập

| Thời điểm | Phần cần sửa | Sản phẩm |
|---|---|---|
| Có thể làm ngay | Mở đầu, Chương 1, thuật ngữ, công thức | Câu hỏi nghiên cứu, tiêu chí đánh giá, hình kiến thức nền |
| Làm song song với code | Chương 2 | Bảng nguồn gọn hơn, Dim–Fact, sơ đồ đánh giá, KG và thuật toán định tuyến |
| Khi có dữ liệu chạy lại | Chương 3 | Bảng và biểu đồ 12 giờ, so sánh tuyến, ảnh dashboard và KG |
| Sau khi chốt kết quả | Kết luận, phụ lục và hình thức | PDF tối đa 150 trang, dưới 40 tài liệu tham khảo và bộ slide giải thích |

**Quy ước viết** — Giữ các thuật ngữ như ingest, window, watermark, snapshot và release. Giải thích ngắn ở lần đầu xuất hiện. Với phần kết quả, nêu bối cảnh, số đo, ý nghĩa và phạm vi áp dụng. Tránh kể tuần tự các thao tác của nhóm.

## 1. Mở đầu và Chương 1

- [ ] **Mở đầu.** Giữ bố cục. Thêm một ví dụ dẫn dắt về quyết định cần đưa ra tại một giờ. Chuyển 5 kết quả dự kiến hiện có thành bảng “Sản phẩm – Tiêu chí kiểm tra – Mục minh chứng”. Ví dụ, với Replay, tiêu chí là chọn từng giờ, xem đúng release, truy về cùng snapshot và đồng bộ bản đồ với bảng tác động. Tách mục tiêu đã đo được khỏi mục tiêu nghiên cứu tiếp.
- [ ] **Đặt tên Chương 1.** Đề xuất “Cơ sở lý thuyết về đánh giá nguy cơ lũ quét theo lưu vực và tích hợp dữ liệu địa không gian”. Mở chương bằng sơ đồ từ mưa đến quyết định. Mỗi mục 1.1–1.5 bắt đầu bằng một câu hỏi nghiệp vụ, sau đó mới giới thiệu thuật ngữ và công thức.
- [ ] **Minh họa kiến thức nền.** Hình 1 mô tả ranh giới lưu vực, đường phân thủy, cửa ra và hướng dòng chảy A → B. Hình 2 chồng lưới raster lên polygon, ghi riêng kích thước ô và đơn vị giá trị. Hình 3 đặt cùng một đoạn đường trong EPSG:4326 (tọa độ theo độ) và EPSG:32648 (tọa độ phẳng theo mét, dùng trong xử lý đường). Thêm ảnh minh họa một giờ đích và ba khoảng mưa trong window 3 giờ.
- [ ] **Ví dụ không gian.** Hai ô giao lưu vực lần lượt chiếm 60% và 40% diện tích, lượng mưa 10 và 20 mm. Mưa bình quân là 14 mm. Một ô WorldPop có 100 người, nếu 30% diện tích ô nằm trong lưu vực thì phân bổ 30 người theo giả định phân bố đều. Một đoạn đường dài 1 km đi qua lưu vực 600 m thì thống kê 600 m. Ghi rõ đây là ví dụ minh họa. Phân biệt NoData với giá trị 0.
- [ ] **Các hướng tiếp cận.** Có thể nhóm tài liệu hiện có thành ba hướng để so sánh trong mục 1.2 và lý giải lựa chọn ở 2.5. So sánh ngưỡng mưa theo thời đoạn, Flash Flood Guidance theo điều kiện lưu vực và sàng lọc bằng tín hiệu mưa dư cùng runoff. Nêu câu hỏi, dữ liệu cần, công thức đại diện có nguồn, đại lượng đầu ra và khả năng áp dụng ở Sơn La. Phân biệt ước tính lượng mưa tới hạn tại cửa ra với ước tính mưa dư bằng SCS–CN. Đây là một cách tổ chức tài liệu, không phải số lượng hướng bắt buộc.

Có thể bổ sung Machine Learning làm hướng đối chiếu thứ tư nếu có tài liệu sát bài toán. Nêu rõ yêu cầu nhãn sự kiện và lý do lựa chọn phương pháp của đề tài. Chỉ đưa các phương pháp thực sự được triển khai vào phần thực nghiệm.

### Thống nhất cách gọi đối tượng có khả năng chịu ảnh hưởng

- [ ] **Vì sao xét dân cư và hạ tầng.** Hai lưu vực cùng mức ưu tiên có thể có số dân, đường, cầu và cơ sở y tế rất khác nhau. Phần này cho biết nơi nào cần kiểm tra trước và đối tượng nào liên quan. Định nghĩa exposure một lần ở 1.4.1 nếu cần đối chiếu tài liệu chuyên môn. Áp dụng tên gọi theo bảng sau cho mục lục, nội dung, bảng, hình và dashboard.

| Ngữ cảnh | Cách diễn đạt đề xuất |
|---|---|
| 1.4 | Dân cư, hạ tầng trong vùng nguy cơ và cơ sở định tuyến đường bộ |
| 2.7 | Xác định dân cư và hạ tầng có khả năng chịu ảnh hưởng |
| 3.5 | Kết quả xác định dân cư và hạ tầng trong các lưu vực được gắn cờ |
| 3.6.2 | So sánh chiều dài các tuyến đi qua lưu vực được gắn cờ |
| Dashboard | Đối tượng cần rà soát · Đường qua vùng cảnh báo · So sánh tuyến |

### Mẫu liên kết mục tiêu với kết quả dự kiến

| Sản phẩm | Tiêu chí kiểm tra | Minh chứng |
|---|---|---|
| Lakehouse | Chạy lại cùng batch giữ số khóa duy nhất và truy về đúng snapshot | 3.2, 3.8 |
| Đánh giá theo lưu vực | Giải thích mức ưu tiên từ giá trị, nguồn, window và ngưỡng | 3.3 |
| Knowledge Graph | Truy được chuỗi quan hệ và căn cứ của từng liên kết | 3.4 |
| Phân tích ảnh hưởng, định tuyến | Đo cùng chỉ số trên các phương án ở cùng thời điểm | 3.5, 3.6 |
| Dashboard | Đối chiếu được giờ, dữ liệu, bản đồ và bảng chi tiết | 3.7 |

## 2. Chương 2 – Thiết kế và triển khai hệ thống

- [ ] **Cách viết phần thiết kế.** Mở mỗi mục bằng yêu cầu và lý do chọn giải pháp. Tiếp theo nêu đầu vào, quy tắc xử lý, đầu ra và cách kiểm tra bằng tình huống cụ thể. Chuyển nhật ký chạy, lệnh và hướng dẫn vận hành sang Phụ lục D.

### 2.1–2.4. Người dùng, nguồn và kho dữ liệu

- [ ] **2.1 và 2.9.** Thêm bảng “Nhóm người dùng – Quyết định – Dữ liệu cần xem – Thao tác – Kết quả”. Mỗi nhóm khớp với một màn hình minh họa ở Chương 3.
- [ ] **2.2 và 2.4.** Vẽ riêng một hình về kho dữ liệu. MinIO lưu file, Iceberg tổ chức bảng và snapshot, Polaris quản lý catalog, Spark xử lý, Trino truy vấn. Dùng một ví dụ đi từ file Raw qua Bronze, Silver, Gold đến dashboard rồi truy ngược bằng release và snapshot. Giữ sơ đồ schema theo tầng, bổ sung một hình Dim–Fact cho nghiệp vụ phân tích.
- [ ] **2.3.** Hiện có 16 bảng từ 2.1 đến 2.16. Gom thành bảng nguồn chính theo các nhóm khí tượng, địa hình và đất, thủy hệ, dân cư và giao thông, hồ sơ sự kiện. Mỗi nguồn ghi biến và đơn vị, độ phân giải không gian và thời gian, mục đích sử dụng và nguồn. Chuyển đặc tả file, trường chi tiết, bảng mã và ví dụ bản ghi sang Phụ lục A/B.
- [ ] **2.4.** Dùng Bảng 2.18 và 2.19 để trình bày mô hình logic dưới đây. Vẽ đúng khóa ghép và phiên bản. Phân biệt các chiều phân tích thời gian, nguồn, window với những bảng dim vật lý thực sự tồn tại. Có thể tạo view phục vụ truy vấn nếu cần minh chứng, ưu tiên tận dụng bảng sẵn có.

| Vai trò phân tích | Bảng hiện có | Một dòng thể hiện gì |
|---|---|---|
| Dimension | silver.dim_basin, silver.dim_road_edge, silver.dim_facility | Một đối tượng theo phiên bản tương ứng |
| Fact quan trắc hoặc dự báo | silver.basin_weather_value | Giá trị của biến tại lưu vực, nguồn, kỳ hiệu lực và phiên bản dữ liệu tương ứng |
| Fact đánh giá | gold.basin_flood_assessment | Một đánh giá theo lưu vực, phiên bản, giờ đích, window trong bộ đánh giá cụ thể |
| Fact tác động | gold.basin_impact | Một lưu vực và phiên bản tại giờ đích trong một release |
| Fact trạng thái đường | gold.road_segment_impact | Ngoại lệ của một chiều đường theo phiên bản, phương tiện, release và giờ |
| Fact tiếp cận | gold.release_settlement_accessibility | Một điểm tiếp cận cho một nhóm đích và phương tiện tại một giờ trong release |
| Bảng liên kết | silver.road_basin, silver.facility_basin | Phần giao hoặc quan hệ giữa đối tượng và lưu vực |
| Metadata | meta.risk_release_manifest | Phiên công bố và các snapshot, phiên bản, bộ đánh giá liên quan |

**Ví dụ về grain** — Ở cùng một giờ, một lưu vực có thể có ba dòng đánh giá cho window 1, 3 và 6 giờ trong một bộ đánh giá. Nếu ghép cả ba với một dòng dân số rồi cộng, tổng dân số có thể bị nhân ba. Minh họa cách chọn đúng bộ đánh giá, phiên bản, giờ và window khi liên kết với Gold Impact.

### 2.5–2.9. Phương pháp đánh giá, KG và định tuyến

- [ ] **2.5.** Vẽ infographic hai nhánh. Replay của ca thực nghiệm dùng mưa dư SCS–CN và surface runoff 3 giờ, mỗi chỉ số so với P95 tương ứng. Live thử nghiệm dùng tín hiệu mưa PDIR-Now đạt P99 ở ít nhất một window 1/3/6 giờ và mưa dư 3 giờ đạt P95. Vẽ riêng bước kiểm tra thiếu dữ liệu, mùa và nguồn trước khi phân loại. Chỉ nối sang tác động và định tuyến khi có release phù hợp.
- [ ] **2.5.6.** Tách phần đã có dữ liệu dự báo theo giờ và theo phút khỏi phương án ghép mưa quan sát với dự báo để đánh giá nguy cơ trong tương lai. Trình bày mục tiêu hiện tại là rà soát theo giờ và theo dõi diễn biến ngắn hạn. Đặt kiểm định ngưỡng theo lead time vào hướng phát triển.
- [ ] **2.6 và 3.4.** Đưa hình graph trước và sau khi mở rộng từ một đoạn đường. Nêu câu hỏi mới mà truy vấn trả lời, quan hệ nào được đi qua và cách đối chiếu về Silver. Nêu ví dụ mở rộng mô hình bằng quan hệ mới khi có dữ liệu, phân biệt với phóng to đồ thị. Kết quả cache hiện có chỉ chứng minh lợi ích của việc tái sử dụng quan hệ.
- [ ] **2.8.** Minh họa OSM và Silver → mạng đường có hướng → ghép điểm đi và đến → lọc chiều đường → Dijkstra → tuyến, ETA và km qua vùng gắn cờ. Hệ thống tự cài Dijkstra bằng Python với hàng đợi ưu tiên heapq. Shapely xử lý hình học, pyproj chuyển hệ tọa độ, Neo4j cung cấp quan hệ, MapLibre hiển thị. Phân biệt tuyến ngắn nhất, tuyến ưu tiên giảm km qua vùng gắn cờ và strict. Có thể dùng lại ví dụ hai tuyến 22 phút và 18 phút ở 2.8.2 để minh họa thứ tự ưu tiên.

- [ ] **2.9.** Thiết kế hai góc nhìn dùng chung dữ liệu. Cán bộ theo dõi địa bàn cần biết khu vực, chỉ số và lý do gắn cờ. Người điều phối di chuyển cần điểm đi, điểm đến, đường liên quan và khả năng tiếp cận cơ sở y tế. Live và Replay là hai chế độ thời gian của giao diện.
- [ ] Tách nội dung đã triển khai khỏi phần đề xuất. Đợi ảnh giao diện và kết quả kiểm thử trước khi khẳng định người dùng mở rộng được quan hệ từ một node bất kỳ.

## 3. Chương 3 – Cập nhật sau khi kiểm thử

Các số liệu cũ bên dưới là mốc đối chiếu. Chỉ đưa số liệu của phiên được chọn vào kết quả cuối.

| Mã | Dữ liệu cần nhận | Mục dùng dữ liệu |
|---|---|---|
| A | 12 mốc Replay, trạng thái, release từng giờ, phân bố toàn tỉnh và chuỗi Chiềng Sơ | 3.3, 3.7 |
| B | Kết quả đo lại chiều dài và thời gian từng tuyến, km qua vùng gắn cờ và vùng ưu tiên | 3.6 |
| C | Ảnh dashboard theo vai trò, bản đồ chồng địa hình, đồ thị trước và sau khi mở rộng | 3.4, 3.5, 3.7 |
| D | Ảnh Live, thời điểm, nguồn, revision, kết quả dự báo theo phút tại điểm | 3.7.2 |

### 3.1–3.5. Dữ liệu, mức ưu tiên và đối tượng liên quan

- [ ] **3.2–3.7.** Đưa một hình tổng quan trước khi đi vào từng chức năng. Dùng xuyên suốt ca 03:00 ngày 27/7/2025 tại Chiềng Sơ. Nêu mưa dư 13,91 mm so với ngưỡng khoảng 1,25 mm và runoff 7,88 mm so với khoảng 0,66 mm. Cả hai đạt ngưỡng của Policy A. Kết quả liệt kê 46,30 km đường và 15 giao cắt đường–sông trong lưu vực. Nếu dùng ước tính 6.524 người, ghi kèm độ phủ 13,09% và phạm vi tương ứng. Trình bày thử nghiệm tuyến Xốp Cộp – Phù Yên như một ca riêng.

- [ ] **3.2.** Minh họa khả năng tái lập bằng số dòng và số khóa duy nhất trước, sau khi chạy lại cùng batch. Đưa một ví dụ truy vết từ release về Gold, Silver, Bronze và file Raw.
- [ ] **3.3 và 3.7.** Khoảng đề xuất là 19:00 ngày 26/7 đến 06:00 ngày 27/7/2025 theo giờ Việt Nam. Phân biệt 12 mốc đánh giá liên tiếp với window 3 giờ tại mỗi mốc. Giữ riêng giờ thiếu dữ liệu.
- [ ] Cập nhật mục 3.3 và 3.7 bằng biểu đồ 12 mốc cho toàn tỉnh và biểu đồ chỉ số của một lưu vực. Giữ bảng chi tiết lúc 03:00 làm ví dụ. Mốc bản tin tại trạm cần ghi riêng trạm, sông và nguồn. Tần suất gắn cờ toàn tỉnh và mực nước tại một trạm là hai đại lượng khác nhau.
- [ ] Đối chiếu Bảng 3.2 và 3.4. Lúc 03:00, báo cáo cũ ghi 78 ưu tiên, 17 theo dõi, 78 không gắn cờ và 6 thiếu dữ liệu. Bảng gốc gộp 6 trường hợp thiếu vào 84 bản ghi không gắn cờ. Dùng cùng cách nhóm cho hai bảng chính và giải thích khác biệt trong phần đối soát.
- [ ] **3.4 và 3.5.** Minh họa một chuỗi quan hệ đã truy vấn được. Tách số đo thời gian đọc cache khỏi kết quả phân tích hạ lưu. Nếu lưu vực có tín hiệu tại chỗ và nằm ở hạ lưu của lưu vực khác, ghi cả hai lý do nhưng chỉ tính dân cư và đường một lần.

### 3.6–3.8. Định tuyến, dashboard và đánh giá tổng thể

- [ ] **3.6.** So sánh ba phương án cùng điểm đi, điểm đến, phương tiện, giờ và release. Dùng bảng dưới sau khi đã đo lại tuyến cơ sở. Ghi “Chưa xác định” nếu thiếu căn cứ đo. Ca kiểm thử giả lập 0 m và 500 m chỉ giúp phát hiện lỗi phần mềm, không dùng làm kết quả tại Sơn La.

| Phương án | Tổng km | ETA (phút) | Km qua vùng gắn cờ | Trong đó, km qua vùng ưu tiên | Chênh lệch km gắn cờ so với cơ sở |
|---|---:|---:|---:|---:|---:|
| Cơ sở | … | … | … | … | 0 |
| Đề xuất | … | … | … | … | … |
| Tuyến vòng nếu có | … | … | … | … | … |

- [ ] Tính chênh lệch theo phương án trừ cơ sở trước khi làm tròn. Phần đường qua vùng ưu tiên đã nằm trong tổng km qua vùng gắn cờ. Nêu kết quả bằng nhau nếu dữ liệu cho thấy như vậy.
- [ ] **3.7.** Đưa ảnh toàn cảnh trước ảnh chi tiết. Ghi địa điểm, giờ, nguồn và chế độ dưới hình. Phân biệt 60 giá trị dự báo theo phút với chu kỳ lấy bản mới mỗi 2 phút trong thử nghiệm Tomorrow.io. Tách kết quả mô phỏng PDIR-Now khỏi thời gian báo trước lũ thực tế.
- [ ] **3.8 và kết luận.** Đối chiếu lần lượt các tiêu chí ở Mở đầu. Ưu tiên kết quả định lượng đã kiểm chứng. Đặt điều kiện áp dụng và hướng phát triển ở phần riêng. Độ phủ tín hiệu và độ chính xác phát hiện lũ là hai chỉ số khác nhau.

## 4. Chuẩn hóa hình thức và chuẩn bị bảo vệ

- [ ] **Chỉ số và công thức.** Lập bảng ký hiệu, ý nghĩa, đơn vị, phạm vi không gian, window, nguồn và vai trò. Tách các cặp công thức đang ghép cùng dòng ở 1.2.2, 1.3.3, 2.5.1 và 2.5.3. Dùng Equation, căn số (1.1), (1.2), (2.1)… bên phải. Ngay dưới mỗi biểu thức giải thích biến, đơn vị và cách đọc kết quả. Ghi nguồn đúng công thức gốc. Nêu rõ lựa chọn ngưỡng và quy tắc kết hợp do đề tài thiết kế.
- [ ] **Tóm tắt chương.** Cuối mỗi chương thêm khoảng 1/3 trang A4. Chương 1 chốt cơ sở lựa chọn phương pháp, Chương 2 chốt thiết kế và đầu ra, Chương 3 chốt các kết quả đã kiểm chứng.
- [ ] **Giới hạn hình thức.** Danh mục hiện có 58 mục. Để còn dưới 40 cần giảm ròng ít nhất 19 mục. Ưu tiên cắt trích dẫn công cụ trùng hoặc ít đóng góp, gom mô tả dữ liệu, giữ nguồn cho công thức, dữ liệu quan trọng và bằng chứng sự kiện. Soát lại số IEEE trong toàn bài. Kiểm tra bản PDF cuối không quá 150 trang, cập nhật mục lục, số bảng và số hình sau khi dàn lại.
- [ ] **Bảo vệ.** Chuẩn bị một slide thuật ngữ, một slide minh họa ô lưới giao lưu vực và một slide giải thích ngưỡng bằng ca Chiềng Sơ. Demo theo thứ tự toàn tỉnh → lưu vực → hai chỉ số → đường và giao cắt → so sánh tuyến → truy lại release. Đổi sang Live để minh họa dự báo ngắn hạn tại điểm được cấu hình.

- [ ] Kiểm tra lần cuối các thuật ngữ đã thay trong mục lục, tiêu đề, chú thích ảnh và phụ lục. Mở PDF ở kích thước A4, kiểm tra bảng bị ngắt trang, chữ trên bản đồ, số công thức và mọi tham chiếu chéo. Gỡ các dấu giữ chỗ trong bảng mẫu trước khi nộp.
