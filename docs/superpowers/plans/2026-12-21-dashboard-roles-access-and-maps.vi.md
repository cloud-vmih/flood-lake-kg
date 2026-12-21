# Kế hoạch dashboard theo vai trò, phân quyền và bản đồ chuyên đề

Đề xuất cho FloodLakeKG tại Sơn La, ngày 21/12/2026. Kế hoạch dùng để chốt nhu cầu và triển khai theo giai đoạn. Ba vai trò là nhóm người dùng của sản phẩm nghiên cứu. Các quyền dưới đây do dự án cấp theo nhiệm vụ và địa bàn.

## 1. Nhu cầu và khoảng trống hiện tại

WMO phân biệt thông tin về hiện tượng khí tượng với thông tin về hệ quả và hành động. Chuyên viên cần căn cứ để đánh giá tín hiệu. Cán bộ cần biết tác động có thể xảy ra và lựa chọn điều phối. Người dân cần biết khu vực mình quan tâm, thời gian ảnh hưởng và thông tin cần theo dõi tiếp. Đây là giả thiết thiết kế dựa trên tài liệu và code hiện tại, cần đối chiếu với người dùng đại diện trước khi mở rộng chức năng. [WMO về truyền thông cảnh báo và dự báo theo tác động](https://public.wmo.int/resources/wmo-bulletin/wmo-bulletin-vol-71-1-2022/communicating-life-saving-action-enhancing-messaging-early-warnings-systems)

| Hạng mục | Hiện trạng đã rà trong repo | Việc cần bổ sung |
| --- | --- | --- |
| Vai trò | `App.tsx` dùng `audience`, nút chuyển góc nhìn và các đường dẫn `/dieu-phoi`, `/tra-cuu`. Review tin và điều khiển mô phỏng có cơ chế xác thực cục bộ riêng. | Đăng nhập cho vai trò nội bộ, quyền theo thao tác và phạm vi tại API, giới hạn dữ liệu theo trường và kiểm soát công bố. |
| Chuyên viên | Bản đồ chuyên đề, cửa sổ 1/3/6 giờ, nguồn, ngưỡng, phát lại, KG và mô phỏng đã có. | Sắp xếp lại theo quy trình xem tín hiệu → đối chiếu nguồn → lưu căn cứ. Duy trì xem đủ thông tin chất lượng và phiên bản. |
| Cán bộ | Đã có số lưu vực theo mức ưu tiên, danh sách lưu vực, chi tiết phơi nhiễm và công cụ so sánh tuyến theo mốc. Màn nghiệp vụ đang ưu tiên lớp nguy cơ. | Tổng hợp theo xã/phường có căn cứ không gian, xem mưa/thủy văn trên bản đồ, theo dõi thay đổi, mở phương án tiếp cận theo bản công bố và phạm vi. |
| Người dân | Có bản đồ nguy cơ, tra cứu địa danh, thời tiết tại điểm, danh mục lũ và thông tin Sơn La. Thời tiết trực tiếp tại điểm lấy từ Open-Meteo. | Bản đồ mưa theo không gian và thời gian, phân biệt mưa đã qua và dự báo, hiển thị bản tin công khai có nguồn. Giữ bảng thời tiết tại điểm để đọc chi tiết khi chạm bản đồ. |
| Dữ liệu nền | `/api/v1/live/grid/map` đã có bản đồ mưa/dòng chảy theo lưu vực. Bản đồ đánh giá trả từ release. Bronze có raster slice. Gold có thiết kế lưu kết quả tác động và khả năng tiếp cận theo release. | Dùng chung hợp đồng lớp bản đồ, bổ sung API đọc thống kê và dữ liệu công khai. Kiểm kê độ phủ và mốc dự phóng trước khi công bố từng sản phẩm. |

Tham chiếu audit repo ở [màn web](../../../web/dashboard/src/App.tsx), [bản đồ chuyên đề](../../../web/dashboard/src/features/basins/mapData.ts), [API bản đồ thời tiết](../../../src/flashflood_data/serving/live/grid.py), [API tác động](../../../src/flashflood_data/serving/impact/api.py), [API định tuyến](../../../src/flashflood_data/serving/routing/dashboard.py), [review hồ sơ](../../../src/flashflood_data/serving/flood_review.py) và [schema dữ liệu](../../schema_contract/data.md).

## 2. Màn hình và quyết định của từng nhóm

### Chuyên viên khí tượng thủy văn

- **Câu hỏi chính.** Tín hiệu xuất hiện ở đâu, khi nào, do mưa cục bộ hay thượng nguồn, nguồn nào đóng góp và mức tin cậy đến đâu?
- **Trang mở đầu.** Bản đồ phân tích cùng trục giờ và bộ chọn cửa sổ 1/3/6 giờ. Chuyển mưa, mưa dư SCS–CN, dòng chảy mặt, độ ẩm đất và nguy cơ. Chọn lưu vực để thấy chuỗi thời gian, ngưỡng, chất lượng, nguồn và phiên bản. Khi so sánh hai nguồn, giữ cùng mốc, cửa sổ, đơn vị và thang màu.
- **Khi kiểm định.** Xem độ phủ, giá trị thiếu, thời điểm nguồn có thể sử dụng, cycle dự báo, hồ sơ lũ và bằng chứng. Mở KG để giải thích quan hệ với thượng/hạ lưu và các đối tượng phơi nhiễm. Replay giữ đúng release, dữ liệu đầu vào và phiên bản đồ thị theo mốc.
- **Thao tác.** Đọc, lọc, xuất bảng phân tích theo phạm vi được cấp, đọc provenance và chạy mô phỏng nghiên cứu nếu có quyền. Việc duyệt bằng chứng hoặc quảng bá một kết quả cần quyền riêng. Kết quả mô phỏng lưu trong phiên riêng.

### Cán bộ chỉ huy và điều phối

- **Câu hỏi chính.** Xã/phường hoặc khu vực nào cần rà soát trước? Điểm nào vừa đổi mức? Có bao nhiêu dân cư và công trình có thể bị ảnh hưởng, và đoạn đường hay cầu nào có thể làm gián đoạn tiếp cận?
- **Trang mở đầu.** Bản đồ nguy cơ có nút chuyển lớp **Mưa đã qua**, **Mưa dự báo**, **Tác động** và **Tiếp cận**. Bên cạnh là số lưu vực theo mức, tỷ lệ trên phạm vi đánh giá, số thiếu dữ liệu, biến động so với mốc trước và danh sách xã/phường ưu tiên. Có thể bấm từ xã/phường sang lưu vực đóng góp và xem lý do xếp mức. Luôn hiển thị giờ hiệu lực và trạng thái phát hành của dữ liệu.
- **Màn tác động.** Hiện khu dân cư, công trình thiết yếu, đường, cầu hoặc điểm qua sông liên quan. Tách trạng thái **phơi nhiễm tiềm năng**, **kịch bản**, **ảnh hưởng đã xác minh** và **chưa đủ dữ liệu**. Xem số liệu kèm độ phủ, nguồn và địa bàn. Có nút giải thích bằng KG khi cần truy từ lưu vực đến công trình hoặc đoạn đường.
- **Màn điều phối.** Xem khu dân cư có khả năng mất tiếp cận cơ sở y tế hoặc điểm sơ tán đã được xác minh, nếu release có số liệu. Chọn điểm đi/đích, so sánh tuyến đối chứng, tuyến cân nhắc rủi ro và tuyến thay thế có dữ liệu. Hiện đoạn bị hạn chế, lý do, quãng đường trong vùng được gắn cờ và chênh ETA. Mỗi phương án đọc toàn bộ các lưu vực và cạnh liên quan tại cùng mốc, kể cả tuyến đi qua nhiều lưu vực.
- **Thao tác.** Tài khoản chỉ huy mặc định xem và xuất bản tóm tắt nội bộ, có thể so sánh kịch bản theo địa bàn. Ghi nhận/kiểm chứng một đoạn đường đóng thực tế cần quyền tác nghiệp riêng và bằng chứng kèm theo. Danh mục cơ sở y tế hoặc địa điểm mô phỏng có nhãn khác với điểm sơ tán đã xác minh. Các tuyến mô hình được trình bày như phương án để đối chiếu.

### Người dân

- **Câu hỏi chính.** Khu vực mình quan tâm đang mưa bao nhiêu, vài giờ tới có thể mưa ở đâu, mức nguy cơ hiện tại là gì, có bản tin nào cần theo dõi và xem lại trận lũ trước đây ở đâu?
- **Trang mở đầu trên điện thoại.** Ô tìm xã/phường, địa danh và lựa chọn bật định vị tại trình duyệt. Bản đồ có các lớp **Nguy cơ**, **Mưa đã qua**, **Mưa dự báo** cùng thanh chọn giờ. Chạm địa bàn để thấy mưa ở cửa sổ đang xem, giờ cập nhật, trạng thái dữ liệu và dự báo theo giờ. Giữ chế độ tổng quan toàn tỉnh để chuyển nhanh giữa các nơi.
- **Các mục bổ sung.** Thời tiết tại điểm với mưa, khả năng mưa, nhiệt độ, độ ẩm không khí và gió. Sự kiện lũ lịch sử đã duyệt với địa điểm, khoảng thời gian và liên kết nguồn. Thông tin Sơn La gồm dân số tổng hợp, địa danh, sông, đường và công trình công khai. Bản tin có tên cơ quan phát hành, thời gian và liên kết. Mức nguy cơ nghiên cứu và bản tin của cơ quan chức năng dùng nhãn riêng.
- **Dữ liệu công khai.** Xem sản phẩm đã được phép công khai, trạng thái thiếu dữ liệu và thông tin tổng hợp. Dự báo mưa tại điểm có nguồn riêng với dự báo nguy cơ theo lưu vực. Hiển thị dự báo nguy cơ khi có release `PROJECTED` phù hợp và còn hiệu lực. Hướng dẫn hoặc tuyến sơ tán công khai phải có thông tin xác minh và nguồn phát hành. Tọa độ lấy từ nút định vị dùng để đưa bản đồ đến địa bàn, quyền truy cập là tùy chọn.

## 3. Ma trận quyền đề xuất

Quyền phụ thuộc vai trò, thao tác, địa bàn, trạng thái công bố và độ chi tiết của tài nguyên. Tài khoản có cả hai quyền nghiệp vụ được đổi góc nhìn trong phạm vi đã cấp. Người dân dùng cổng công khai không cần tài khoản. Quyền kỹ thuật để cấp/thu hồi quyền được quản trị qua cấu hình hoặc công cụ nội bộ của dự án. [OWASP Authorization Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html)

| Dữ liệu hoặc thao tác | Người dân | Chuyên viên | Cán bộ chỉ huy |
| --- | --- | --- | --- |
| Mưa không gian, thời tiết, nguy cơ và sự kiện đã công khai | Đọc theo phạm vi công khai | Đọc | Đọc |
| Bản đang thẩm định, lưới nguồn, DQ, lineage, công thức và ngưỡng của từng lần chạy | Tóm tắt phương pháp và trạng thái dữ liệu công khai | Đọc và xuất theo phạm vi, giữ nguồn và phiên bản | Đọc chất lượng, lý do và căn cứ đã đưa vào bản nghiệp vụ |
| Thống kê ảnh hưởng | Tổng hợp theo địa bàn đã công khai | Đọc theo lưu vực và đối tượng được cấp | Đọc theo xã/phường, lưu vực và đối tượng trong địa bàn được giao |
| KG, đường/cầu, khả năng tiếp cận | Thông tin công khai về địa danh hoặc hạ tầng được phép công bố | Đọc graph và bằng chứng kỹ thuật đã cấp | Đọc nhánh tác động, cơ sở thiết yếu và mạng đường phục vụ điều phối |
| So sánh tuyến và chơi kịch bản | Xem nội dung xác minh được phép công khai | Chạy thử mô phỏng theo quyền được cấp | So sánh phương án theo địa bàn. Lưu kịch bản nội bộ khi được cấp |
| Duyệt bằng chứng, xác nhận đóng đường, công bố thông tin | Chỉ đọc tài liệu đã công bố | Chỉ thực hiện các thao tác được cấp riêng | Chỉ thực hiện các thao tác được cấp riêng |
| Đổi ngưỡng đang áp dụng, tự cấp vai trò, truy cập MinIO/Trino/Neo4j trực tiếp | Không cấp | Không cấp qua dashboard | Không cấp qua dashboard |

Các quyền bổ sung cần tách `event.review`, `road_status.verify`, `scenario.write` và `public_summary.publish`. Mọi thao tác ghi có người thực hiện, địa bàn, thời điểm, lý do, tham chiếu bằng chứng và trạng thái trước/sau. Quyền công bố tóm tắt của dự án chỉ áp dụng với dữ liệu dự án được phép đưa ra công khai. Hệ thống hiện không được thiết kế thành cơ quan phát hành cảnh báo hoặc lệnh sơ tán.

## 4. Yêu cầu dùng chung cho bản đồ mưa

**Bản đồ mưa là chức năng P0 cho cả ba vai trò.** Khác biệt nằm ở số thao tác và mức chi tiết nguồn. Dùng chung renderer MapLibre, thang màu và hợp đồng thời gian. Điểm số và bảng cạnh bản đồ chỉ bổ sung chi tiết cho địa bàn được chọn.

| Thành phần | Tiêu chí |
| --- | --- |
| Lớp không gian | MVP tô màu các polygon lưu vực có giá trị mưa tổng hợp, hiển thị lớp nền, sông, địa danh, ranh xã/phường, ranh lưu vực và vùng thiếu dữ liệu. Tên lớp ghi **Mưa trung bình theo lưu vực**. Lớp raster ô gốc đọc từ Bronze bổ sung sau cho chuyên viên khi có luồng phân phối tile và độ phủ đã kiểm tra. |
| Mưa đã qua | Trực tiếp dùng GSMaP NOW hoặc PDIR‑Now với nhãn nguồn thực tế. Hồi cứu dùng GSMaP Standard hoặc ERA5-Land theo quy tắc xét nguồn của hệ thống. Điều kiện chọn nguồn dự phòng và khác biệt độ phủ phải hiện trong chi tiết. |
| Mưa dự báo | Dùng lớp mưa dự báo lưới đã nạp như IFS cho vùng phủ phù hợp. Hiện giờ phát hành/cycle, giờ hiệu lực và khoảng tích lũy. Nếu chỉ có Open-Meteo tại điểm, giữ bảng giờ tại điểm. Tô màu toàn vùng chỉ khi có kết quả không gian từ nguồn lưới. |
| Điều khiển thời gian | Chọn lớp đã qua/dự báo, mốc UTC+7, thanh tua và cửa sổ 1/3/6 giờ nếu đủ các đoạn thời gian hợp lệ. Cửa sổ được chọn theo độ phủ và khả dụng của nguồn. GSMaP NOW cập nhật 30 phút vẫn phải ghi đúng khoảng tích lũy thực của từng sản phẩm. |
| Chú giải và tương tác | Thang màu theo mm tích lũy, thống nhất khi tua các mốc cùng cửa sổ. Màu nguy cơ có chú giải riêng. Nền trống, vùng thiếu số liệu và mưa 0 mm có ký hiệu riêng bằng cả màu và nhãn. Chạm lưu vực lấy giá trị, cửa sổ, nguồn, trạng thái, độ phủ và biểu đồ tại địa bàn. |
| Dữ liệu và trạng thái | Map API trả `scope_id`, `basin_version`, `window_start`, `window_end`, `source`, `unit`, `model_run_time`, `availability`, `quality`, `values` và `coverage`. `release_id` hoặc revision xác định mốc nguồn dùng để tái lập. Map, biểu đồ, bảng và tooltip đọc cùng bộ lọc, cùng cửa sổ. Giao diện nêu rõ chờ dữ liệu, lỗi kết nối, thiếu ô, dữ liệu cũ và chưa công bố. |
| Phân quyền và hiệu năng | Geometry nền được cache theo phiên bản. Giá trị theo mốc dùng payload nhỏ theo `basin_id`. Cache nội bộ dùng phạm vi đã được phép, bộ lọc, phiên bản và mốc. Payload công khai chỉ chứa trường đã duyệt. Màn 390 px có chú giải, thanh giờ, nút chọn lớp và vùng chạm đủ dùng. |

Nghiệm thu riêng cho mưa. Với cùng một release, lớp, địa bàn và cửa sổ, ba góc nhìn được phép xem phải đọc cùng giá trị cơ sở. Một lưu vực có mưa 0 mm và một lưu vực thiếu dữ liệu phải hiển thị khác nhau trên bản đồ, tooltip và bảng. Tua tới giờ chưa có dự báo phải hiện lý do thiếu dữ liệu. Trên điện thoại, người dùng xem được cả hình không gian lẫn chi tiết tại điểm.

## 5. Dữ liệu cán bộ và quy tắc tổng hợp

- Thống kê cho toàn tỉnh và từng xã/phường dùng **ranh hành chính có phiên bản**, giao với lưu vực của release. Hiện số lưu vực độc lập, số xã/phường giao vùng sàng lọc và diện tích giao nếu có bằng chứng không gian. Hiện độ phủ đánh giá riêng. Một xã/phường có giao với lưu vực được gắn cờ cần ghi là có phần địa bàn cần rà soát.
- Khi tổng hợp tài sản theo địa bàn, dùng ID và hình học giao để khử trùng. Chiều dài đường đo trong phạm vi tương ứng. Dân số dùng ước tính theo vùng giao hoặc contribution đã được công bố. Nếu chỉ có dân số ước tính theo cả lưu vực, hiện tại cấp lưu vực và ghi giới hạn ở cấp xã. Không cộng các số người của những phạm vi giao nhau.
- Đọc `gold.release_settlement_accessibility` theo cùng `release_id`, `target_time` và phiên bản graph. Phân biệt thay đổi khả năng tiếp cận so với tuyến nền, trạng thái chưa đủ dữ liệu và thiếu kết nối ngay từ nền. Dùng thông tin đó để lọc khu dân cư cần kiểm tra trước khi mở so sánh tuyến.
- Không bắt buộc thay đổi Gold trong đợt đầu. Thử serving query tổng hợp theo đúng release và số lượng tài nguyên được phép đọc. Nếu truy vấn vượt chỉ tiêu hiệu năng sau khi đo, lập hợp đồng bảng tổng hợp theo release và địa bàn trước khi vật hóa.

## 6. Kiến trúc phân quyền đề xuất

```mermaid
flowchart LR
    P[Người dân] --> G[Nginx và Dashboard]
    I[Chuyên viên và cán bộ] --> G
    G --> A[FastAPI Serving]
    A --> O[OIDC và phiên nội bộ]
    A --> Q{Quyền, địa bàn, trạng thái công bố}
    Q --> C[API công khai với schema chọn lọc]
    Q --> B[API phân tích và điều phối]
    B --> T[Trino, Neo4j, dịch vụ định tuyến]
    C --> S[Silver và Gold được duyệt]
```

- Tái sử dụng nhà cung cấp danh tính OIDC nếu có. Môi trường Compose của đồ án có thể bật một IdP thử nghiệm riêng khi triển khai phân quyền. Dùng thư viện OIDC hỗ trợ Authorization Code và PKCE. FastAPI quản lý phiên đăng nhập nội bộ bằng cookie bảo vệ và kho phiên phía server. Quyền và địa bàn lấy từ cấu hình cấp quyền của dự án dựa trên định danh đã xác thực. Giao diện đọc trạng thái từ `GET /api/v1/me`. [OpenID Connect Core](https://openid.net/specs/openid-connect-core-1_0.html)
- Định nghĩa dependency thống nhất nhận thao tác và tài nguyên. Từ chối mặc định. Kiểm tra quyền tại FastAPI cho mọi yêu cầu, gồm thao tác ghi, đọc theo `release_id`/`graph_version`/địa bàn, tải tệp, GeoJSON, SSE và kết quả xuất. Phân biệt yêu cầu chưa đăng nhập và tài khoản đã đăng nhập thiếu quyền. Ghi audit thay đổi quyền, xuất dữ liệu nội bộ và các thao tác ghi nghiệp vụ. Cookie dùng HTTPS khi triển khai. Bảo vệ CSRF cho yêu cầu ghi dựa trên cookie. [OWASP Developer Guide về kiểm soát truy cập](https://devguide.owasp.org/en/04-design/02-web-app-checklist/07-access-controls/)
- Dùng API công khai với DTO theo danh sách trường cho phép. API công khai chỉ đọc sản phẩm có chính sách công khai và trạng thái thích hợp. Kiểm tra tài nguyên thực, phạm vi và mốc ở server khi người dùng mở link chia sẻ hoặc đổi query. Áp dụng đồng nhất cho bản đồ, tooltip, kết quả tìm địa danh, CSV và thông báo SSE. Các bản nháp, mô phỏng và evidence vận hành nằm ở namespace nội bộ.
- Kiểm kê các điểm vào của Nginx tới `live-api`, `simulation-api` và routing. Gate quyền áp dụng tại dịch vụ xử lý cuối hoặc qua gateway xác thực cùng cơ chế bảo vệ upstream. Chuyển các asset vận hành như `web/dashboard/public/geography/route-candidates.json` khỏi thư mục công khai nếu có thông tin chỉ dành cho điều phối. Tệp bản đồ nền đã được duyệt có thể giữ ở `public`. Khi triển khai, public chỉ đi qua web gateway, các cổng quản trị và database dành cho môi trường nội bộ được cấp quyền.
- Các tác vụ nền Airflow, xuất bản, mô phỏng và Tomorrow.io tiếp tục dùng định danh dịch vụ riêng. Chuyển shared token review/điều khiển về cơ chế đặc quyền dành cho dịch vụ khi tích hợp phiên người dùng, không cấp nguyên token cho tài khoản web. Tệp xuất nội bộ dùng quyền của người yêu cầu và thời điểm hết hạn.

## 7. Thứ tự triển khai và bàn giao

| Thứ tự | Việc làm và file chính | Điều kiện bàn giao |
| --- | --- | --- |
| **0 · Chốt nhu cầu và phân loại dữ liệu** | Rà soát ba luồng với người đại diện hoặc giảng viên. Dùng mốc Chiềng Sơ, một mốc thiếu dữ liệu và một tình huống nhiều lưu vực giao tuyến. Chốt sản phẩm công khai, thao tác nội bộ, phạm vi tỉnh/xã và nguồn xác minh điểm sơ tán. Cập nhật tài liệu này sau khi có phản hồi. | Mỗi vai trò hoàn thành các câu hỏi ở mục 2 bằng luồng hợp lý. Ghi người quyết định sản phẩm nào được công khai và phép ghi nào cần cấp riêng. |
| **1 · Đăng nhập và phân quyền API (P0)** | Thêm mô-đun danh tính/quyền trong `src/flashflood_data/serving/`, route `/api/v1/me`, cấu hình IdP và quyền trong Compose. Gắn gate vào `serving/app.py`, nhóm API impact, review, routing, simulation/live, Nginx và client. Cấp tài khoản thử nghiệm cho hai vai trò nội bộ, thêm bộ test theo người dùng–thao tác–địa bàn. | Kiểm tra gọi API trực tiếp cho đủ 3 vai trò, thiếu quyền, ngoài địa bàn, tài nguyên chưa công bố, URL tải ảnh/tệp và SSE. Cùng một tài khoản đã bị thu hồi quyền bị chặn khi dùng phiên còn mở. Response công khai không lẫn trường giới hạn. |
| **2 · Bản đồ mưa dùng chung (P0, làm song song với 1)** | Chuẩn hóa nguồn và mốc ở `serving/live/grid.py`, API bản đồ công khai và release. Tái sử dụng `mapData.ts`, `MapThemes.tsx`, `MapTools.tsx`, `BasinMap.tsx` và `App.tsx`. Thêm selector–timeline, tooltip, chú giải và drawer chi tiết dùng chung. Ghép với P0 quyền trước khi mở ra ngoài. | Ba vai trò có bản đồ mưa đã qua và dự báo khi đủ dữ liệu, với cùng mốc và cùng giá trị cơ sở. Có mẫu 0 mm, thiếu dữ liệu, mốc hết hạn, nguồn dự phòng và trạng thái không có `PROJECTED`. |
| **3 · Cổng người dân (P0)** | Hoàn thiện `ResidentPanel.tsx`, `ResidentWeather.tsx`, danh mục và chi tiết sự kiện đọc API công khai, lớp Sơn La, bản tin nguồn, tìm địa danh và kiểm thử điện thoại. | Một người mở `/tra-cuu` ở màn 390 px, chọn xã, xem bản đồ và giờ mưa, xem nguồn và mở một sự kiện thật. Bản đồ có trạng thái hữu ích khi thiếu Gold dự phóng. |
| **4 · Bàn điều phối của cán bộ (P0)** | Mở rộng `OfficerPanel.tsx` thành bản tin theo địa bàn, giữ mốc khi chuyển đến `ImpactExplorer.tsx` và `RoutingPanel.tsx`. Xây API tóm tắt theo xã/phường và khả năng tiếp cận trên release. Bổ sung xuất tóm tắt nội bộ có dấu vết. | Mở một mốc thật, tìm địa bàn ưu tiên, kiểm tra vùng xác minh với vùng tiềm năng, tra dân cư/công trình/cầu và so sánh tuyến đi qua nhiều lưu vực. Kiểm tra một đối tượng giao hai lưu vực chỉ xuất hiện một lần trong thống kê phạm vi. |
| **5 · Phân tích chuyên sâu (P1)** | Tối ưu đối chiếu nguồn, đồ thị và biểu đồ; thêm tile raster gốc từ Bronze nếu có đường phục vụ hiệu quả; xuất evidence theo snapshot và kiểm tra tái lập. | Chuyên viên giải thích vì sao một lưu vực được gắn cờ, đối chiếu mưa, runoff, độ ẩm và DQ, phát lại cùng kết quả theo snapshot và truy về nguồn đã dùng. |
| **6 · Quy trình cập nhật nội bộ (P1)** | Tích hợp phiên đăng nhập với review sự kiện, xác minh trạng thái đường và lưu kịch bản. Thêm audit, quy trình duyệt và cập nhật read model qua release. | Ghi nhận, duyệt và phát hành theo quyền riêng. Tái gửi một thao tác không tạo nhiều trạng thái. Bản công khai chỉ đổi sau khi được phép công bố. |

Tách các deliverable 1, 2, 3, 4 thành phần có thể kiểm thử độc lập. Test phân quyền và filter dữ liệu ở FastAPI, test bản đồ theo nguồn và mốc ở API và Playwright, test hai màn mới trên dữ liệu thực ở các độ rộng 390 px và 1366 px. Đo riêng thời gian API danh sách, lớp mưa theo mốc và lấy số liệu tác động. Giữ một ca smoke cố định ở Chiềng Sơ lúc 03:00 ngày 27/07/2025, một ca Live có thời tiết nhưng thiếu dự phóng Gold và một ca tuyến đi qua nhiều lưu vực được gắn cờ.

## 8. Tiến độ triển khai

- Đã có cổng công khai, quyền API theo từng thao tác và scope, OIDC, bảng cấp quyền đọc lại theo yêu cầu, và gate cho các đường dẫn tới dịch vụ nội bộ. Luồng tạo/thu hồi phiên đã có kiểm thử với IdP giả lập. Môi trường local cần issuer và tài khoản thực để nghiệm thu đăng nhập qua IdP. [Runbook phân quyền](../../runbooks/dashboard-access.vi.md)
- Đã có bản đồ mưa đã qua và dự báo dùng chung, cửa sổ 1/3/6 giờ theo dữ liệu khả dụng, tooltip và phân biệt 0 mm với thiếu dữ liệu. Kiểm tra bản phát lại 03:00 ngày 27/07/2025 có 179 lưu vực hiển thị mưa. Màn người dân đọc từ các API đã giới hạn trường.
- Đã có báo cáo giao không gian theo xã/phường và CSV theo release, lớp điểm tiếp cận từ Gold, luồng mở tác động hoặc định tuyến cùng mốc và chức năng đối chiếu nguồn mưa ở chuyên viên. Dữ liệu thật tại mốc kiểm thử trả 74 dòng xã/phường và 633 bản ghi điểm tiếp cận cần đối chiếu theo các nhóm đích và profile.
- Phần chuyên sâu đã có tải căn cứ theo release. Hàng đợi review có thể dùng phiên và quyền riêng để duyệt hoặc gửi công bố. Đã thêm tile mưa theo ô nguồn cho Chuyên viên, lưu và mở lại kịch bản mà release hỗ trợ, cùng luồng báo cáo đường với quyền gửi, xác minh và công bố riêng. Xem cách bật và kiểm tra các thao tác ở [runbook dashboard](../../runbooks/dashboard-access.vi.md). Địa bàn phơi nhiễm được thống kê theo lưu vực cho đến khi có contribution đủ độ phân giải để tổng hợp dân số và công trình theo xã.
