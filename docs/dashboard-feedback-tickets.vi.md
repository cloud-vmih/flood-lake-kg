# Ticket nghiệm thu Dashboard FloodLakeKG

P1 là thứ tự ưu tiên đề xuất cho lỗi cản trở thao tác hoặc thiếu đầu ra chính. P2 dành cho mở rộng chức năng. Các mã FLK trong tài liệu là mã theo dõi trong repo. Tiêu chí được đánh dấu sau khi có kết quả kiểm tra tương ứng.

| Mã | Ticket | Ưu tiên | Phụ thuộc |
| --- | --- | --- | --- |
| [FLK-001](#flk-001) | Đưa Dự phóng vào luồng Historical Replay | P1 | |
| [FLK-002](#flk-002) | Sửa nhãn giờ chồng nhau trong khung Replay | P1 | |
| [FLK-003](#flk-003) | Sửa độ tương phản khi tìm địa danh và công trình | P1 | |
| [FLK-004](#flk-004) | DataOps theo dõi DAG run, task và hàng đợi | P1 | |
| [FLK-005](#flk-005) | DataOps thống kê và tra cứu chất lượng dữ liệu | P2 | |
| [FLK-006](#flk-006) | DataOps truy xuất lineage theo release và snapshot | P2 | |
| [FLK-007](#flk-007) | Hiển thị hồ sơ lũ từ dữ liệu Silver đã xử lý | P1 | |
| [FLK-008](#flk-008) | Làm rõ các quyết định duyệt và trạng thái công bố | P1 | |
| [FLK-009](#flk-009) | Tính bù đánh giá mưa dư 1 và 6 giờ cho Replay | P1 | |
| [FLK-010](#flk-010) | Lọc danh sách lưu vực theo xã/phường | P2 | |
| [FLK-011](#flk-011) | Chồng lớp dữ liệu lên bản đồ nguy cơ | P2 | FLK-014 |
| [FLK-012](#flk-012) | Xử lý hàng đợi publish sự kiện lũ | P1 | |
| [FLK-013](#flk-013) | Hiện đủ mức nguy cơ mặc định ở góc nhìn cán bộ | P1 | |
| [FLK-014](#flk-014) | Tăng độ tương phản lớp mưa và làm rõ mưa nhẹ | P1 | |

## Đối chiếu trên môi trường local

- Replay Sơn La tại Chiềng Sơ hiển thị 0/12 mốc IFS ở chế độ Đã ghi nhận và 12/12 ở chế độ Cho phép ước tính. Đã kiểm tra dải 12 giờ ở 1.040 px và 1.366 px, trong khung thu gọn và khi phóng to.
- Hai timeline Sơn La đã công bố đủ 12/12 và 4/4 mốc. Tất cả 12 release ghim ba bộ đánh giá 1, 3 và 6 giờ. Cả ba cửa sổ có mưa dư ở đủ 12 mốc của Chiềng Sơ. Ngưỡng Policy A và bộ đầu vào chính của Impact và Routing dùng cửa sổ 3 giờ. [Replay 12 giờ](http://127.0.0.1:8097/?replay=replay-c49b75ca9a609a29539c3a1e23b64691564160fe4d91f2e612fd9d04cd4adec1) · [Replay 4 giờ](http://127.0.0.1:8097/?replay=replay-cb7e3d8fe84fbf8d444e3bc107d7d3dea40ab295a058ecf6769fab12f76ab81f)
- Bản đồ local lọc được theo 74 xã/phường. Xã Chiềng Sơ liên kết 6 lưu vực. Đã bật được cả năm lớp dữ liệu trong khung thu gọn và xác nhận góc nhìn cán bộ mặc định hiện tất cả mức nguy cơ.
- Cửa sổ mưa 1 giờ tại 19:00 có 161/179 lưu vực dưới 1 mm. Đã đối chiếu màu ảnh tile với giá trị tại các điểm lấy mẫu ERA5-Land, gồm ô 32,07 mm vào 01:00 hôm sau.
- API đọc được cả hai hồ sơ Chiềng Sơ và Muổi Nọi từ snapshot Silver `1972481576853751649`. Mỗi hồ sơ có 6 quan hệ lưu vực tham chiếu địa bàn. Lượt công bố gần nhất đã hoàn tất 6 task và cả 5 quyết định trong lịch sử đã được liên kết với hồ sơ Silver công bố.
- DataOps đọc được hàng đợi và tiến độ từ Airflow, thống kê 220.697 lần kiểm tra trong 7 ngày và 2.511.375 lần kiểm tra trong 30 ngày. Báo cáo 30 ngày có 33.995 cảnh báo và 146 lần từ chối. Replay cũ có 59 cạnh lineage. Từ hồ sơ Chiềng Sơ có 12 cạnh tới đầu vào trực tiếp, trong đó snapshot bằng chứng có thêm 4 cạnh truy ngược.
- `make test` đạt 2.229 ca với 44 ca skip theo cấu hình. `make lint`, `npm run build` và `git diff --check` đều thành công. Trong lượt Playwright với dữ liệu giả lập, 62 ca đạt ngay và một ca định tuyến đạt khi thử lại. Cả 3 ca Playwright dùng dữ liệu thật đều đạt, gồm đọc Replay công khai, duyệt qua KG và định tuyến bằng tài khoản phân tích, và kiểm tra đủ 12 mốc bằng hai góc nhìn phân tích và cán bộ.

## FLK-001

**Đưa Dự phóng vào luồng Historical Replay**

Link tổng quan của Replay chưa mở biểu đồ dự phóng. Mục này hiện sau khi chọn lưu vực ở góc nhìn có quyền phân tích. Với Chiềng Sơ, chế độ Đã ghi nhận trả 0/12 mốc IFS và Cho phép ước tính trả 12/12.

- [x] Người dùng có quyền phân tích nhìn thấy lối vào Dự phóng khi mở Replay. Nếu chưa chọn lưu vực, giao diện hướng dẫn chọn lưu vực ngay tại đó.
- [x] Kiểm tra Replay Sơn La 26–27/07/2025, lưu vực `4121025390`. Biểu đồ IFS đọc đủ 12 mốc với hạn 3 giờ ở chế độ Cho phép ước tính.
- [x] Hiện rõ giờ khả dụng ước tính, giờ tải thực tế và snapshot Silver. Kiểm tra trạng thái thiếu bản tin ở chế độ Đã ghi nhận và quyền truy cập của từng góc nhìn.

## FLK-002

**Sửa nhãn giờ chồng nhau trong khung Replay**

Ở màn hình rộng 1.040 px, nút giờ chỉ rộng khoảng 23 px trong khi chữ cần khoảng 34 px. Dải giờ bị đè chữ ở chế độ thu gọn.

- [x] Nút giờ giữ đủ chiều rộng và dải giờ cuộn ngang khi thiếu chỗ. Mốc đang chọn vẫn nằm trong vùng thấy được.
- [x] Kiểm tra timeline 12 mốc ở 1.040 px và 1.366 px, cả khung bên phải và chế độ phóng to. Các nhãn qua nửa đêm đọc được và chọn đúng mốc.

## FLK-003

**Sửa độ tương phản khi tìm địa danh và công trình**

Đã tái hiện chữ gần trắng trên nền trắng trong danh sách kết quả giao diện sáng và popup mở khi chọn tên công trình.

- [x] Tìm Sơn La và tìm trường học, đọc được tên và loại kết quả ở cả giao diện sáng lẫn tối.
- [x] Popup công trình, nút đóng, trạng thái rê chuột và focus bàn phím đều dễ phân biệt trên nền tương ứng.

## FLK-004

**DataOps theo dõi DAG run, task và hàng đợi**

DataOps đang đọc lần chạy gần nhất của 15 job từ audit lakehouse. Một bản ghi Airflow còn trạng thái `running` có thể là lượt cũ trong lúc Scheduler đã tắt.

- [x] Hiện lượt đang thực thi, đang xếp hàng, chờ retry và thất bại. Lọc theo nhóm pipeline và thời gian.
- [x] Mở từng lượt để xem DAG run ID, task, số lần thử, thời gian chờ, trạng thái và liên kết log Airflow.
- [x] Dùng dữ liệu Airflow và heartbeat để phân biệt lượt đang thực thi với lượt có trạng thái cũ. Kiểm tra trường hợp Scheduler tắt và bật lại.
- [x] Kiểm soát truy cập bằng quyền `dataops.read`. Các tín hiệu theo dõi và thời điểm cập nhật trạng thái được hiển thị trong DataOps.

## FLK-005

**DataOps thống kê và tra cứu chất lượng dữ liệu**

`meta.quality_results` đã lưu kết quả kiểm tra theo pipeline run, dataset và rule, gồm giá trị đo và giá trị kỳ vọng.

- [x] Có thống kê 7/30 ngày với bộ lọc dataset, nguồn và pipeline. Tách số kết quả kiểm tra với số dòng vi phạm khi có số liệu.
- [x] Mở một kết quả để xem rule, mức nghiêm trọng, giá trị đo, ngưỡng, phase, snapshot và lượt chạy liên quan.
- [x] Đối chiếu tổng và mẫu chi tiết với audit thật, bao gồm trường hợp cảnh báo, từ chối và chưa có số liệu.

## FLK-006

**DataOps truy xuất lineage theo release và snapshot**

Lượt publish sự kiện đã nghiệm thu có 20 liên kết lineage. Dữ liệu nằm ở `meta.lineage_edges`, `meta.table_snapshot_ref` và manifest của release.

- [x] Từ release, sự kiện hoặc snapshot đã audit, mở được lượt xử lý và lần ngược đến các input snapshot hoặc raw object thực sự có liên kết.
- [x] Hiện bảng, snapshot ID, vai trò của input và phiên bản xử lý. Quan hệ thể hiện đúng theo edge đã ghi.
- [x] Nghiệm thu trên lượt publish đã xác minh và một release Replay. Kiểm tra thông báo khi một bước chưa có lineage.

## FLK-007

**Hiển thị hồ sơ lũ từ dữ liệu Silver đã xử lý**

Tám hồ sơ đã kiểm tra có thời điểm, mã địa bàn và lưu vực liên quan. Các hồ sơ này chưa có ranh giới vùng ảnh hưởng được xác minh.

- [x] Danh sách và chi tiết đưa loại lũ, thời gian xảy ra theo giờ Việt Nam, độ chính xác về thời gian, xã/phường và lưu vực liên quan lên trước bằng chứng báo chí.
- [x] Tên địa bàn lấy từ mã hành chính đã xử lý. Phân biệt giờ xảy ra với giờ đăng bài.
- [x] Mỗi liên kết lưu vực ghi rõ loại quan hệ, vị trí tham chiếu hay vùng ảnh hưởng đã xác minh. Chọn một lưu vực mở được vị trí tương ứng trên bản đồ.
- [x] Đối chiếu hồ sơ Chiềng Sơ và Muổi Nọi với snapshot Silver đã audit.

## FLK-008

**Làm rõ các quyết định duyệt và trạng thái công bố**

Hàng đợi đang gom theo bài báo. Lịch sử quyết định dùng mã đoạn trích rút gọn nên khó nhận ra quyết định thuộc sự kiện nào.

- [x] Phân biệt Chờ duyệt, Đã duyệt, Đã loại và Đã công bố, gồm trường hợp đã duyệt và đang chờ publish.
- [x] Mỗi mục lịch sử có tiêu đề bài, đoạn bằng chứng, loại lũ, xã, thời gian xảy ra, người duyệt và hồ sơ đã ghép nếu có.
- [x] Kiểm tra một bài có nhiều đoạn về các sự kiện khác nhau, một đợt duyệt theo nhóm và một quyết định đã xuất hiện trong Silver sau publish.

## FLK-009

**Tính bù đánh giá mưa dư 1 và 6 giờ cho Replay**

Trước khi nâng cấp, ba timeline cũ chỉ ghim assessment 3 giờ. Chiềng Sơ có mưa dư và ngưỡng 3 giờ ở đủ 12 mốc của ca dài.

- [x] Tính bù bộ Gold 1 và 6 giờ cùng ngữ cảnh với bộ 3 giờ. Thể hiện rõ trường hợp thiếu dữ liệu hoặc thiếu ngưỡng áp dụng.
- [x] Release mới ghim cả ba cửa sổ đã audit. Công bố timeline tham chiếu release mới và truy được các window từ API Replay.
- [x] Đối chiếu mưa dư, ngưỡng và mức đánh giá trên dashboard cho ca Sơn La 12 mốc. Impact và Routing tiếp tục dùng cửa sổ chính 3 giờ. Các timeline cũ truy được theo snapshot đã ghim.

## FLK-010

**Lọc danh sách lưu vực theo xã/phường**

Bộ chọn bản đồ là danh sách mã phẳng. Màn điều phối đã có quan hệ giao nhau giữa xã và lưu vực theo địa giới.

- [x] Lọc hoặc gom danh sách theo tên xã/phường, giữ khả năng tìm theo mã lưu vực.
- [x] Lưu vực giao nhiều xã xuất hiện trong các bộ lọc phù hợp. Hiện nhóm chưa xác định xã nếu không có liên kết.
- [x] Chọn xã hoặc lưu vực cập nhật nhất quán danh sách và vị trí trên bản đồ. Đối chiếu dữ liệu với phiên bản lưu vực và địa giới đang xem.

## FLK-011

**Chồng lớp dữ liệu lên bản đồ nguy cơ**

Bản đồ chủ yếu đổi chỉ số để hiển thị từng lớp. Mưa, runoff và độ ẩm đã có dữ liệu cho mốc Replay đã kiểm tra.

- [x] Giữ lớp nguy cơ nhìn được khi bật đồng thời mưa, runoff, độ ẩm đất, lớp phủ bề mặt hoặc độ cao. Bật/tắt và chỉnh độ đậm từng lớp.
- [x] Mỗi lớp có chú giải, đơn vị và nguồn. Phân biệt chỉ số theo giờ với lớp tĩnh, và độ phủ dữ liệu với lớp phủ bề mặt.
- [x] Khi chọn lưu vực, hiển thị giá trị cùng mốc để đối chiếu các lớp. Ghi rõ nếu khác thời điểm hoặc thiếu dữ liệu.
- [x] Kiểm tra nhiều lớp cùng bật trên nền sáng và tối, với lớp mưa áp dụng thang màu FLK-014.

## FLK-012

**Xử lý hàng đợi publish sự kiện lũ**

Lượt publish thật vào `flood_news_collection` ở trạng thái `queued`, với 557 giây chờ ghi nhận trong Airflow khi Scheduler đang tắt. Sau khi bật Scheduler và Spark, cả sáu task hoàn tất và Silver đã công bố.

- [x] Dashboard báo rõ trạng thái DAG và Scheduler trước khi gửi. Sau khi gửi, hiện mã run, thời gian chờ, task đang chạy hoặc lỗi và trạng thái Silver đã công bố.
- [x] Khi nhóm dịch vụ công bố hoạt động, lô đã gửi được Scheduler tự nhận. Nút publish và retry dùng đúng mã lô, và thao tác lặp lại không tạo lượt trùng.
- [x] Kiểm tra trường hợp Scheduler tắt, DAG pause, Spark chưa sẵn sàng và khôi phục. Vận hành được nhóm công bố sự kiện trong phạm vi của nó.

## FLK-013

**Hiện đủ mức nguy cơ mặc định ở góc nhìn cán bộ**

Bộ lọc mặc định chỉ vẽ 3/179 lưu vực Ưu tiên rà soát tại mốc thử. Sau khi chọn Tổng lưu vực, bản đồ hiển thị đủ 3 Ưu tiên rà soát, 52 Theo dõi, 113 Không gắn cờ và 11 Thiếu dữ liệu.

- [x] Mở màn cán bộ lần đầu hiện tất cả các mức có dữ liệu trong release.
- [x] Lọc nhanh từng mức vẫn hoạt động. Chú giải, số lưu vực đang hiển thị và bản đồ thống nhất khi lọc hoặc bỏ lọc.
- [x] Đối chiếu mốc Replay đã kiểm tra với số đếm từ API và xác nhận các màu hiển thị trên bản đồ.

## FLK-014

**Tăng độ tương phản lớp mưa và làm rõ mưa nhẹ**

Thang hiện hành là 0–100+ mm. Mốc mưa 1 giờ đã kiểm tra có 161/179 lưu vực dưới 1 mm, khiến phần lớn bản đồ dùng tông xanh sẫm sát nền tối.

- [x] Dùng dải màu riêng cho mưa, có các mốc chia dễ nhận ra ở vùng mưa nhẹ. Dùng mốc cố định theo cửa sổ để so sánh được qua giờ.
- [x] Phân biệt được 0 mm, mưa nhẹ và thiếu dữ liệu trên nền sáng, tối và vệ tinh. Chú giải khớp màu bản đồ ở chế độ theo lưu vực và ô lưới nguồn.
- [x] Đối chiếu cửa sổ 1 giờ của ca Sơn La đã kiểm tra và một mốc mưa lớn. Tooltip giữ đúng giá trị mm.
