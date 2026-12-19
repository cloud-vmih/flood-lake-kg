# Pilot crawl keyword tin lũ Sơn La

Ngày chốt: **04/10/2026**. Trạng thái: **code triage đã vào repo, chưa DAG, chưa lịch chạy.**

## 1. Mục tiêu và phạm vi

Mở rộng bằng chứng sự kiện lũ ngoài file Excel `Lu_Son_La_2020_2026.xlsx`
(30 dòng, 2020–14/08/2026). Pilot chỉ làm **triage giữ/loại + gắn địa danh**,
chưa trích số liệu có cấu trúc (số chết, thiệt hại).

## 2. Kết quả đo được (42 URL seed)

| Phiên bản | Giữ | Bài học |
|---|---|---|
| v1 (24 từ, cả trang) | 40/40 | Đúng hết trên tập chọn tay nhưng mù với tin chỉ ghi tên xã |
| v2 (110 từ + auto-loại) | 23/40 | Gazetteer có tác dụng (Bó Sinh, Pá Kìm, Ít Ong bắt được) nhưng rule loại trừ lỗi 17 bài vì dính menu/sidebar |
| v3 khuyến nghị (110 từ + article-scope + match có dấu + exclude làm cờ) | **37/41 tải được** | `Co Mạ` hết nhầm `có mà`; 4 bài lọt do template từng báo |

Ba lỗi đã gặp và cách sửa: server nén gzip mà client không giải nén;
sidebar tin-liên-quan xoay vòng làm kết quả thiếu ổn định; trang Tiền Phong
có 40 thẻ `<article>` giả, VnExpress render bằng JS.

Fetch ổn định 40–41/42 qua nhiều lần chạy. Hai lỗi đã biết mặt: SSL
`anninhthudo.vn` (chuỗi chứng chỉ thiếu) và 503 `vneconomy.vn` (tạm thời,
chạy lại được).

## 3. Quyết định đã chốt (đừng làm ngược khi chưa bàn lại)

1. Quy tắc giữ bài: `flood AND place AND NOT exclude`; exclusion chỉ làm
   **cờ review** (`--no-exclude`), không auto-loại — vì `dự báo thời tiết`,
   `xả lũ`, `giá vàng` đều xuất hiện hợp lệ trong tin lũ thật.
2. Địa danh match trên **chữ có dấu gốc**, từ lũ match không dấu.
3. Gazetteer 75 xã/phường sinh tự động từ
   `dataset/harmonized/admin/admin_commune_2025.geoparquet`, không chép tay.
4. Chưa DAG, chưa lịch: code ở trạng thái thư viện + test. Data crawl không
   commit (tái tạo từ seeds + keywords); chỉ fixture mẫu vào git.
5. `src/` không bao giờ import airflow để DAG sau này chỉ bọc mỏng, không
   viết lại logic.

## 4. Bản đồ file

- Logic: `src/flashflood_data/news/` (`fetcher`, `extractor`, `keywords`,
  `seeds`) — stdlib only, không thêm dependency.
- Config: `config/news_crawl/` (`seeds.csv` 42 URL, `keywords_v2.yaml`,
  `domains.yaml` để khung selector từng báo cho vòng sau).
- Sinh keyword: `tools/news_crawl/build_keywords_v2.py`.
- Chạy tay: `.venv/bin/python tools/news_crawl/crawl.py --limit 5`
  (`--all` để chạy hết; kết quả vào `dataset/news_crawl/outputs/` —
  gitignore theo cả `dataset/`, máy nào cũng có, ngoài state Docker).
- Test offline: `pytest tests/unit/news_crawl -q` (không cần mạng/Docker).

## 5. Việc còn lại (theo thứ tự)

1. Selector boc than bai rieng cho 6 domain chính (VTV, Nhân Dân, Tuổi Trẻ,
   VnExpress, VietnamPlus, Báo Sơn La) vào `domains.yaml`.
2. Trích số liệu có cấu trúc (ngày, xã, số nhà, thiệt hại) → tiền đề cho
   `bronze.historical_event_raw`.
3. DAG `flood_event_landing` manual (chưa lịch), rồi mới tính lịch quét mới.

## 6. Quét RSS để tìm bài mới

Chạy từ thư mục gốc của repo bằng `.venv/bin/python tools/news_crawl/discover_articles.py`.
Danh sách mặc định nằm ở [feeds.txt](../config/news_crawl/feeds.txt), mỗi URL một dòng.
Nguồn ban đầu gồm Tuổi Trẻ (Thời sự) và Báo Nhân Dân (Môi trường).
Có thể truyền `--feed URL` nhiều lần để chọn nguồn riêng cho một lần chạy,
hoặc `--feeds-file PATH` để dùng một danh sách khác.

Kết quả ở `dataset/news_crawl/rss/acquisition.json`. `new_articles` đếm bài
lần đầu được chọn trong manifest, `updated_articles` đếm bài có phiên bản mới,
và `results` giữ các bài đã chọn qua các lần chạy cùng các URL cần thử lại.
Truyền `--refresh` khi muốn kiểm tra lại nội dung các URL đang xuất hiện trên RSS.
Trạng thái `partial` và mã thoát 1 cho biết có lỗi thu thập.
Khi chạy CLI, kết quả dừng ở archive. DAG đọc toàn bộ manifest để nạp cả
những bài đã lưu thủ công trước đó.

DAG Airflow `flood_news_collection` quét RSS lúc 07:00 hằng ngày theo giờ Việt Nam.
DAG mới mặc định bật, dùng lại archive local và không chạy bù các ngày đã lỡ.
Có thể theo dõi hoặc tạm dừng DAG trong Airflow UI. Máy triển khai cần chạy
scheduler, DAG processor và API server của dự án. Lệnh chạy tay và DAG dùng chung
khóa `.collect.lock` khi ghi vào cùng thư mục output.

Sau khi quét RSS, DAG chạy `publish_news_bronze` để nạp Raw và Bronze.
Nếu một nguồn lỗi, DAG thử lại sau 10 phút rồi tiếp tục với các bài khả dụng
khi manifest có trạng thái `partial`. Xem `errors` và các dòng `failed` trong manifest.
Nếu archive rỗng và quét thành công, DAG bỏ qua các bước xử lý tiếp theo.

DAG đối chiếu phiên bản bài và nhật ký nạp trước khi ghi. Sau đó, DAG chạy
các task dùng chung với `flood_event_mentions` và `silver_flood_events` theo thứ tự.
Mỗi bước Silver tự kiểm tra snapshot và trạng thái lần chạy trước để bỏ qua
kết quả còn hợp lệ hoặc tiếp tục sau lỗi. Cần có dữ liệu địa giới và lưu vực,
Spark gateway và các pool `bronze_writer`, `silver_writer` của dự án.
Không cần kích hoạt riêng hai DAG Silver. Các bài cũ nằm trên máy đã quét,
nên khi triển khai máy khác cần quét bổ sung trên máy đó hoặc chuyển cả archive.

### Theo dõi bài báo trong khi chạy

Trong Airflow, chọn `flood_news_collection`, mở lượt chạy rồi chọn task
`collect_rss` → **Logs**. Dòng `[RSS]` cho biết bảng tin đang quét. Các dòng
`[Mới]`, `[Đã có]`, `[Cập nhật]`, `[Loại ...]` và `[Tải lỗi]` ghi URL và
kết quả từng bài. Với bài đọc được, log có tiêu đề, từ khóa và địa danh khớp.
Task `publish_news_bronze` ghi tiến độ từng bài cần nạp. Chạy CLI cũng in log
thu thập ra terminal. File `acquisition.json` tổng hợp sau khi kết thúc lượt quét.

Bộ trích xuất `rules-v8` đọc ngày đăng do báo cung cấp để bổ sung năm cho
ngày/tháng trong câu mô tả sự kiện, tối đa 31 ngày trước ngày đăng theo giờ
Việt Nam. Xem `raw_facts_json.year_from_publication` để nhận biết năm suy ra.
Khi thiếu ngày xảy ra hoặc có nhiều địa danh phù hợp, cần rà soát thêm.

### Lấy bổ sung bài cũ và tiếp tục quét RSS

Từ thư mục gốc, chạy `.venv/bin/python tools/news_crawl/discover_articles.py --since 2026-01-01`
để tìm bài lịch sử đến ngày hiện tại ở Việt Nam và đọc cả RSS đang cấu hình.
Có thể thêm `--until 2026-07-31` để giới hạn ngày cuối của phần lịch sử.
Hai mốc đều tính theo **ngày đăng bài**. RSS vẫn đọc danh sách tin hiện tại.

Luồng lịch sử đọc sitemap tin theo tháng của Báo Nhân Dân, chọn các đường dẫn
chứa từ khóa lũ và địa danh, kiểm ngày đăng từ metadata HTML và lọc lại toàn văn.
Bài có tiêu đề chung chung có thể bị bỏ sót. Ngày cập nhật sitemap và ngày xảy ra lũ
không được dùng thay cho ngày đăng. Đọc `history_candidates`, `errors` và
`published_date` trong manifest để xem kết quả. Nếu lần quét lịch sử báo lỗi,
chạy lại với cùng khoảng ngày để thử lại.

Sau đợt lấy bổ sung, dùng lệnh quét RSS ở mục 6 với cùng thư mục output.
Cả hai cách lấy bài dùng chung archive và khóa URL chuẩn. Lượt Airflow tiếp theo sẽ xử lý cả các bài vừa bổ sung.
