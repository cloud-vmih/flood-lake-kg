# Thu thập, duyệt và phát lại sự kiện lũ Sơn La

![Luồng tin báo từ kho cục bộ qua Raw, Bronze, Silver, duyệt trên dashboard và công bố hồ sơ](assets/flood-news-flow.svg)

[Phóng to sơ đồ](assets/flood-news-flow.svg) · [Bản PNG để chèn vào báo cáo](assets/flood-news-flow.png)

**Mỗi lần duyệt áp dụng cho một đoạn trích.** Ví dụ, ba báo cùng đưa tin về một trận lũ
có thể tạo ba bằng chứng cho cùng một hồ sơ. Bấm duyệt sẽ lưu quyết định.
Sau khi duyệt xong một nhóm, bấm **Công bố các quyết định đã duyệt** để yêu cầu Airflow cập nhật Silver.
KG và Replay có lịch kiểm tra riêng, xem [mục 4](#4-kg-và-historical-replay).

Mở [Sự kiện lịch sử](http://127.0.0.1:8097/events) → **Duyệt bằng chứng**.
Nhập tên người duyệt và mã `FLOOD_REVIEW_TOKEN` trong `.env` của máy chạy API.
Mã này độc lập với mã mô phỏng. Trên máy mới, dùng `openssl rand -hex 32` để sinh
một mã riêng rồi gán vào `.env`. Để trống thì API từ chối đọc và ghi hàng đợi.
Giữ mã trên máy vận hành. Tên người duyệt do người dùng tự khai, chưa có tài khoản riêng.

## 1. Chuẩn bị

Cần lakehouse, Airflow, Spark, Trino, địa giới Sơn La và `silver.dim_basin`.
Lần đầu cài đặt hoặc sau khi pull thay đổi này, chạy các lệnh dưới đây từ thư mục gốc.
`make lakehouse-init` tạo mật khẩu nội bộ `FLOOD_REVIEW_AIRFLOW_PASSWORD` nếu chưa có.
`airflow-init` tạo tài khoản `flood_review_publisher` và cấp quyền cho DAG tin lũ.
Mã nhập trên giao diện vẫn là `FLOOD_REVIEW_TOKEN`.

```bash
make lakehouse-init
docker compose up airflow-init
docker compose --profile query build dashboard-api dashboard-web
docker compose --profile query up -d --wait dashboard-api dashboard-web
```

## 2. Thu thập và nạp

`flood_news_collection` chạy lúc **07:00 giờ Việt Nam** khi được bật.
Bảy bảng tin và sitemap tin mới thuộc sáu báo nằm trong
[feeds.txt](../../config/news_crawl/feeds.txt). Mỗi lượt kiểm tra lại tối đa
bốn URL gần đây theo vòng, bên cạnh các URL lỗi cần thử lại.
Luồng lịch sử tra sitemap theo tháng của Nhân Dân và VietnamPlus.
Hai ngày dưới đây đều được tính vào khoảng **ngày đăng**.

```bash
PYTHONPATH=src .venv/bin/python tools/news_crawl/backfill.py \
  --since 2020-01-01 --until 2026-12-19
```

Lệnh chỉ thu thập vào `dataset/news_crawl/rss/`. Chạy lại cùng khoảng sau khi
ngắt để tiếp tục. Xem `backfill/*.json` theo tháng và `acquisition.json` cho
danh sách bài gộp. Thêm `--retry-partial` để thử lại các tháng lỗi.
Mã thoát 1 kèm `Partial months` cho biết còn tháng chưa hoàn tất.
Không chạy đồng thời với `collect_rss` trên cùng thư mục.

Dùng Trigger DAG trên Airflow cho `flood_news_collection`.

| Cấu hình JSON | Công việc |
| --- | --- |
| `{}` | Quét tin mới, nạp tối đa 12 bài còn thiếu, chạy hai bước Silver. |
| `{"archive_only":true,"max_articles":12}` | Bỏ qua mạng, nạp từ kho cục bộ rồi chạy Silver. Tăng giảm số bài tùy thời gian giữ pool Bronze. |
| `{"review_only":true}` | Chỉ chạy hai bước Silver để áp dụng các quyết định mới. |

Đọc `processed` và `remaining` trong log `publish_news_bronze`.
Một lần trigger xử lý một lô. Các lần sau ưu tiên tin RSS thiếu ngày rồi đến
bài lịch sử mới nhất. Phiên bản trùng checksum văn bản, object, bộ đọc và audit
thành công được bỏ qua. Bài có nội dung thay đổi được kiểm tra như phiên bản mới.

Bộ lọc dùng từ khóa, địa danh, dấu hiệu quan sát và câu điều kiện. Bài chỉ
nêu nguy cơ có thể bị loại. Tên xã trùng, bài nhiều tỉnh và tiêu đề chung
có thể làm sai lệch kết quả. Báo ảnh ngắn có thể dùng thêm chú thích ảnh từ
chính bài. Bản dưới 200 ký tự vẫn nằm ở `articles/*/rejected/`.
Số bài không đại diện cho số trận lũ. Khoảng trống tin báo là chưa có nhãn.

## 3. Duyệt từng đoạn trích

1. Mở liên kết gốc và kiểm tra nội dung xung quanh đoạn trích. Một bài có thể nói đến nhiều nơi hoặc nhiều thời điểm.
2. Kiểm tra loại lũ, xã và thời điểm xảy ra theo giờ Việt Nam. Ngày đăng bài có thể khác ngày xảy ra lũ.
   - Hệ thống đối chiếu địa danh với danh mục xã, phường Sơn La 2025. Khi nhận ra một xã duy nhất, biểu mẫu sẽ điền sẵn và ghi rõ gợi ý lấy từ đoạn trích hay toàn bài. Nếu có nhiều xã, hãy kiểm tra địa bàn của từng bằng chứng trước khi chọn. Với sự kiện trước 01/07/2025, đối chiếu lại địa giới hiện nay.
   - **Chỉ biết ngày** → chọn một ngày. Hệ thống lưu khoảng từ 00:00 ngày đó đến trước 00:00 hôm sau, với độ chính xác `day`. Đây là phạm vi của thông tin trong nguồn, không khẳng định lũ kéo dài 24 giờ.
   - **Biết giờ bắt đầu** → nhập mốc bắt đầu và để trống giờ kết thúc nếu chưa biết. Silver lưu `end_time = null` và chỉ dùng mốc đã biết để ghép bằng chứng. Ví dụ mốc 02:00 khớp khoảng 02:00–04:00, còn mốc 04:00 nằm ngoài khoảng. Replay tự động chờ hồ sơ có đủ hai mốc.
3. Chỉ nhập tọa độ khi có căn cứ. Tọa độ phải thuộc xã đã chọn. Xã hoặc điểm chỉ dùng đối chiếu vị trí. Chưa xác minh được diện tích ngập thì giữ trống. Ghi thiệt hại bằng VND và để trống các số liệu chưa biết.
4. Nếu nhiều báo cùng mô tả một sự kiện, chọn hồ sơ đã có hoặc để hệ thống đối chiếu theo xã, loại và khoảng thời gian giao nhau. Kết quả có nhiều cách ghép hoặc số liệu mâu thuẫn cần rà soát thêm. Không gộp cả đợt mưa liên xã thành một hồ sơ chỉ vì trùng ngày.
5. **Duyệt nhanh** lưu ngay bằng một lần bấm khi loại lũ, xã và thời gian đã rõ, địa giới có hiệu lực và không còn cảnh báo khác cần xử lý. Nút này ẩn nếu bạn sửa biểu mẫu hoặc xã chỉ được gợi ý từ toàn bài. Khi đó dùng **Xác nhận sự kiện**. Ghi chú khi duyệt là tùy chọn. **Loại đoạn trích** cần lý do ít nhất 3 ký tự. Để lại hàng đợi nếu chưa đủ bằng chứng.
6. Bấm **Công bố các quyết định đã duyệt** một lần. Dashboard gửi cả quyết định duyệt và loại vào một lượt `flood_news_collection` với `review_only=true`. Nếu chưa cần cập nhật ngay, có thể đợi lịch 07:00.
7. Khi Silver xử lý xong, bấm **← Sự kiện lịch sử** để tải lại danh mục. Việc hợp nhất có thể bổ sung bằng chứng cho hồ sơ cũ hoặc tạo hồ sơ mới.

Trong lúc chờ hoặc chạy, giao diện kiểm tra trạng thái mỗi 15 giây. Nếu mất kết nối,
bấm **Kiểm tra lại**. Nếu DAG đang pause, bật lại DAG trong Airflow.
Nếu lượt công bố báo lỗi, xem log rồi chọn **Thử công bố lại**.
Gửi lại cùng nhóm qua dashboard sẽ dùng lại lượt đã tạo trừ khi bạn chủ động thử lại sau lỗi.

API lưu một JSON cho mỗi quyết định tại
`${LAKEHOUSE_DATA_ROOT:-./dataset/lakehouse}/staging/flood-reviews/`.
Sao lưu thư mục này trước khi dọn staging. Gửi lại cùng quyết định được chấp nhận,
ghi đè bằng quyết định khác bị chặn. Chưa hỗ trợ hoàn tác trên web.
API gửi mã lô `review_batch` gồm mốc quyết định cuối cùng và checksum nhóm.
Hai bước Silver đọc cùng nhóm. Quyết định lưu sau khi bấm nút sẽ được xử lý
ở lượt sau. Nếu danh sách thay đổi trước khi yêu cầu đến API, hãy làm mới
rồi công bố lại. Không sửa hoặc xóa JSON đã lưu khi tác vụ đang chạy.

Silver đối chiếu `mention_id`, tài liệu, phiên bản và checksum đoạn trích.
Bản mới của tin cần duyệt lại. Quyết định đã áp dụng nằm trong
`silver.flood_event_mention.raw_facts_json.review`. Các đoạn bị loại vẫn giữ
dấu vết, chỉ đoạn được chấp nhận mới đi vào bước hợp nhất. Hồ sơ cũ đã công bố
không tự bị thu hồi khi một bài mới không còn nhắc đến sự kiện.

## 4. KG và Historical Replay

- Sau khi Silver hoàn tất, bật hoặc trigger `kg_graph_sync` nếu muốn cập nhật Neo4j.
  Khi bật, DAG kiểm tra mỗi 15 phút. Trong chi tiết sự kiện chọn **Xem liên kết trên đồ thị tri thức**.
  API chỉ trả liên kết khi phiên bản sự kiện và snapshot phù hợp với đồ thị READY mới nhất của phạm vi.
  `MENTIONS` nối tài liệu với sự kiện, `EVENT_LOCATION_REF` chỉ vị trí tham chiếu,
  `AFFECTS` yêu cầu vùng ảnh hưởng đã xác minh.
- `gold_flood_replay_discovery` kiểm tra lúc **09:35 giờ Việt Nam**. Chỉ xét
  hồ sơ hiện hành được duyệt, khoảng thời gian đủ rõ và dài tối đa 72 giờ sau
  khi làm tròn ra hai biên giờ. Bỏ qua hồ sơ đã có Replay READY cùng phiên bản.
- Mỗi giờ cần release hồi cứu CURRENT đã audit, đủ dữ liệu và tương thích về
  cấu hình, ngưỡng, đồ thị và phiên bản sự kiện. Thiếu giờ thì chờ, không tự
  chạy cả chuỗi Assessment và Impact. Xem log `find_ready_events` và
  [hướng dẫn chạy bù](historical-replay.md). Lịch phát lại cũ vẫn giữ nguyên.
