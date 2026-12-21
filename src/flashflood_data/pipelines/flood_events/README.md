# Flood events

[Hướng dẫn vận hành và duyệt tin](../../../../docs/runbooks/flood_news_review.vi.md)

| Bước | Đọc mã theo thứ tự |
| --- | --- |
| Bảng lịch sử | DAG `historical_flood_to_bronze` → `historical_ingest.py` → `bronze.py`. |
| Báo điện tử | DAG `flood_news_collection` → `tools/news_crawl/discover_articles.py` → package `flashflood_data.news` → `news_batch.py` chọn phiên bản còn thiếu → `news_ingest.py` nạp Raw, Bronze và audit. |
| Trích bằng chứng | `airflow.py` → `runtime.py` ghim snapshot → `spark_job.py` → `reader.py`, `normalize.py`, `document_revision.py` → `mentions.py`, `extractors/rules.py`, `gazetteer.py`. |
| Duyệt | Dashboard → `serving/flood_review.py` → `shared/flood_review.py` lưu quyết định. Nút công bố gửi một mã lô vào `flood_news_collection` với `review_only=true`. `curation.py` áp dụng đúng lô đó trên Spark. |
| Hợp nhất | `silver_flood_events` → `incremental.py` → `events.py` và `consolidate.py` → `basin_link.py`. Đầu ra gồm sự kiện, bằng chứng và liên kết lưu vực. |

Hai bước Silver dùng chung `quality.py`, `staging.py` và publisher Iceberg.
DAG thu thập gọi trực tiếp các task Silver. Có thể chạy từng DAG Silver riêng
để kiểm tra. KG và Replay đọc các bản công bố đã audit.
