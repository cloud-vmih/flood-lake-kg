# Chạy PDIR‑Now dự phòng GSMaP NOW

PDIR‑Now là nguồn mưa vệ tinh theo giờ của CHRS. DAG lấy mỗi cửa sổ UTC giờ
tròn, cắt theo AOI thủy văn Sơn La L12 và lưu NPZ vào Raw. Bronze ghi một
raster slice mỗi giờ. Silver quy đổi theo diện tích ô giao basin và giữ nguồn
`pdir_now` riêng. [Đặc tả CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow_readme.txt)

## Chạy thử Raw → Bronze → Silver

Dùng bộ AOI hiện tại đã xác thực. Nếu máy mới chưa có bộ AOI, dùng
`make lakehouse-aoi`. DAG dùng `hydrological_aoi.geoparquet` để cắt dữ liệu
và dùng `vietnam_hydrological_aoi.geoparquet` cho lưới tham chiếu. Cửa sổ thử
09–10 UTC ngày 05/12/2026 đã có trên CHRS. Bộ AOI tại thời điểm kiểm gồm 179
basin và 1.440 ô PDIR‑Now.

```bash
make lakehouse-build spark-build
make lakehouse-all-up
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags unpause silver_weather_incremental
docker compose exec -T airflow-scheduler airflow dags trigger pdir_now_ingest \
  --conf '{"mode":"backfill","start":"2026-12-05T09:00:00Z","end":"2026-12-05T10:00:00Z","object_limit":1}'
```

`pdir_now_ingest` tạo ở trạng thái paused. Unpause nếu Airflow giữ trigger
ở trạng thái queued. Lịch chạy phút 20 và 50 UTC sẽ bắt đầu khi unpause.
DAG công bố asset Bronze cho Silver incremental khi có slice mới.

```sql
SELECT window_start, window_end, unit, value_kind, cardinality(cell_indices) AS cells
FROM lakehouse.bronze.weather_raster_slice
WHERE source_id = 'pdir_now'
ORDER BY window_end DESC
LIMIT 10;

SELECT window_start, window_end, COUNT(DISTINCT basin_id) AS basins,
       MIN(valid_coverage_fraction) AS min_coverage
FROM lakehouse.silver.basin_weather_value
WHERE source_id = 'pdir_now' AND variable = 'precipitation'
GROUP BY 1, 2
ORDER BY 2 DESC
LIMIT 10;
```

Giờ chưa có tệp được ghi vào fetch audit với `PdirNowNotPublished`. Lịch tự động
kiểm lại trong phạm vi 24 giờ gần nhất. Với khoảng cũ hơn, trigger `backfill`
với biên giờ UTC. `archive_start_at` cho phép backfill tay từ 01/01/2020
trong phạm vi đồ án. `start_at` vẫn điều khiển mốc bắt đầu chạy tự động.
Tra file trong [kho giờ CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow1hourly/).
Thêm `"recheck_revisions":true` vào conf của khoảng nhỏ nếu
cần tải lại để so checksum. `ETag` và `Last-Modified` nếu có được ghi trong
metadata. Payload cắt AOI đổi checksum sẽ tạo Raw revision mới. Payload Raw
đủ điều kiện lifecycle có thể hết hạn sau 7 ngày. Lịch sử Bronze/Silver và
lineage vẫn phục vụ đối chiếu. `available_at` của file backfill ghi thời điểm
hệ thống thực sự nhận được file. Dùng dữ liệu này để hiệu chỉnh theo lịch sử
của sản phẩm và giữ `available_at` khi kiểm tra vận hành theo thời điểm.

Nếu Bronze đã commit nhưng task `emit_bronze_change` bị lỗi, clear task đó
trong run gốc để phát lại sự kiện từ kết quả Bronze của run. Silver tự kiểm
receipt khi nhận lại cùng `change_id`.

## Kiểm và bật Gold operational

`allow_pdir_now_fallback` đã bật trong `config/pipelines/gold/basin_flood_assessment.yaml`.
Sau khi xác nhận dữ liệu ở Silver, trigger `gold_basin_flood_assessment` ở mode
operational. Lần đầu chọn một target giờ
tròn đã có đủ đầu vào và dùng `as_of_time` sau thời điểm Silver publish.
Assessment tính 1, 3 và 6 giờ. Cửa sổ 6 giờ cần sáu giờ mưa liên tiếp.
Để kiểm mưa dư SCS–CN, cần thêm chuỗi warm-up đủ để nhận diện đoạn
khô trước đợt mưa. Gold phản ánh độ đầy đủ của đầu vào khi có giờ thiếu.

```bash
docker compose exec -T airflow-scheduler airflow dags trigger gold_basin_flood_assessment \
  --conf '{"run_mode":"operational","start":"2026-12-05T10:00:00Z","end":"2026-12-05T11:00:00Z","as_of_time":"2026-12-06T12:00:00Z"}'
```

Thay `as_of_time` bằng mốc khả dụng thực tế của **các lần publish trên máy
đang thử**, kể cả khi tải bù file cũ. Gold ưu tiên GSMaP NOW hợp lệ trước PDIR‑Now
theo đúng cặp `window_start` và `window_end`. IFS có ngữ nghĩa dự báo riêng.

Với `run_mode: retrospective`, mưa được chọn theo thứ tự GSMaP Standard →
PDIR-Now → ERA5-Land. Dùng `as_of_time` sau khi mưa lịch sử đã khả dụng
trong Silver. `surface_runoff` vẫn lấy từ ERA5-Land ở cả hai chế độ.

```sql
SELECT basin_id, target_time, data_status, reason_codes, source_refs
FROM lakehouse.gold.basin_flood_assessment
WHERE run_mode = 'operational' AND assessment_type = 'CURRENT'
ORDER BY published_at DESC
LIMIT 20;
```

Chỉ bật `enable_operational_schedule` sau khi đã nghiệm thu chạy tay và có đủ
đầu vào live. Cảnh báo xem theo `PDIR_NOW_FALLBACK` hoặc `SATELLITE_RAIN_UNAVAILABLE`
và timestamps trong kết quả Gold. Nếu muốn tắt sử dụng PDIR‑Now ở Gold, đặt
`allow_pdir_now_fallback: false`. Để ngừng tải file mới, pause riêng
`pdir_now_ingest`.
