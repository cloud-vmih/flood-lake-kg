# Dynamic weather ingest pipeline

Package dùng chung cho các DAG GSMaP NOW, GSMaP Standard, ERA5-Land, IFS/Open-Meteo và PDIR‑Now. Mỗi DAG lập kế hoạch window thiếu, fetch, scope theo AOI Sơn La, publish Raw/Meta, parse raster slice Bronze và ghi tiến độ nạp.

PDIR‑Now (`providers/pdir_now.py`) lấy mưa tích lũy giờ tròn từ CHRS. Lịch tự động kiểm 24 giờ gần nhất. `404` giữ cửa sổ ở trạng thái chưa có tệp. `subset.py` giải mã binary little-endian, cắt theo AOI thủy văn Sơn La và ghi NPZ. Bronze giữ `mm` và `interval_sum`. [Runbook vận hành](../../../../docs/runbooks/pdir_now_fallback.md)

## Thứ tự đọc

1. `config/pipelines/weather/<source>.yaml` — schedule, stream, variables, overlap và batch size.
2. `airflow.py` — task graph dùng chung và Airflow pool.
3. `runtime.py` — composition root và incremental inventory matching.
4. `planner.py`, `watermarks.py` — safe end, window thiếu và cursor.
5. `providers/` — request/fetch riêng GSMaP, ERA5-Land và IFS.
6. `subset.py`, `landing.py` — cắt AOI và publish Raw bất biến.
7. `grids.py` — đăng ký source grid.
8. `bronze.py`, `parsers.py`, `quality.py` — raster slice arrays, DQ partition và commit Bronze.
9. `lifecycle.py`, `fetch_audit.py` — retention Raw transient và attempt audit.
10. `models.py`, `config.py` — DTO và config contract.

## Entrypoint

Các file `airflow/dags/*_ingest.py` gọi `build_project_weather_dag()` với DAG ID và tên YAML. Provider code không nằm trong DAG wrapper.

## Input và output

- Input: API/FTP provider, AOI L12 và source grid.
- Output: scoped Raw object, `meta.source_objects`, `meta.object_lifecycle`, `silver.source_grid`,
  `bronze.weather_raster_slice`, `quarantine.rejected_objects`, `quarantine.rejected_rows` và Meta audit.
- Shared dependency: `shared.batching`, `shared.metadata`, `storage`.

Window đã có được reuse theo inventory; bounded overlap hỗ trợ late/revised data mà không quét lại toàn bộ lịch sử.

`landing_raw.check_source_grid` đọc phiên bản lưới và kiểm tra các ô cần cho AOI.
Nếu lưới đã đăng ký đủ, DAG chuyển thẳng kết quả tới `ensure_source_grid`.
Khi cần bổ sung ô hoặc phạm vi, `register_source_grid` lấy slot `source_grid_writer`
dùng chung với Silver Population. Silver Weather có thể tiếp tục tổng hợp song song.

Fatal object không retry như lỗi mạng. Slice reject không làm mất slice hợp lệ; object có slice
reject giữ Raw, còn object chỉ warning vẫn được cleanup theo retention sau bảy ngày.
