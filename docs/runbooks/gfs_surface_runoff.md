# GFS Surface Runoff

DAG [`gfs_surface_ingest`](../../airflow/dags/gfs_surface_ingest.py) nạp
`SSRUN` từ bộ surface-flux của NOAA GFS. Mỗi object đại diện một cycle và giữ
12 giờ dự báo. Trường `SSRUN` là dòng chảy bề mặt, tích lũy theo khoảng của
bản ghi, đơn vị `kg/m²`. [Danh mục biến NOAA](https://www.nco.ncep.noaa.gov/pmb/products/gfs/gfs.t00z.sfluxgrbf001.grib2.shtml)

## Chuẩn bị và chạy

Chạy `make lakehouse-aoi` nếu chưa có AOI L12 Sơn La và lưới tham chiếu Việt Nam.
Cần Airflow, Polaris, MinIO và Spark cho luồng đầy đủ. Đặt
`WEATHER_INCREMENTAL_ENABLED=true` trong `.env` và bật DAG
`silver_weather_incremental` để nhận sự kiện Bronze.

Lịch mặc định là **04:20, 10:20, 16:20 và 22:20 UTC**. Ở lượt catch-up đầu tiên
khi chưa có cursor, DAG chọn cycle mới nhất đã qua độ trễ cấu hình. Các lượt
sau đọc tiếp từ cursor. Khi thử bằng UI, chọn một cycle cụ thể và truyền conf.
`start` và `end` là biên của khoảng **giờ khởi tạo cycle** `[start,end)`, tại
00:00, 06:00, 12:00 hoặc 18:00 UTC.

~~~json
{
  "mode": "backfill",
  "start": "2026-12-13T18:00:00Z",
  "end": "2026-12-14T00:00:00Z",
  "object_limit": 1
}
~~~

Mở [cấu hình GFS](../../config/pipelines/weather/gfs_surface.yaml) để xem
lịch, mốc lịch sử, độ trễ và số giờ dự báo. Một lần chạy backfill chỉ xử lý
các cycle còn thiếu theo inventory hiện hành. Mốc đầu được cấu hình từ
cycle 12Z ngày 22/03/2021, khi NOAA đưa GFS v16 vào vận hành. Bản ghi SSRUN
đầu tiên của cycle đó đã được kiểm tra trên lưới N768 của pipeline.
[Thông báo triển khai NOAA](https://www.weather.gov/media/notification/pdf2/scn21-20gfs_v16.0_aac.pdf)

## Dữ liệu đi qua các bảng

| Bước | Xử lý và đầu ra |
| --- | --- |
| Fetch và Raw | Đọc index GRIB của từng lead, tải riêng dải byte SSRUN, kiểm tra cycle và lưới Gaussian N768. Giữ NetCDF đã cắt AOI trong MinIO, cả giá trị tích lũy và giờ bắt đầu tích lũy. Ghi checksum, index archive và lúc hệ thống nhận file vào Meta. |
| Bronze | Ghi một raster slice cho mỗi giờ hiệu lực vào `bronze.weather_raster_slice`. Giữ `model_run_time`, `window_start`, `window_end`, các ô gốc, revision và `forecast_accumulation`. |
| Silver | DAG incremental đọc manifest GFS, lấy hiệu với giờ trước khi cùng cycle, revision, lưới và gốc tích lũy. Khi NOAA đổi gốc tích lũy và bản ghi đã là một giờ, dùng giá trị của khoảng đó. Sai khác âm ngoài dung sai hoặc thiếu bản ghi trước giữ giá trị thiếu cho kiểm tra độ phủ. Kết quả `surface_runoff` là số mm trong từng giờ, với `value_kind=interval_sum` trong `silver.basin_weather_value`. |

Các cell Gaussian dùng biên vĩ độ giữa các tâm ô gốc. `silver.source_grid`
và `silver.grid_basin_weight` dùng các polygon này để tính độ phủ theo diện
tích L12. Raw có thể hết hạn sau 7 ngày theo chính sách transient khi Bronze
đã ghi đủ bằng chứng. Mốc NOAA cập nhật index chỉ dùng để đối chiếu. Các
file backfill ghi `available_at` theo lần thực sự nhận vào lakehouse.
Gold Operational v3 chọn cycle đủ bước theo từng cửa sổ. Bộ P95 Live còn
cần mẫu lịch sử và kiểm chứng. [Kiểm kê và quy trình hiệu chỉnh](../calibration/gfs-runoff-live.md)

## Backfill mẫu mùa mưa cho hiệu chỉnh live

[Bộ điều phối backfill](../../tools/calibration/backfill_rainy_seasons.py)
chạy GFS 2023–2024 và PDIR‑Now 2022–2024 theo mùa từ 01/06 đến trước 01/10,
giờ Việt Nam. GFS lấy thêm các cycle trước biên đầu mùa để có đủ lead cho
những giờ đầu. PDIR‑Now đọc thêm bảy ngày mưa trước mùa cho bước tính mưa dư.
GFS chia tối đa bốn cycle mỗi run và PDIR‑Now chia tối đa 24 giờ mỗi run.

Bật `gfs_surface_ingest`, `pdir_now_ingest` và
`silver_weather_incremental`, rồi chạy từ thư mục gốc trên máy có Airflow
và Trino cục bộ. Lệnh dùng thông tin đăng nhập Airflow trong `.env`.

```bash
mkdir -p dataset/qa/weather_calibration
flock -n dataset/qa/weather_calibration/rainy_backfill.lock \
  .venv/bin/python -u -m tools.calibration.backfill_rainy_seasons \
  | tee -a dataset/qa/weather_calibration/rainy_backfill.log
```

Nếu tiến trình điều phối dừng, chạy lại cùng lệnh để tiếp tục từ
`dataset/qa/weather_calibration/rainy_backfill.json`. Checkpoint ghi các
cửa sổ đã có trong Bronze, số cửa sổ đủ dòng theo phiên bản basin hiện
hành trong Silver và số giá trị khác null. Mở log để xem batch đang gửi
và checkpoint để xem các cửa sổ cần bù. Khi đĩa còn dưới 1,5 GiB, bộ điều
phối chờ trước khi gửi batch mới. Bronze và Silver lưu dữ liệu lịch sử cho
hiệu chỉnh. Object Raw vẫn theo chính sách lưu tạm của từng nguồn.

Thêm `--report-first` để ưu tiên đợt 26–27/07/2025 trước các batch mùa mưa.
Một run ingest cho mỗi nguồn bao phủ 10 cycle GFS và 216 giờ PDIR‑Now,
trong đó có bảy ngày mưa trước đợt. Planner lấy các object còn thiếu. Trong
run, Raw và Bronze vẫn chia batch và Silver xử lý lần lượt các manifest.
Bộ điều phối dùng cùng checkpoint. Sau khi đối chiếu toàn bộ đợt báo cáo,
nó ghi `report_complete` hoặc `report_incomplete` vào log rồi tiếp tục
mùa mưa. Nếu cần khởi động lại trong lúc nạp đợt này, giữ tham số
`--report-first` để tiếp tục ưu tiên.

## Kết quả kiểm tra với dữ liệu NOAA

Cycle 18Z ngày 13/12/2026 đã chạy từ Raw lên Silver qua sự kiện Bronze.
NetCDF trong Raw có 11.124 byte. Bronze ghi 12 slice, mỗi slice gồm 203 ô,
và xác nhận gốc tích lũy đổi ở lead 7. Silver ghi đủ 2.148 giá trị runoff
cho 179 basin trong 12 giờ hiệu lực, từ 19Z ngày 13/12 đến 06Z ngày 14/12.

Hai lần thử task Bronze bị hệ thống dừng và Airflow báo nghi thiếu bộ nhớ.
Lần chạy thành công xử lý slice trong 0,52 giây, commit Bronze trong 7,57
giây và ghi bằng chứng lifecycle trong 278,70 giây. Các số đo lấy từ một
lượt chạy trên stack cục bộ.

Đối chiếu dữ liệu Silver của cycle bằng truy vấn sau.

~~~sql
SELECT model_run_time, window_end, count(DISTINCT basin_id) AS basin_count,
       count_if(value IS NOT NULL) AS usable_rows, max(available_at) AS available_at
FROM lakehouse.silver.basin_weather_value
WHERE source_id = 'gfs_surface' AND variable = 'surface_runoff'
  AND model_run_time = from_iso8601_timestamp('2026-12-13T18:00:00Z')
GROUP BY 1, 2
ORDER BY 2;
~~~
