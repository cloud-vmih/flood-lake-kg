# Kế hoạch triển khai PDIR‑Now dự phòng cho GSMaP NOW

> Khi triển khai, dùng skill `executing-plans` để kiểm từng task trước khi nối sang tầng tiếp theo. Các ô bên dưới theo dõi tiến độ.

**Mục tiêu** — Khi thiếu mưa GSMaP NOW, FloodLakeKG có thể dùng mưa vệ tinh PDIR‑Now cho đúng cửa sổ một giờ của từng basin Sơn La và hiển thị nguồn thực sự đã dùng.

**Kiến trúc** — `pdir_now_ingest` tải theo lịch riêng, ghi Raw đã cắt AOI và công bố Bronze qua khung weather ingest. `silver_weather_incremental` xử lý các giờ đã thay đổi. Gold chọn nguồn khi đánh giá theo chế độ `operational`, dùng các snapshot Silver đã audit.

**Công nghệ** — Airflow, Python, HTTP, NumPy, MinIO, Iceberg, Spark/Sedona và Trino.

**Căn cứ** — Quyết định giữ DAG theo từng nguồn và chọn fallback khi đánh giá live. Kế hoạch này bổ sung cho [luồng weather live Raw → Silver](2026-12-02-weather-live-raw-to-silver.vi.md), [lộ trình Gold](2026-12-04-gold-pipelines.vi.md) và [schema contract](../../schema_contract/data.md).

**Kiểm thử trên máy phát triển** — Đã dùng tệp CHRS 09–10 UTC ngày 05/12/2026 để xác minh 1.440 ô dữ liệu hợp lệ và độ phủ hình học của cả 179 basin L12. Bộ kiểm Spark/Iceberg đã chạy với PDIR‑Now và GSMaP NOW cùng cửa sổ, gồm kiểm trọng số, nodata, revision và publish lại. Đã chạy riêng Spark cho hai mode Gold retrospective và operational. [Hướng dẫn chạy trên lakehouse local](../../runbooks/pdir_now_fallback.md)

## Quy ước dữ liệu và phạm vi

- Dùng `source_id=pdir_now`, `source_product=pdir_now_hourly`, `stream_id=hourly`, `variable=precipitation`, `vertical_level=surface`. Dùng `source_version=chrs-pdirnow-hourly-v1` làm phiên bản hợp đồng ingest của project. Khóa quản lý revision, grid và checksum theo contract weather hiện có.
- Tên file `pdirnow1hYYMMDDhh.bin.gz` dùng **giờ bắt đầu UTC**. Ví dụ `pdirnow1h26120509.bin.gz` tương ứng `[09:00,10:00)` UTC, tức 16h–17h Việt Nam. `valid_time=window_end`. Lưới có 3.000 hàng × 9.000 cột, ô 0,04°, hàng đầu từ 60°B, biên tây 0°. Binary theo thứ tự hàng, `int16` little-endian. Chuyển `-9999` thành null trước khi chia 100. Giá trị sau khi giải mã là `mm/h` trung bình trong một giờ, chuyển thành `mm` cho cửa sổ một giờ. [Đặc tả binary CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow_readme.txt)
- CHRS công bố độ trễ khoảng 15–60 phút. Đợt kiểm tra 05/12/2026 thấy tệp giờ 09 UTC trong danh mục công khai. Các mốc polling và cửa sổ quét dưới đây là cấu hình pilot để đo lại khi chạy thật. [Kho tải công khai CHRS](https://persiann.eng.uci.edu/CHRSdata/PDIRNow/PDIRNow1hourly/) · [Bài báo mô tả sản phẩm](https://escholarship.org/uc/item/99p339hb)
- Dùng `dataset/harmonized/aoi/hydrological_aoi.geoparquet` để cắt PDIR‑Now trước khi lưu Raw và parse Bronze, cùng phạm vi với GSMaP NOW. AOI gồm các basin HydroBASINS cấp 12 giao Sơn La và một hop thượng nguồn theo `config/study_area.yaml`. `dataset/harmonized/aoi/vietnam_hydrological_aoi.geoparquet` dùng để đăng ký lưới tham chiếu Việt Nam. Dùng retention Raw `transient_7d` giống luồng NOW, với điều kiện đã có bằng chứng Bronze. Giữ các bản ghi Bronze, Silver và lineage để kiểm tra lại đánh giá.
- Phiên bản đầu chỉ thêm mưa theo giờ và dự phòng cho **Gold CURRENT**. Backfill PDIR‑Now chạy tay theo khoảng thời gian cần đối chiếu. IFS vẫn hiển thị theo nhánh dự báo `PROJECTED` khi nhánh đó sẵn sàng. Hai mốc nghiệm thu độc lập là **có dữ liệu PDIR‑Now tới Silver** và **Gold tự chuyển nguồn đúng cửa sổ**.

## Bản đồ file

Các package Python dưới đây nằm trong `src/flashflood_data/pipelines/`.

| File | Thay đổi và nơi gọi |
| --- | --- |
| `weather_ingest/providers/pdir_now.py` **mới** | Tạo URL và tải binary qua HTTPS. `WeatherRuntime.provider()` tạo adapter này và gọi `fetch()`. |
| `config/pipelines/weather/pdir_now.yaml`, `airflow/dags/pdir_now_ingest.py` **mới** | Khai báo nguồn, lịch, AOI, retention. Entrypoint gọi `build_project_weather_dag()` để dùng lại các task Raw và Bronze. |
| `weather_ingest/models.py`, `runtime.py`, `airflow.py` | Chấp nhận provider mới, lập danh sách tệp cần lấy, phân biệt giờ chưa có tệp với lỗi tải và chuyển kết quả hợp lệ sang scope. |
| `weather_ingest/grids.py`, `subset.py`, `parsers.py`, `bronze.py` | Đăng ký lưới, cắt binary thành NPZ theo chỉ số ô, parse thành `weather_raster_slice` và chạy DQ/lineage. |
| `silver_weather/incremental.py`, `normalize.py` | Chấp nhận thay đổi Bronze từ PDIR‑Now và đưa mưa vào hợp đồng Silver. Dùng lại `weights.py`, `aggregate.py`, writer và audit hiện có. |
| `gold_basin_flood_assessment/models.py`, `config.py`, `inputs.py` | Thêm yêu cầu operational, policy PDIR‑Now và bộ chọn mưa theo basin, cửa sổ, as-of. Spark gọi bộ chọn trước phần tính SCS–CN. |
| `gold_basin_flood_assessment/{spark_job,runtime,scoring,publish,airflow}.py`, `config/pipelines/gold/basin_flood_assessment.yaml` | Truyền chế độ, kết quả chọn nguồn và cờ fallback qua các task hiện có. Sau khi nghiệm thu trigger tay, nhận sự kiện Silver và quét cửa sổ tới hạn theo lịch. |
| `docs/runbooks/pdir_now_fallback.md` **mới**, `README.md`, `docs/schema_contract/data.md` | Ghi cách chạy thử, truy vấn, bật fallback và đọc provenance. Runbook phục vụ người vận hành. Schema contract mô tả semantics dùng chung cho consumer. |

## Task 1 — Đưa PDIR‑Now từ CHRS tới Bronze

**Files kiểm thử** — `tests/unit/pipelines/weather_ingest/{test_providers,test_grids,test_subset,test_parsers,test_factory,test_airflow_factory,test_bronze}.py` và `tests/contract/infra/test_dynamic_weather_dags.py`.

- [ ] Viết test fixture cho hai giờ qua ngày UTC, file truncated, `-9999`, `0`, giá trị `1234`, và ba phản hồi `404`, `429`, `503`. Kiểm lưới `row=0,col=0` có tâm `(59.98, 0.02)` theo `(lat, lon)`, chiều hàng đi từ bắc xuống nam, `cell_index = row × 9000 + col`. Test dùng gzip giả lập và HTTP mock. Nghiệm thu thêm một tệp CHRS thật bằng mẫu kiểm thử giới hạn.
- [ ] Dùng `PdirNowProvider.fetch(planned, target_dir) -> FetchedWeatherObject`, theo `WeatherProvider` hiện có. Dựng URL bằng `planned.window.start` và tải vào staging theo `asset_id`. Ghi `retrieved_at` và thời điểm hệ thống lần đầu xác nhận tệp. Lưu `Last-Modified` và ETag làm bằng chứng phiên bản nếu có. `available_at` dùng thời điểm quan sát khả dụng đã ghi nhận, giữ lần thấy đầu tiên khi retry cùng revision. Một tệp tải bù hôm nay chỉ được dùng trong operational replay ở mốc as-of có bằng chứng nó đã khả dụng với hệ thống.

  ```python
  stamp = planned.window.start  # UTC, đã được WeatherWindow xác thực
  url = f"{base_url.rstrip('/')}/{stamp:%Y}/pdirnow1h{stamp:%y%m%d%H}.bin.gz"
  ```

- [ ] Đặt lịch pilot phút `20,50` mỗi giờ UTC. Dùng lịch `catchup` của builder, tránh sensor listing riêng của GSMaP NOW. Cấu hình `step_minutes=60`, `chunk_minutes=60`, `availability_lag_minutes=15` và quét 24 cửa sổ mới nhất kể từ `start_at=2026-12-01T00:00:00Z`. Cho phép backfill thủ công theo `start/end` từ mốc này. Chọn phần còn thiếu từ inventory theo nguồn, scope và cửa sổ trước khi map task tải. Bounded scan của PDIR‑Now vẫn thấy giờ mới nếu cursor bị giữ bởi một gap cũ. Giờ cũ rơi khỏi khoảng 24 giờ còn có thể lấy bù qua backfill thủ công. Cửa sổ đã publish chỉ cần truy vấn lại khi có yêu cầu kiểm revision hữu hạn theo ETag/Last-Modified.
- [ ] Định nghĩa `PdirNowNotPublished` cho HTTP 404 tại đúng URL kỳ cần lấy. Ghi `FetchAttemptRecord` và trả trạng thái `no_data` để các giờ còn lại tiếp tục. Giữ giờ đó trong phạm vi dò ở các run sau. Dùng cơ chế retry/backoff hiện có cho timeout, 429 và 5xx. Dùng một tệp cho mỗi fetch task ở pilot để lỗi truyền tải một giờ ít ảnh hưởng các giờ khác. Verify coverage và cursor phản ánh phần có bằng chứng thực tế. Chuẩn bị báo cáo gap khi một giờ thiếu quá thời hạn theo dõi.
- [ ] Thêm grid `pdir_now` 0,04° trước điều kiện chung đang kiểm 0,1° trong `grid_definition_for_provider()`. Đăng ký bằng `ensure_source_grid()` và `register_meta()`. Điền URI hướng dẫn sử dụng của CHRS trong config, lưu attribution theo tài liệu nguồn và kiểm điều khoản phân phối trước khi đưa dữ liệu lên môi trường công khai.
- [ ] Dùng `validate_aoi_bundle(..., allow_legacy=False)` trước ingest. Đối chiếu `local_basin_ids` từ manifest đã xác thực với các basin L12 của phiên bản `silver.dim_basin` dùng cho weather. Kiểm mọi basin mục tiêu có ít nhất một ô PDIR‑Now giao diện tích dương và các ô được giữ phủ đủ geometry của basin theo dung sai hình học hiện có. Báo danh sách `basin_id` và diện tích thiếu nếu có. So sánh tập `cell_index` trong lát Bronze với tập ô cần tải để bắt trường hợp thiếu ô ở biên. Khi kiểm thử, bỏ một ô biên khỏi fixture và xác nhận bước kiểm phát hiện phần hụt.
- [ ] Trong `subset.py`, xác thực kích thước giải nén `3_000 × 9_000 × 2 = 54_000_000` byte, chọn chỉ số ô từ `GridRegistration`, đổi sentinel sang `NaN` trong mảng float và dùng `_write_deterministic_npz()`. Parser chuyển `NaN` sang null khi tạo slice. Dùng `unit=mm`, `value_kind=interval_sum` ở Bronze. Chỉ hỗ trợ cửa sổ dài đúng một giờ. Checksum hoặc binary hỏng đi theo luồng DQ lỗi object hiện có. `0` giữ là một quan sát hợp lệ.

  ```python
  raw = np.frombuffer(decoded_bytes, dtype="<i2")
  selected = raw[cell_indices].astype("float32")
  values = np.where(selected == -9999, np.nan, selected / 100.0)
  # 12.34 mm/h × 1 giờ = 12.34 mm trong cửa sổ.
  ```

- [ ] Thêm `pdir_now` vào danh sách nguồn ở `WeatherBronzeService`. Kiểm một `object_id` có đủ chỉ số ô, snapshot ref và bằng chứng Bronze trước khi phát manifest. Chạy lại cùng tệp và AOI giữ nguyên object/slice. Khi phía CHRS đổi nội dung trong AOI, tạo revision theo checksum, giữ lineage của bản cũ.
- [ ] Chạy `.venv/bin/pytest -q tests/unit/pipelines/weather_ingest tests/contract/infra/test_dynamic_weather_dags.py`. Smoke test bằng 2–3 hồ sơ giờ của ngày 05/12 trước khi unpause DAG. Đối chiếu window, giá trị ô, số ô và audit qua Raw/Meta/Bronze.

## Task 2 — Dùng lại Silver weather incremental

**Files kiểm thử** — `tests/unit/pipelines/silver_weather/{test_normalize,test_incremental_scope}.py` và `tests/integration/silver/test_weather_incremental_scope.py`.

- [ ] Kiểm fixture `PDIR=12.34 mm` và `GSMaP NOW` hợp lệ cùng cửa sổ. Cả hai dòng Silver phải tồn tại với nguồn riêng. Fixture thứ hai chỉ thay revision của PDIR‑Now cho một giờ, kiểm rằng các giờ, nguồn và biến khác giữ kết quả cũ.
- [ ] Thêm `pdir_now` vào `_canonical()` ở `silver_weather/incremental.py`. Nhóm thay đổi được lập theo `source_id`, product, grid, phạm vi và các mốc thời gian hiện có. PDIR‑Now chỉ tạo công việc cho giờ đã đổi, không có phụ thuộc sai phân như ERA5.
- [ ] Thêm biểu thức lọc PDIR‑Now vào `supported` ở `normalize_weather_slices()`. Dùng nhánh giữ giá trị nguyên và giữ chính xác hai biên cửa sổ. `prefer_gsmap()` vẫn xử lý cặp nguồn GSMaP/ERA5 hiện tại. PDIR‑Now có bản ghi riêng để Gold quyết định theo từng basin.

  ```python
  pdir = (
      "c.source_id = 'pdir_now' AND c.source_product = 'pdir_now_hourly' "
      "AND c.variable = 'precipitation' AND c.unit = 'mm' "
      "AND c.value_kind = 'interval_sum' "
      "AND c.window_end = c.window_start + INTERVAL 1 HOUR"
  )
  ```

- [ ] Tái sử dụng trọng số giao diện tích `source_grid_version` × `basin_version`. Kiểm đợt đầu sinh trọng số PDIR‑Now, đợt sau dùng lại nếu grid và basin chưa đổi. Kiểm độ phủ geometry và độ phủ giá trị theo giờ riêng. Một basin có đủ ô theo AOI vẫn có thể thiếu mưa khi tệp mang nodata. Dùng quality policy coverage Silver hiện hành, lưu `valid_coverage_fraction` và loại các giá trị không đủ điều kiện ở Gold. Dùng receipt và event `weather_incremental_updated` có `change_id`, nguồn, product, snapshot Silver và `valid_times`.
- [ ] Chạy `.venv/bin/pytest -q tests/unit/pipelines/silver_weather tests/integration/silver/test_weather_incremental_scope.py`. Kiểm bằng Trino rằng Silver có đúng phạm vi basin/window đã chọn, provenance từ Bronze đầy đủ, checkpoint đã ghi và lặp lại event không tạo thêm dòng. Mốc này đủ để bắt đầu so sánh PDIR‑Now với GSMaP trên các đợt đã có dữ liệu chung.

## Task 3 — Chọn nguồn và công bố ở Gold live

Task này tự bổ sung lát đầu **CURRENT theo giờ** trong DAG `gold_basin_flood_assessment` hiện có, dựa trên lộ trình Gold. Công thức pilot giữ CN II và cửa sổ 3 giờ hiện hành. Các phần ARC, 1/6 giờ, định tuyến và mô hình dự phóng đầy đủ theo lộ trình Gold riêng.

**Files kiểm thử** — `tests/unit/pipelines/gold_basin_flood_assessment/{test_inputs,test_models,test_storm_scoring}.py`, `tests/integration/pipelines/test_gold_basin_flood_assessment.py` và `tests/contract/infra/test_gold_flood_assessment_dag.py`.

- [ ] Mở rộng `AssessmentRequest` với `run_mode=operational`, giữ trigger mặc định `retrospective`. Với lát live pilot, target nằm tại phút 00 UTC, cửa sổ 3 giờ dùng ba interval liên tiếp dài 1 giờ. Khoảng target vẫn dùng `[start,end)`. Ở chế độ operational, xác thực `as_of_time >= max(targets)` để đánh giá target 10:00 được lúc 10:30 dù biên đọc `end` là 11:00. Dashboard có thể refresh ở phút 30 và trình bày `target_time` của assessment đã công bố. Cửa sổ `[08:30,09:30)` của NOW được giữ ở Silver cho luồng hỗ trợ target phút 30 sau này. PDIR‑Now chỉ lấp đúng giờ tròn đã khớp hai biên.
- [ ] Tách lựa chọn operational trong `inputs.py` theo ý tưởng `select_operational_rainfall(frame, *, warmup_start, end, as_of_time, min_valid_coverage_fraction, allow_pdir_now_fallback)`. Ghim snapshot đã audit. Lọc `available_at <= as_of_time` và kiểm thời điểm snapshot đã công bố khi xét đúng dữ liệu hệ thống biết tại as-of. Mỗi basin/version và cặp biên chọn mưa NOW trước, rồi PDIR‑Now nếu đạt độ phủ và bật policy. Trong cùng nguồn chỉ xét revision khả dụng mới nhất. Hai nguồn cung cấp hai ứng viên cho cùng interval, giá trị chọn duy nhất đi vào SCS–CN.

  ```text
  [09:00,10:00), NOW = 10 mm đạt DQ, PDIR = 9 mm  → chọn NOW 10 mm
  [09:00,10:00), NOW thiếu hoặc dưới ngưỡng độ phủ → chọn PDIR 9 mm nếu đủ điều kiện
  [09:30,10:30), NOW thiếu                       → giữ gap của cửa sổ này
  [09:00,10:00), cả hai thiếu                     → mưa null, ghi lý do thiếu
  ```

- [ ] Dùng các field hiện có của `gold.basin_flood_assessment`. `source_refs` giữ nguồn/product, revision, window và availability của từng interval thực dùng. `reason_codes` có `PDIR_NOW_FALLBACK` khi đã chọn PDIR và `SATELLITE_RAIN_UNAVAILABLE` khi không có nguồn hợp lệ. `coverage_by_signal` phản ánh coverage thực tế. Chỉ tính đủ tổng 3 giờ khi có đủ interval. Gold ghi `PARTIAL`/`NO_DATA` theo các tín hiệu còn đủ điều kiện. PDIR‑Now chỉ bổ sung mưa. Dùng IFS cho chuỗi dự báo, duy trì nguồn và cycle riêng khi ghép phần projected. Với mưa dư lấy từ PDIR hoặc chuỗi trộn nguồn, chỉ gắn mức ưu tiên khi có ngưỡng đã hiệu chỉnh cho policy tương ứng. Pilot vẫn công bố P/E và provenance khi chưa đủ điều kiện xếp hạng.
- [ ] Sửa `runtime.py`, `spark_job.py`, `scoring.py`, `publish.py` để truyền `run_mode`, snapshot và policy vào các bước, đồng thời bỏ các chỗ gán cứng `retrospective` trên đường operational. Dùng key/set, lineage và audit hiện có. Rerun cùng input/as-of giữ nguyên kết quả. NOW đến muộn sau khi đã dùng PDIR thì chạy lại target và đoạn trạng thái SCS–CN chịu ảnh hưởng, công bố revision mới với nguồn đã chọn. Nếu một giờ đổi giữa đợt, đọc lại từ mốc warm-up trước giờ đó đến target bị ảnh hưởng, kiến trúc checkpoint dài hạn tiếp tục theo lộ trình Gold.
- [ ] Nghiệm thu mode operational bằng trigger tay. Sau đó nối asset `weather_incremental_updated` để xử lý cửa sổ thay đổi và lịch kiểm tra mỗi 30 phút cho trường hợp cả hai nguồn im lặng. Quét trong phạm vi live. Khi timer và asset cùng đến, đối chiếu receipt theo target, policy, trạng thái khả dụng và revision thực dùng trước khi chạy Spark. Một as-of mới có thể tạo revision khi trạng thái hoặc dữ liệu đổi. Ghi thông tin thiếu ở mốc cần theo dõi mà không chờ Airflow GSMaP báo failed.
- [ ] Chạy `.venv/bin/pytest -q tests/unit/pipelines/gold_basin_flood_assessment tests/integration/pipelines/test_gold_basin_flood_assessment.py tests/contract/infra/test_gold_flood_assessment_dag.py`. Kiểm lại cả mode hồi cứu. Smoke test một slot dùng NOW, một slot chuyển PDIR, một slot thiếu cả hai và một slot NOW về muộn. Mốc as-of trước khi PDIR/ NOW xuất hiện phải cho kết quả đúng với snapshot lúc đó.

## Task 4 — Thông báo, đối chiếu và mở lịch

- [ ] Đưa vào runbook cách đọc kết quả qua Trino. Người vận hành truy nguồn và lý do fallback từ Gold. Dashboard dùng dữ liệu đó để hiện `Đang dùng PDIR‑Now` kèm giờ kết thúc cửa sổ, hoặc `Thiếu mưa vệ tinh` và giữ phần IFS dưới nhãn `Dự báo`. Dùng cùng `assessment_set_id` cho bản đồ và chi tiết. Lỗi kỹ thuật của DAG tiếp tục hiện trong Airflow.
- [ ] Xác định hạn chờ NOW pilot là 15 phút sau cuối cửa sổ, cùng nhịp kiểm tra NOW hiện tại. Ở lần đánh giá sau hạn chờ, phản ánh đúng trạng thái từ dữ liệu Silver. Nếu PDIR cũng chưa có, hiển thị thiếu dữ liệu và độ mới theo lần công bố gần nhất. Airflow log một bản tóm tắt cho mỗi thay đổi trạng thái theo AOI và cửa sổ, có số basin dùng từng nguồn. Gửi qua kênh ngoài khi project đã cấu hình kênh nhận. Tránh một thông báo trên mỗi basin hoặc mỗi retry.
- [ ] Chạy đối chiếu trên một số trận Sơn La có GSMaP và PDIR cùng cửa sổ. Đo sai lệch tổng mưa 1/3/6 giờ, sai lệch thời điểm đỉnh, coverage theo basin và độ trễ từ lúc thấy tệp đến Silver/Gold. Dùng số đo trạm nếu có. Ghi kỳ dữ liệu dùng để chọn ngưỡng và chọn kỳ đối chứng riêng. Mưa thiếu giữ null, kể cả khi số đo PDIR ở giờ lân cận bằng 0.
- [ ] Trình tự rollout là rebuild Airflow và Spark theo lệnh repo, kiểm DAG import, chạy thử backfill 2–3 giờ, kiểm incremental, rồi bật `pdir_now_ingest` và `silver_weather_incremental` nếu đang pause. Bật policy `allow_pdir_now_fallback` của Gold sau khi xác nhận bảng Silver có dữ liệu và nghiệm thu Task 3. Khi cần tắt fallback, đổi policy Gold về `false`. Nếu cần dừng tải, pause riêng DAG PDIR.

Lệnh mẫu cho smoke test đầu tiên sau khi DAG đã được triển khai.

```bash
make lakehouse-build spark-build
make lakehouse-all-up
docker compose exec -T airflow-scheduler airflow dags list-import-errors
docker compose exec -T airflow-scheduler airflow dags trigger pdir_now_ingest \
  --conf '{"mode":"backfill","start":"2026-12-05T07:00:00Z","end":"2026-12-05T10:00:00Z","object_limit":3}'
```

```sql
SELECT basin_id, window_start, window_end, value, valid_coverage_fraction
FROM lakehouse.silver.basin_weather_value
WHERE source_id = 'pdir_now' AND variable = 'precipitation'
ORDER BY window_end DESC, basin_id
LIMIT 20;
```

Dùng truy vấn bên dưới để biết assessment đã chọn nguồn nào.

```sql
SELECT basin_id, target_time, source_refs, reason_codes, data_status
FROM lakehouse.gold.basin_flood_assessment
WHERE run_mode = 'operational' AND assessment_type = 'CURRENT'
ORDER BY published_at DESC
LIMIT 20;
```
