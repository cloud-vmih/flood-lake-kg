# Kế hoạch triển khai SCS-CN kết hợp độ ẩm đất và runoff tại Sơn La

**Mục tiêu** — tạo bốn cấu hình xếp hạng lưu vực theo đợt mưa, kiểm chứng trên các đợt có bằng chứng lũ và giải thích kết quả đến từng đầu vào.

**Kiến trúc** — nạp HYSOGs250m qua hai DAG static hiện có. Một DAG Silver xây CN theo basin. Một DAG Gold dùng CN và các chuỗi thời tiết Silver để tính bốn biến thể. Bộ đánh giá lịch sử đọc kết quả Gold và nhãn sự kiện đã xác minh. Dashboard đọc cấu hình đã được chọn và các quan hệ không gian hiện có.

**Công nghệ** — Airflow, Rasterio/Shapely cho raster phân loại, Spark/Sedona cho join và publish, MinIO/Polaris/Iceberg, Trino cho nghiệm thu.

**Phương án gốc** — [Kế hoạch SCS-CN, độ ẩm và runoff](../../Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx). Đối chiếu [schema hiện có](../../schema_contract/data.md).

## 1. Đầu vào đã kiểm tra ngày 02/12/2026

| Dữ liệu | Đã có trên lakehouse local | Việc còn thiếu để dùng |
| --- | --- | --- |
| Ranh L12 và lớp phủ | 179 basin trong `silver.dim_basin` và 4 tile ESA WorldCover 2021 trong inventory Bronze | Chốt một `basin_version` và mapping WorldCover → TR-55. Ghi WorldCover 2021 như giả định lớp phủ cố định trong replay lịch sử. |
| Nhóm đất thủy văn | SoilGrids đã ingest. Chưa thấy HYSOGs250m trong file local hoặc `meta.source_objects` | Thêm raster HYSOGs250m, kiểm tra coverage và xác minh code HSG từ metadata nguồn. |
| Mưa theo basin | GSMaP Standard có giá trị ở Silver từ 01/01/2020 đến mốc cuối 25/06/2022 UTC. Bronze có thêm giờ tới 16/12/2022 UTC | Dùng vùng giao dữ liệu làm pilot kỹ thuật. Bổ sung các cửa sổ quanh những đợt lũ được chọn để hiệu chỉnh và kiểm tra. |
| Độ ẩm và runoff lịch sử | Silver ERA5-Land có `soil_moisture` với `vertical_level=layer_1` và hai thành phần `surface_runoff`, `subsurface_runoff`. Mốc cuối thuộc tháng 07/2024. Bronze có ERA5 mới hơn | Đọc thử overlap theo basin/giờ, rồi tổng hợp các tháng cần thiết từ Bronze. Ghi rõ phiên bản thử nghiệm ERA5-Land. |
| Độ ẩm và runoff IFS | DAG `ifs_ingest` và cấu hình biến đã có. Chưa có object IFS trong catalog local | Chạy thử một cycle IFS hữu dụng cho Sơn La, kiểm tra payload, 0–7 cm, đơn vị runoff và provenance thời gian trước khi lấy nhiều cycle. |
| Hồ sơ lũ cấp basin | `silver.observed_flood_event` có 3 sự kiện hiện hành cùng thuộc đợt 26–27/07/2025 giờ Việt Nam. Cả 25 liên kết ở `event_basin` là `admin_reference` | Xác minh tọa độ hoặc footprint thật, bổ sung các đợt độc lập và kéo mưa đúng các đợt đó. Số liên kết xã–basin dùng để rà soát địa điểm. |
| Quan trắc và exposure | Có CSV mực nước/trạm local và các bảng Silver về công trình, đường, crossing và dân số | Ghép trạm, lưu vực và thời điểm phù hợp để đối chiếu bổ sung. Giữ số liệu quan trắc và dự báo ở các nguồn riêng. |

Dữ liệu trạm khảo sát nằm tại `dataset/raw/hydrometry/son_la/` trên máy local.
[Sơ đồ bảng Silver và Gold](../../schema_contract/data.md) · [Config IFS](../../../config/pipelines/weather/ifs.yaml)

**Điều kiện thực tế.** Hiện có thể smoke phần tính toán với GSMaP + ERA5-Land ở
các cửa sổ giao nhau. Việc kết luận mô hình cải thiện top 5 cần bộ nhãn basin có
nhiều đợt độc lập và chuỗi mưa trùng thời gian. Cấu hình IFS được kiểm tra riêng khi
đã có đủ cycle và bằng chứng thời điểm khả dụng. Pipeline IFS bắt đầu từ
01/01/2026 00 UTC, sau khoảng GSMaP Silver đã đối chiếu ở bảng trên.
Kiểm chứng với IFS cần bổ sung GSMaP cho các đợt được chọn từ năm 2026.

## 2. Quy ước tích hợp

### 2.1. CN tĩnh và cách chọn CN trước đợt

- Chồng WorldCover và HYSOGs250m theo diện tích giao với basin. Mỗi tổ hợp
  `(land_cover_class, hsg_class)` tra `CN_II` và điều kiện bề mặt từ bản mapping
  có version. CN nền là trung bình có trọng số diện tích hợp lệ. Lưu diện tích
  hợp lệ chia cho toàn basin, các mã chưa ánh xạ và provenance nguồn.
- Lưu các nhóm HSG kép gốc. Cấu hình pilot đề xuất coi `A/D`, `B/D`, `C/D` là
  D khi chưa có bằng chứng thoát nước và ghi rõ giả định này. Điều kiện rừng
  `Fair` hoặc `Good`, vùng nước và mặt phủ nhân tạo phải có quyết định trong
  mapping trước khi publish chính thức.
- Tra `CN_I` và `CN_III` từ Bảng 10–1 theo `CN_II` sau tổng hợp. Chính sách triển
  khai đề xuất nội suy tuyến tính giữa hai dòng cho CN có phần lẻ. Giá trị ngoài
  miền bảng cần cờ QA và quyết định xử lý có version. [HYSOGs250m](https://doi.org/10.3334/ORNLDAAC/1566) · [Bảng TR-55](https://www.hec.usace.army.mil/confluence/hmsdocs/hmstrm/cn-tables) · [NRCS Bảng 10–1](https://directives.nrcs.usda.gov/sites/default/files2/1712930608/7300.pdf#page=12)
- Lấy độ ẩm 0–7 cm gần nhất có `valid_time < event_start` và đã khả dụng khi mở
  đợt. Tính Q33/Q67 riêng theo `basin_version`, basin, mùa và product từ giai đoạn
  tham chiếu trước tập kiểm tra. Mỗi giờ chỉ dùng một giá trị theo chính sách
  revision/cycle khi tính phân vị. Dưới Q33 dùng ARC I, trên Q67 dùng ARC III,
  khoảng giữa kể cả biên dùng ARC II. Mỗi đợt giữ một CN. Khi thiếu, quá cũ hoặc
  bộ phân vị chưa đạt QA, dùng ARC II và lưu lý do fallback.
- Tham số đề xuất cho pilot gồm khoảng khô 6 hoặc 12 giờ, ngưỡng giờ mưa
  0,1 mm, tuổi tối đa của độ ẩm 6 giờ và ngưỡng coverage thời tiết 0,8 đang dùng
  ở Silver. Mở đợt tại slot đầu tiên đạt ngưỡng mưa, sau đủ slot khô liên tục.
  So các lựa chọn khoảng khô trên tập hiệu chỉnh. Ghi các khoảng
  tháng tạo mùa, các ngưỡng, số mẫu phân vị và phiên bản quy tắc trong parameter
  set trước khi mở tập kiểm tra.

### 2.2. Thời gian, đơn vị và tín hiệu 3 giờ

- Dùng UTC và cửa sổ nửa mở `[window_start, window_end)`. Pilot đánh giá
  tại giờ tròn, lấy ba khoảng 1 giờ rời nhau kết thúc ở `t`. Mưa GSMaP dùng
  lượng `mm` đã chuẩn hóa ở Silver. Chọn revision trên **cùng khoảng thực**,
  ưu tiên Standard. NOW cập nhật mỗi 30 phút chỉ tham gia khi khoảng tích lũy
  khớp slot đúng một giờ và chính sách nguồn cho phép. Mất một slot là thiếu
  tín hiệu của cửa sổ đó. Mưa 0 mm hợp lệ được tính là giờ khô.
- Giữ riêng `valid_time`, `model_run_time`, `provider_issued_at`, `retrieved_at`,
  `available_at` và `as_of_time`. Dùng `source_slice_id` để truy Bronze, object và
  manifest khi provenance còn lưu. Cho phép null các mốc nguồn chưa xác minh.
  `model_run_time` là thời điểm khởi tạo cycle. Với replay, mốc này và thời điểm
  thực sự khả dụng phải phù hợp cutoff. Các provider hiện gán `available_at`
  theo lần tải của hệ thống, nên backfill tải năm 2026 phục vụ **hồi cứu**.
  Chỉ dùng `replay_as_of` khi có bằng chứng availability tại thời điểm cũ.
  [GSMaP provider](../../../src/flashflood_data/pipelines/weather_ingest/providers/gsmap.py) ·
  [IFS provider](../../../src/flashflood_data/pipelines/weather_ingest/providers/ifs_openmeteo.py)
- Trong một đợt, tính `P_event_mm` và `E_cumulative_mm` theo CN cố định. Tính
  `E_delta_mm = E_cuối - E_đầu` cho từng slot rồi cộng các delta trong 3 giờ.
  Mỗi delta dùng trạng thái của đúng đợt. Khi đọc từ giữa đợt cần checkpoint
  hoặc đọc ngược đến khoảng khô đã xác minh. Khoảng thiếu mưa làm gián đoạn
  căn cứ xác định đợt và không được điền thành 0.
- IFS `runoff` ánh xạ sang ECMWF `ro`, là **runoff tổng** của giờ trước.
  Dùng ba slot hợp lệ từ một cycle đã khả dụng tại cutoff. Với cấu hình
  hồi cứu ERA5-Land, dùng `surface_runoff + subsurface_runoff` từ hai giá trị
  Silver đã quy về mm của cùng giờ. Nếu thử riêng surface runoff, tạo bộ
  tham số riêng. Lưu product, cycle, biến và revision cho R3h.
  [Mã ánh xạ Open-Meteo](https://github.com/open-meteo/open-meteo/blob/main/Sources/App/Ecmwf/EcmwfVariable.swift) ·
  [Định nghĩa ECMWF ro](https://confluence.ecmwf.int/pages/viewpage.action?pageId=371034720) ·
  [ERA5-Land](https://confluence.ecmwf.int/spaces/CKB/pages/140385202/ERA5-Land%2Bdata%2Bdocumentation)

```text
S_mm = 25400 / CN - 254
Ia_mm = 0.2 * S_mm
E_mm = 0                          nếu P_event_mm <= Ia_mm
E_mm = (P_event_mm - Ia_mm)^2 /
       (P_event_mm - Ia_mm + S_mm)    nếu P_event_mm > Ia_mm
```

Giữ E3h và R3h riêng. Mưa dư là ước tính độ sâu, dùng để xếp hạng. Khi thử kịch
bản thay đổi mưa, tính lại P và E. R được truy về cycle nguồn và hiển thị như giá
trị tham chiếu. [Phương pháp SCS-CN của HEC-HMS](https://www.hec.usace.army.mil/software/hec-hms/documentation/HEC-HMS_Technical_Reference_Manual-20231106.pdf#page=142)

### 2.3. Bốn cấu hình và quy tắc ưu tiên

| `variant_id` | Cách xếp hạng |
| --- | --- |
| `b0_rain_p99` | `P3h / P99` của mưa 3 giờ theo basin. P99 dùng các cửa sổ tham chiếu đủ dữ liệu và cùng chính sách chọn nguồn. P99 bằng 0 hoặc thiếu thì không có điểm. |
| `cn_fixed` | E3h từ `CN_II`. |
| `cn_moisture` | E3h từ CN đã chốt ở đầu đợt. |
| `cn_moisture_runoff` | Nhóm ưu tiên trước, rồi `max(E3h/Ecrit, R3h/Rcrit)` trong nhóm và `basin_id` tăng dần khi bằng điểm. |

Ecrit và Rcrit là ngưỡng dương có version. Hiệu chỉnh Rcrit riêng cho từng nguồn
runoff và Ecrit theo cấu hình được đánh giá. Biến thể kết hợp dùng các trạng thái:

| Đầu vào hợp lệ | Trạng thái |
| --- | --- |
| Cả hai vượt hoặc bằng ngưỡng | `PRIORITY_REVIEW` |
| Một tín hiệu đạt ngưỡng | `MONITOR`, kèm lý do tín hiệu nào đạt |
| Hai tín hiệu đều dưới ngưỡng | `NO_FLAG` |
| Chỉ có một tín hiệu | Dùng tỷ số của tín hiệu đó và gắn cờ thiếu. Nếu đạt ngưỡng thì `MONITOR`, nếu dưới ngưỡng thì `INCOMPLETE`. |
| Thiếu cả hai | `NO_DATA`, điểm và hạng null |

## 3. Hợp đồng đầu ra và thứ tự chạy

Xem [kế hoạch schema Gold SCS-CN](2026-12-02-gold-scs-cn-schema-contract.vi.md)
để chốt trường, business key và cách publish cho các bảng Gold.

```mermaid
flowchart LR
    H["HYSOGs250m + WorldCover"] --> CN["Silver basin_curve_number"]
    B["Silver dim_basin"] --> CN
    CN --> G["Gold basin_scs_cn_assessment"]
    W["Silver basin_weather_value"] --> G
    G --> E["Đánh giá 4 cấu hình"]
    L["Nhãn basin theo đợt đã xác minh"] --> E
    E --> S["Serving — cấu hình đã chọn"]
    X["Xã, facility, crossing và dân số"] --> S
```

| Đầu ra | Khóa và nội dung |
| --- | --- |
| `silver.basin_curve_number` | `(basin_id, basin_version, cn_build_version)`. CN I/II/III, `mapped_area_km2`, `coverage_fraction`, `composition_json` cho tổ hợp land cover/HSG, version bảng tra, snapshot nguồn, run và QA. |
| `gold.basin_scs_cn_assessment` | `assessment_id` hash theo basin/version, `variant_id`, `evaluation_mode`, `window_end`, `as_of_time`, parameter set và chữ ký input/revision. Lưu `rain_event_id`, `window_start`, `p3h_mm`, `p_event_mm`, `p99_3h_mm`, độ ẩm và lúc chọn, `cn_used`, ARC, `e3h_mm`, `r3h_mm`, ngưỡng, `priority_group`, `score`, `rank`, QA và lý do. `input_refs_json` lưu các business key đã chọn, cycle/revision và cutoff để truy lại từng slot. |
| `gold.model_evaluation` | Dùng contract đã thiết kế. Ghi `model_variant`, bộ tham số, version nhãn, khoảng đánh giá và `metrics_json` gồm top 5, thứ hạng, số đợt, khối lượng cờ và tỷ lệ loại mẫu. FAR/CSI chỉ điền khi có căn cứ nhãn âm. |
| Serving | View truy vấn kết quả mới nhất đã audit theo basin/version và cấu hình được chọn. Bản đồ lấy hình học từ `silver.dim_basin` và giải thích tín hiệu từ assessment. |

Đăng ký policy/parameter set và input/output snapshot bằng Meta. Dùng
`BuildSignature`, `SparkStaging`, `SparkTablePublisher`, `SparkAudit` và
Quarantine hiện có. Một run build theo input đã pin. Nếu cùng chữ ký và đủ
bằng chứng đầu ra thì skip. Nếu commit dở, dùng manifest để hoàn thành lại đúng
bộ đầu ra. Pilot chỉ lưu kết quả cho cửa sổ thử nghiệm đã mở trong config,
nhằm giới hạn việc lặp chuỗi bốn biến thể lên toàn lịch sử.

Giai đoạn này đọc `silver.basin_weather_value` và ghi lựa chọn đầu vào trong
staging/provenance. `gold.basin_forcing` vẫn là contract dùng chung cho routing.
Selector nguồn có thể dùng lại khi triển khai forcing, nên pilot chạy độc lập với
`hydro_state` và các tham số `Tc`, `Kb`. [Shared Spark](../../../src/flashflood_data/shared/spark/README.md) · [Schema Gold](../../schema_contract/data.md)

## 4. Kế hoạch từng task và file

### Task 1 — Đưa HYSOGs250m vào Raw/Bronze

Thêm source `hysogs250m` vào `static_source_landing`. Task
`hysogs250m.publish_source` dùng bản source đã xác thực ở local nếu có. Khi
cache trống, adapter tải gói chính thức của ORNL DAAC bằng NASA Earthdata Login.
Tải và giải nén ở staging hoặc cache local, đọc raster theo window rồi cắt theo
`environmental_aoi` trên lưới native. MinIO Raw giữ GeoTIFF đã cắt và manifest
ghi DOI, URI, checksum nguồn, checksum payload và phiên bản AOI. Sau Landing,
`static_source_to_bronze` đăng ký raster trong `bronze.raster_coverage`.
[Catalog ORNL DAAC](https://daac.ornl.gov/cgi-bin/dsviewer.pl?ds_id=1566) · [Gói ZIP chính thức](https://catalog.data.gov/dataset/global-hydrologic-soil-groups-hysogs250m-for-curve-number-based-runoff-modeling) · [Xác thực Earthdata](https://urs.earthdata.nasa.gov/documentation/for_users/data_access)

| File | Trách nhiệm |
| --- | --- |
| `config/sources/hysogs250m.yaml` | Đăng ký `source_id=hysogs250m`, DOI `10.3334/ORNLDAAC/1566`, archive `Global_Hydrologic_Soil_Group_1566.zip` ở ORNL DAAC, cache local, metadata mã đất và giới hạn dung lượng. |
| `src/flashflood_data/pipelines/static_landing/adapters/hysogs.py` | Phân giải file local trước, dùng `fetch_raw` và `HttpFetcher` cho nhánh Earthdata khi thiếu file. Kiểm tra đúng member GeoTIFF, CRS/Nodata/mã đất và tạo crop native theo AOI bằng window raster. |
| `src/flashflood_data/pipelines/static_landing/acquisition.py` | Kiểm tra `environmental_aoi` trước khi tải. Trong `prepare_source_objects`, tạo `PreparedObject` từ crop để bước publish chỉ đưa GeoTIFF theo AOI vào Raw. |
| `.env.example`, `compose.yaml`, `src/flashflood_data/core/config.py` | Đưa biến `FLASHFLOOD_EARTHDATA_TOKEN` từ môi trường vào Airflow dưới kiểu secret. Adapter chỉ cần token khi tải từ xa và giữ credential ngoài manifest và log. |
| `src/flashflood_data/pipelines/static_landing/adapters/registry.py`, `config/pipelines/static_landing.yaml`, `src/flashflood_data/pipelines/static_landing/airflow.py` | Đăng ký adapter và source order để DAG Landing hiện có nhận được nguồn. |
| `src/flashflood_data/cli/app.py` | Đồng bộ `STATIC_LANDING_SOURCE_IDS` để lệnh `land-static --source hysogs250m` nhận source mới. |
| `config/pipelines/static_bronze.yaml`, `src/flashflood_data/pipelines/static_bronze/pipeline.py`, `src/flashflood_data/pipelines/static_bronze/parsers.py` | Nối GeoTIFF HYSOGs vào `bronze.raster_coverage` với `property=hydrologic_soil_group`. Tận dụng parser header hiện có. |
| `config/shared/metadata.yaml` | Đăng ký source và output dataset ngay khi các bảng được thêm ở từng task. |

- [ ] Thêm `tests/unit/pipelines/static_landing/test_hysogs.py` cho cả nhánh cache và nhánh tải. Kiểm tra token thiếu/hết hạn, phản hồi HTML đăng nhập bị từ chối và crop giữ kiểu integer, lưới, Nodata và mã đất kép.
- [ ] Chạy thử Landing với cache nguồn trống và Earthdata hợp lệ. Kiểm tra nhận ZIP, xác minh raster và publish file đã cắt. Chạy Bronze riêng source `hysogs250m` rồi đối chiếu coverage, checksum/URI và rerun cùng AOI/release để xác nhận reuse/skip.

Lệnh nghiệm thu ở máy dev sau khi cấu hình Earthdata hoặc cache nguồn.
Đặt gói ORNL chính thức tại
`dataset/raw/_cache/hysogs250m/1/Global_Hydrologic_Soil_Group_1566.zip`
để dùng cache đã xác thực. Khi tải trực tiếp, khai báo
`FLASHFLOOD_EARTHDATA_TOKEN` trong `.env` rồi chạy `make lakehouse-up` để
Airflow nhận biến môi trường. AOI môi trường được tạo bằng `make lakehouse-aoi`.

```bash
docker compose exec -T airflow-scheduler flashflood-data land-static \
  --root /opt/flashflood --source hysogs250m
docker compose exec -T airflow-scheduler flashflood-data bronze backfill \
  --source-id hysogs250m
```

### Task 2 — Xây dựng Silver Curve Number

| File | Trách nhiệm |
| --- | --- |
| `config/pipelines/silver/basin_curve_number.yaml` và `config/pipelines/silver/curve_number_lookup.yaml` | Chốt phạm vi, coverage, mapping WorldCover → dòng TR-55, CN II theo A/B/C/D, bảng ARC I/III và phiên bản nguồn. |
| `src/flashflood_data/pipelines/silver_curve_number/overlay.py` | Đọc raster theo block và tính diện tích giao trong CRS bảo toàn diện tích. Giữ gốc lưới của cả hai raster. Chia ô WorldCover bị ranh ô HSG cắt qua rồi giao từng phần với polygon basin. |
| `src/flashflood_data/pipelines/silver_curve_number/curve_number.py` | `composite_cn(composition, lookup)` trả CN I/II/III và coverage. Ô thiếu mã được tính vào diện tích thiếu. |
| `src/flashflood_data/pipelines/silver_curve_number/runtime.py`, `spark_job.py`, `airflow.py` trong cùng package và `airflow/dags/silver_basin_curve_number.py` | Pin basin và raster/Meta, chạy overlay theo batch, stage Parquet, kiểm DQ bằng Spark và publish Iceberg. DAG có task plan và execute. |
| `src/flashflood_data/storage/iceberg_schemas.py`, `config/quality/silver_curve_number.yaml`, `docs/schema_contract/data.md` | Định nghĩa schema vật lý, khóa, rule coverage/version và mô tả bảng. |

- [ ] Thêm `tests/unit/pipelines/silver_curve_number/test_composite.py`. Kiểm fixture 60% CN 55 và 40% CN 70 cho CN nền 61. Kiểm pixel cắt ranh, diện tích thiếu, mã HSG kép, version đổi và thứ tự `CN_I <= CN_II <= CN_III`.
- [ ] Smoke với 1–3 basin, đọc composition và coverage trên Trino. Chạy cả AOI sau khi mapping và coverage đạt yêu cầu.

DAG có hai task `plan_curve_number` và `publish_curve_number`. Task đầu chọn phiên
bản basin L12 và revision raster mới nhất đã vào Bronze. Task sau tải raster
theo các object đã chốt, tính thành phần theo basin vào Parquet, rồi yêu cầu Spark
kiểm tra và ghi Iceberg. Ngưỡng mặc định là 95%. Mã HSG kép dùng nhóm D theo giả
định đất chưa thoát nước. Các lựa chọn dòng TR-55 được ghi trong bảng tra có version.
WorldCover mã `80` dùng CN 100 cho phần mặt nước thường xuyên có HSG NoData.
Các phần này có `hsg_code: null` trong `composition_json`.

Bật Spark bằng `make spark-up`. Sau khi có `silver.dim_basin`, HYSOGs và
WorldCover trong Bronze, lấy 1–3 `basin_id` từ Trino rồi trigger thử:

```bash
docker compose exec -T airflow-scheduler airflow dags unpause silver_basin_curve_number
docker compose exec -T airflow-scheduler airflow dags trigger silver_basin_curve_number \
  --conf '{"basin_ids":["<basin-id-tu-dim_basin>"]}'
```

Đọc kết quả bằng query dưới đây. Nếu `dim_basin` còn nhiều phiên bản đang mở,
truyền thêm `"basin_version":"<version>"`. Bỏ `basin_ids` khi chạy toàn bộ phiên bản.

```sql
SELECT basin_id, basin_version, cn_i, cn_ii, cn_iii, coverage_fraction,
       quality_status, composition_json
FROM lakehouse.silver.basin_curve_number
WHERE build_scope = 'pilot';
```

### Task 3 — Chuẩn bị weather và bộ chọn đầu vào

| File | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/scs_cn_assessment.yaml` | Cấu hình slot 1 giờ, ngưỡng coverage, product, mùa, tuổi độ ẩm và chính sách nguồn. Tách `retrospective_era5_land`, `retrospective_ifs` và `replay_as_of` để phân biệt đánh giá hồi cứu với replay. |
| `src/flashflood_data/pipelines/gold_scs_cn/inputs.py` | `select_hourly_inputs(weather, config, as_of_time)` chọn mưa và runoff theo basin/version. `select_antecedent_moisture(series, event_start, start_as_of_time, config)` chọn độ ẩm từ chuỗi của một basin/product. Hai hàm trả giá trị, coverage, business key, lý do thiếu và provenance thời gian. |

- [ ] Lấy ít nhất một cửa sổ ngắn có ba tín hiệu trên dữ liệu GSMaP + ERA5-Land đang có. Đối chiếu `layer_1`, scale, mm, trùng slot, basin thiếu và cờ as-of.
- [ ] Chạy thử một cycle bằng `ifs_ingest` và đưa sample lên `silver_weather_aggregation`. Kiểm tra `0_to_7cm` từ biến provider, `runoff` mm theo giờ và cycle. Bật cấu hình IFS khi đã đo coverage và evidence thời gian.
- [ ] Thêm `tests/unit/pipelines/gold_scs_cn/test_inputs.py` cho NOW lệch 30 phút, bản ghi đến sau cutoff, thiếu một slot, ERA5 có một thành phần null và IFS có các slot từ hai cycle. Mỗi trường hợp phải cho lựa chọn hoặc mã thiếu xác định.

### Task 4 — Tính chuỗi theo đợt và xếp hạng

| File | Trách nhiệm |
| --- | --- |
| `src/flashflood_data/pipelines/gold_scs_cn/episodes.py` | `assign_rain_events(hourly, config)` duy trì chuỗi giờ khô, đầu đợt và khóa trạng thái từng basin. Khôi phục từ checkpoint hợp lệ khi chạy qua biên batch. |
| `src/flashflood_data/pipelines/gold_scs_cn/scoring.py` | `cumulative_excess(p_mm, cn)` trả độ sâu mưa dư. `score_window(slots, event_state, parameter_set)` trả bốn kết quả cho một basin/giờ. `rank_assessments(rows)` gán hạng giữa các basin trong cùng variant, giờ, cutoff và bộ tham số. |
| `src/flashflood_data/pipelines/gold_scs_cn/calibration.py` | `fit_reference(weather, reference_period, source_policy)` tính P99, Q33/Q67. `fit_thresholds(scores, calibration_labels, search_policy)` chọn ngưỡng trên tập hiệu chỉnh và viết manifest gồm tham số, period và số mẫu. |

- [ ] Thêm `tests/unit/pipelines/gold_scs_cn/test_scoring.py`. Kiểm CN 61, P 80 mm cho E xấp xỉ 10,76 mm. Kiểm E bằng 0 ở dưới Ia, tổng delta bằng mưa dư cuối đợt và rolling đúng khi giao biên đợt hoặc biên tháng.
- [ ] Test CN không đổi dù độ ẩm tăng giữa đợt. Độ ẩm quá cũ kích hoạt ARC II. Trường hợp cả hai tín hiệu thiếu trả `NO_DATA`. Hai basin trùng điểm phải có thứ hạng ổn định.
- [ ] Chạy fixture một đợt mưa có bốn biến thể. Mỗi biến thể cần nhìn được input đã chọn, kết quả và lý do phân nhóm.

### Task 5 — Publish Gold và kiểm tra rerun

| File | Trách nhiệm |
| --- | --- |
| `src/flashflood_data/pipelines/gold_scs_cn/runtime.py`, `spark_job.py` và `airflow.py` | Pin CN, Weather, phiên bản basin và manifest tham số. Chạy các hàm chọn slot và xếp hạng trong Spark. Stage, DQ, MERGE và audit theo run. |
| `airflow/dags/gold_scs_cn_assessment.py` | Entrypoint cho DAG manual. Chỉ nhận phạm vi UTC và bộ tham số có version. |
| `src/flashflood_data/storage/iceberg_schemas.py`, `config/quality/gold_scs_cn.yaml`, `docs/schema_contract/data.md` | Đăng ký bảng, khóa, kiểu, rule slot chồng lấn, coverage, revision, provenance và phạm vi giá trị. |

- [ ] Dùng staging, snapshot, run audit và writer pool Spark đang có. Slot bị chồng lấn sau khi chọn hoặc lỗi provenance cần chặn công bố. Tín hiệu thiếu hợp lệ về contract được ghi kèm cờ.
- [ ] Thêm `tests/integration/gold/test_scs_cn_publish.py`. Smoke một cửa sổ, kiểm đúng bốn biến thể và lineage trên Iceberg. Rerun cùng chữ ký giữ nguyên count và snapshot. Thử phục hồi lần chạy dừng giữa publish và audit.

### Task 6 — Hiệu chỉnh và kiểm chứng lịch sử

| File | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/scs_cn_experiments.yaml` | Danh mục `storm_episode_id`, thời gian, split, basin universe, giờ đánh giá và phiếu nhãn xác minh có version. |
| `src/flashflood_data/pipelines/gold_scs_cn/evaluation.py` | Ghép assessment với nhãn basin và đợt theo thời gian. Tạo tập so sánh chung cho cả bốn biến thể. Tính số đợt, top 5/recall, thứ hạng, số cặp basin–đợt bị gắn cờ, tỷ lệ thiếu và thời gian cảnh báo khi đủ căn cứ. |
| `tools/smoke/scs_cn_historical_review.py` | Chạy experiment theo manifest đã khóa, xuất report mẫu số và các case bị loại để duyệt trước khi ghi `gold.model_evaluation`. |

- [ ] Dùng lại `silver.observed_flood_event`, `event_evidence` và `event_basin` để tra bằng chứng. Xác minh vị trí từng nhãn dương bằng điểm hoặc footprint và ghép cùng phiên bản basin. Quan hệ xã còn mơ hồ giữ ngoài tập nhãn cấp basin.
- [ ] Đưa toàn bộ basin và mọi giờ của cùng đợt vào một split. Tham chiếu phân vị và tập hiệu chỉnh phải xảy ra trước holdout. Sau khi khóa luật tách đợt, ngưỡng, mapping, source và giờ chấm thì mới chạy holdout.
- [ ] Báo độ phủ theo nguồn, basin và đợt. Chỉ so trên cửa sổ đủ dữ liệu cho bốn cấu hình, gồm độ ẩm thực sự hợp lệ cho biến thể theo độ ẩm. Báo riêng cờ vận hành khi thiếu dữ liệu.
- [ ] Với đợt chưa có báo cáo dùng nhãn `unconfirmed`. Nếu chỉ biết ngày thì tính phát hiện trong đợt. Nếu có giờ đáng tin, tính lead time từ lúc thực sự có thể công bố cờ. So số đo trạm ở đúng vị trí và giờ đo như bằng chứng bổ sung.
- [ ] Thêm `tests/unit/pipelines/gold_scs_cn/test_evaluation.py`. Dùng hai đợt fixture để bắt lỗi chia cùng đợt qua hai split, lệch basin version, đếm lặp cờ và nhầm `unconfirmed` thành nhãn âm.

### Task 7 — Đưa kết quả đã chọn lên Serving và dashboard

| File | Trách nhiệm |
| --- | --- |
| `tools/queries/scs_cn_serving.sql` | Truy vấn chỉ đọc chọn assessment đã audit theo basin/version, variant, cutoff và độ mới. Ghép geometry, công trình, xã và điểm crossing. |
| `tools/export_scs_cn_dashboard.py` và `apps/scs_cn_dashboard/index.html` | Export GeoJSON từ truy vấn đã kiểm tra và hiển thị bản đồ pilot. Popup truy được `assessment_id`, hai tín hiệu, lý do, thời gian và đối tượng cần rà soát. |
| `docs/runbooks/scs_cn_assessment.md` | Hướng dẫn chạy experiment, kiểm tra QA, chọn cấu hình, đọc bảng và phân biệt các trạng thái thiếu. |

- [ ] Dùng `facility_basin` cho công trình. Với crossing, đối chiếu điểm giao với
  polygon basin theo version, dùng `road_basin` để giới hạn ứng viên. Lưu quan hệ
  xã theo overlay và giữ nguồn bằng chứng khi đưa vào KG. Nếu KG chưa có runtime,
  truy vấn SQL hiện có đủ cho pilot dashboard.
- [ ] Bản đồ hiển thị thứ hạng, nhóm ưu tiên, mưa, độ ẩm đầu đợt, CN, E3h, R3h và
  thời điểm nguồn. Danh sách địa điểm dùng để rà soát. Phần kết luận về ngập, lưu
  lượng và đường có thể đi qua cần dữ liệu kiểm chứng riêng.

## 5. Thứ tự nghiệm thu

**Làm trước** — Task 1–2 tạo CN và thực hiện Task 3–4 trên một khoảng giao có
GSMaP + ERA5-Land. Các nhãn chất lượng thấp hiện có vẫn dùng để rà nguồn.

**Tiếp theo** — publish một run Gold và đối soát lineage. Song song bổ sung mưa
cho các đợt đã chọn, xác minh nhãn và chạy sample IFS.

**Trước khi chọn cấu hình hiển thị** — hoàn thành Task 6 với các đợt độc lập,
công bố mẫu số và giới hạn dữ liệu. Nếu tập kiểm tra vẫn thiếu nhãn hoặc replay
thiếu mốc availability, báo kết quả dưới dạng pilot hồi cứu.
