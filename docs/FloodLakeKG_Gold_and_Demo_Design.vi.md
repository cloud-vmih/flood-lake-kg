# Thiết kế Gold và phạm vi demo FloodLakeKG

Đề xuất cho 179 lưu vực HydroBASINS L12 trong vùng nghiên cứu Sơn La. Thiết kế dựa trên [phương pháp đánh giá đa cửa sổ](FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md), [luồng giám sát tăng cường](FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md) và [dashboard v2](FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md). Đối chiếu với [schema hiện tại](schema_contract/data.md) và catalog Trino local ngày 02/12/2026. Trino đã có Silver, chưa có namespace Gold.

## 1. Tầng Gold cho phương pháp mới

Gold lưu kết quả ra quyết định có cấu hình, phiên bản đầu vào và bằng chứng công bố. Mặc định dùng cửa sổ 3 giờ. Khi mở rộng, tính thêm 1 giờ và 6 giờ từ cùng chuỗi mưa dư. Cửa sổ 12 giờ và 24 giờ dùng cho bối cảnh. Giữ baseline mưa 3 giờ/P99 và các biến thể CN cố định, CN theo ẩm, CN theo ẩm + runoff trong thực nghiệm.

| Dataset | Một dòng đại diện cho | Nội dung và thời điểm triển khai |
| --- | --- | --- |
| `gold.basin_flood_assessment` | Basin/version × chế độ × loại đánh giá × as-of × target × window × cấu hình × revision | **Đầu tiên.** Mưa P, mưa dư E, runoff R, CN/ARC, ngưỡng, tỷ số, mức ưu tiên, rank, lý do, DQ, coverage và provenance. Dùng chung cho replay, CURRENT và PROJECTED. Hợp nhất đầu ra chính trong [pilot SCS–CN cũ](superpowers/plans/2026-12-02-gold-scs-cn-schema-contract.vi.md) vào contract này. |
| `gold.basin_scs_cn_reference` | Reference set × nhóm basin/mùa × nguồn/biến × cửa sổ × thống kê | Khi hiệu chỉnh. P99 mưa, Q33/Q67 độ ẩm, ngưỡng E/R nếu được ước lượng từ dữ liệu. Ghi kỳ tham chiếu, cỡ mẫu, đơn vị, phiên bản phương pháp và snapshot. Ngưỡng cố định có thể khai báo trong cấu hình và đăng ký qua `meta.parameter_sets`. |
| `gold.model_evaluation` | Evaluation run × tập mẫu chung × cấu hình × metric và chiều phân nhóm | Khi có tập hiệu chỉnh/test. Giữ top-k recall, rank, workload, coverage, CN fallback, số mẫu và lead time nếu nhãn có giờ phù hợp. |
| `gold.basin_assessment_summary` | Basin/version × loại/chế độ × as-of × target × cấu hình × chính sách | Ban đầu là view của cửa sổ 3 giờ trong assessment set đã publish. Khi triển khai `MAX_PRIORITY`, giữ window kích hoạt, các child assessment IDs và rank toàn scope. Chỉ materialize khi cần công bố summary bất biến hoặc đã đo thấy query chậm. |
| `gold.basin_streaming_assessment` | Basin/version × as-of × target × window × cấu hình × revision | Khi làm OpenWeather. Kế thừa contract kết quả, thêm base assessment, forecast revisions, phiên giám sát, nguồn phối hợp, coverage và expiry. Serving đọc lớp provisional riêng để giữ mức ưu tiên primary. |
| `gold.flood_replay_run`, `gold.flood_replay_slot` | Một replay run theo event revision và bộ đầu vào đã ghim. Một slot theo run và thứ tự slot. | Lưu metadata và assessment set refs. Tái sử dụng bảng khí tượng, hạ tầng và phơi nhiễm từ Silver. [Contract Replay](schema_contract/data.md#historical-replay--run-và-slot-đề-xuất) |

### Contract tối thiểu của assessment

| Nhóm | Thuộc tính |
| --- | --- |
| Định danh | `assessment_id`, `assessment_set_id`, `basin_id`, `basin_version`, `spatial_scope_id`, `rain_event_id`, `configuration_id`, `threshold_version`, `revision_id`, `supersedes_id` |
| Thời gian | `run_mode` (retrospective, operational, operational replay), `assessment_type` (CURRENT hoặc PROJECTED), `as_of_time`, `target_time`, `observation_cutoff`, `window_start`, `window_end`, `window_hours`, `forecast_lead_minutes`, `published_at` |
| Trạng thái đợt | CN nền, CN chọn, ARC, độ ẩm và mốc đo dùng trước đợt, `cn_fallback`, tham chiếu revision của storm state |
| Tín hiệu | `rainfall_mm`, `excess_rainfall_mm`, `runoff_mm`, ngưỡng và tỷ số riêng cho E/R, `ranking_ratio`, `priority_level`, `priority_rank`, `reason_codes` |
| Nguồn và chất lượng | Nguồn/product/biến/cycle/revision và coverage theo từng tín hiệu, `data_status`, `quality_status`, trạng thái hiệu chỉnh, `pipeline_run_id`, snapshot refs và lineage Meta |

- Mọi cửa sổ là `[start,end)` và `window_end = target_time`. Chọn mưa theo chuỗi interval liên tiếp không chồng lấn. GSMaP NOW có thể cập nhật mỗi 30 phút với interval mưa dài 1 giờ. Ghép theo các cửa sổ hợp lệ và giữ đúng đơn vị mm. Khi runoff theo giờ lệch biên, dùng mốc đã căn chỉnh hoặc trả thiếu coverage theo policy.
- Tính mưa dư lũy kế từ đầu đợt bằng CN giữ cố định. Mỗi interval lấy `ΔE = E(P cuối interval) − E(P đầu interval)`. Tổng hợp ΔE và runoff trên cùng cửa sổ. Khi mất dữ liệu, giữ null/coverage và reason code. Nếu có CN II hợp lệ nhưng thiếu độ ẩm, có thể dùng CN II với cờ fallback. Basin thiếu CN nền giữ thiếu E.
- ERA5-Land dùng `surface_runoff` cho thực nghiệm lịch sử đã chọn. `subsurface_runoff` là biến riêng. IFS Open-Meteo dùng biến Silver `runoff` theo contract riêng với nguồn/cycle rõ ràng. Hiệu chỉnh ngưỡng R theo biến, nguồn và chế độ. E và R được đánh giá riêng.
- Hai tín hiệu cùng đạt ngưỡng trong một cửa sổ cho `PRIORITY_REVIEW`. Một tín hiệu đạt cho `MONITOR` khi tín hiệu kia dưới ngưỡng hoặc thiếu. Các tín hiệu hợp lệ đều dưới ngưỡng cho `NOT_FLAGGED`, còn cả hai thiếu cho `NO_DATA`. Gắn `PARTIAL` khi chỉ có một tín hiệu. Giữ stale và chất lượng tách khỏi mức ưu tiên. Tỷ số vượt ngưỡng dùng để xếp hạng trong nhóm, không phải xác suất lũ. Ngưỡng trình diễn phải có nhãn `EXPERIMENTAL`.
- Xếp hạng trong cùng assessment set, scope, loại/chế độ, target, window và cấu hình. Tạo `assessment_id` từ khóa nghiệp vụ và dấu vết đầu vào xác định. Retry cùng đầu vào giữ cùng ID. Revision mới có thể công bố set mới và giữ lịch sử. Map, KPI và bảng hạng lấy cùng set đã publish thay vì ghép các dòng mới nhất của từng basin.
- Operational replay yêu cầu cả `available_at` lẫn bằng chứng hệ thống đã thu nhận và công bố trước `as_of_time`. Tra lineage Raw và Meta theo phiên bản được chọn. Khi thiếu lịch sử công bố đủ chi tiết, dùng retrospective và ghi rõ nguồn cuối kỳ/reanalysis. Tách chế độ này khỏi latest operational.
- PROJECTED clone trạng thái ở `observation_cutoff` rồi nối mưa IFS sau cutoff, ghi rõ phần gap ước tính nếu có. Giữ forecast run và thời điểm hợp lệ. OpenWeather sau này chỉ thay phần forecast phù hợp trong horizon, giữ IFS cho runoff, và hết hiệu lực theo expiry. Sự kiện cho controller chỉ phát sau khi assessment và evidence đã publish.

Đường chính là Silver → storm state → assessment. Các draft `basin_forcing`, `basin_dynamic_indicator`, `basin_edge_routing_parameter`, `hydro_state` và `hazard_assessment` trong contract cũ không phải dependency của phương pháp này. Topology vẫn phục vụ bản đồ, KG và truy vết. Khi làm impact, có thể đọc mapping Silver và assessment set để tính exposure theo yêu cầu. Khi làm định tuyến, API tính hai tuyến từ road graph Silver với cùng assessment set; chỉ lưu kết quả Gold nếu cần audit hoặc tái sử dụng kịch bản cụ thể.

## 2. Bổ sung dữ liệu từ Raw tới Silver

| Tầng | Tái sử dụng | Bổ sung khi cần |
| --- | --- | --- |
| Raw | Object GSMaP/ERA5-Land/IFS, HYSOGs, WorldCover và hồ sơ sự kiện. `meta.source_objects` giữ URI/checksum và provenance, `meta.ingest_attempts` giữ lần tải. | Khi pilot streaming, archive JSON OpenWeather theo điểm và revision, giữ poll/HTTP status và thời điểm thu nhận, lược bỏ secret. Thêm object số liệu trạm nếu được cung cấp và có thể kiểm chứng. |
| Bronze | `bronze.weather_raster_slice`, `bronze.raster_coverage` và nguồn sự kiện hiện có. Job 3 giờ đọc Silver trực tiếp. | `bronze.openweather_minutely_forecast` khi làm streaming. Khóa location × revision × valid interval. Lưu rate/đơn vị gốc, lead/issued/retrieved time, object ID và DQ. Tương tự, thêm bản parse dữ liệu trạm khi có nguồn thật. |
| Silver | `dim_basin`, `basin_curve_number`, `basin_weather_value` và các bảng bản đồ/sự kiện. Dùng chính `basin_curve_number` cho CN I/II/III. | `silver.basin_storm_state` (basin/version × đợt × mốc checkpoint × config × revision) và `silver.basin_excess_interval` (basin/version × đợt × interval × config × revision) khi cần phục hồi, sửa revision, nhiều cửa sổ và forecast rebase. Demo nhỏ có thể tính cả hai trong một job với đầu vào được pin và lưu trace bên cạnh assessment. |
| Silver cho streaming | Join cùng basin/version và cùng chuẩn khoảng thời gian. | `silver.basin_monitoring_point` (basin/version × location × sampling version) lưu điểm, weight và coverage. `silver.basin_minutely_forecast` (basin/version × forecast set × interval × mapping version) lưu lượng mưa ước lượng theo basin và các revision thành phần. Chỉ ghi basin mean khi coverage điểm đạt policy. |
| Meta và control state | `meta.parameter_sets`, `meta.pipeline_runs`, `meta.table_snapshot_ref`, `meta.lineage_edges`, DQ/quarantine chung. | Khi làm streaming, thêm audit session, API usage và quyết định phân bổ; quota reservation, lease, lịch poll và outbox nằm trong control DB có transaction. Chỉ pilot provider sau khi kiểm tra limit, reset, đơn vị và cập nhật forecast thực tế. |

Contract vật lý của `silver.basin_weather_value` đã có interval, cycle, revision, coverage và `available_at`. `issued_at`, `retrieved_at` và mốc publish đủ điều kiện cần tra về object, lineage và snapshot hoặc thu thêm ở bước publish nếu chưa có. Chỉ lấy revision đủ điều kiện cho mỗi interval. Với retrospective, dùng GSMaP Standard theo coverage và ERA5-Land cho độ ẩm `layer_1` (0–7 cm) và surface runoff. Đầu vào ERA5 precipitation chỉ được dùng theo policy fallback có provenance. Với operational, chọn riêng GSMaP NOW và IFS theo hợp đồng thời gian. Dữ liệu trạm tương lai cần giữ mực nước/lưu lượng, đơn vị, station ID và thời điểm đo riêng với runoff mô hình.

## 3. Dashboard đọc Silver trực tiếp

Backend FastAPI có thể đọc projection từ Trino và trả cùng API cho Silver hoặc Gold. Trong demo, cache GeoJSON theo `basin_version`, trả chỉ số động riêng theo `basin_id`. Chỉ thêm view nếu logic chọn snapshot hoặc phép join được dùng lại. Chỉ materialize nếu cần lưu nguyên kết quả công bố hoặc có số đo cho thấy truy vấn chưa đạt độ trễ mong muốn.

| Màn hình hoặc lớp bản đồ | Nguồn đọc | Xử lý ở backend |
| --- | --- | --- |
| Ranh giới, diện tích, thượng/hạ lưu | `silver.dim_basin`, `silver.basin_edge` | Chọn version đã publish, chuyển geometry thành GeoJSON, duyệt topology với giới hạn hop. |
| Địa hình, đất, lớp phủ, CN nền | `silver.basin_static_feature`, `silver.basin_curve_number` | Join theo basin/version, chọn build toàn vùng, giữ coverage, CN null và lý do. |
| Chart mưa, độ ẩm, runoff; bản đồ mưa | `silver.basin_weather_value` | Lọc biến/level/nguồn/cycle, interval, revision và coverage; tổng mưa hoặc runoff cho khoảng ngắn với chuỗi không chồng lấn. |
| Sông, đường, giao cắt, công trình | `silver.dim_river_reach`, `silver.river_basin`, `silver.dim_road_edge`, `silver.road_basin`, `silver.river_crossing`, `silver.dim_facility`, `silver.facility_basin` | Lọc bbox và scope, dùng mapping đúng phiên bản và khử đếm trùng. Tên bảng sông–basin vật lý là `river_basin`. |
| Dân số và phơi nhiễm tiềm năng | `silver.population_by_basin`, `silver.population_by_admin` và các mapping trên | Đọc dân số đã aggregate. Đếm đối tượng hoặc tổng chiều dài giao theo scope; join assessment Gold khi cần exposure theo kịch bản. |
| Sự kiện và bằng chứng | `silver.observed_flood_event`, `silver.event_basin`, `silver.event_evidence`, `silver.flood_event_mention`, `silver.source_document` | Dùng revision và confidence, trả link nguồn. Schema vật lý sự kiện dùng `start_time`/`end_time` và `time_precision`. |
| Mức ưu tiên, CN chọn theo đợt, tỷ số ngưỡng và rank | `gold.basin_flood_assessment` | Trả kết quả đã tính từ job, lấy cùng set cho map, KPI, bảng hạng. Dùng chuỗi trace để giải thích mưa dư. |
| Tình trạng nguồn/pipeline | Meta, quarantine | Endpoint tóm tắt hoặc dùng Airflow/Trino trong giai đoạn đầu. |

## 4. Thứ tự làm demo

1. **Làm bản đồ và panel Silver ngay.** Dựng `/basins/geometry`, `/basins/{id}`, `/basins/{id}/series` theo API v2. Màn hình đầu có polygon Sơn La, chọn basin, CN nền và chart mưa, độ ẩm hoặc runoff có đơn vị và nguồn. Dùng Trino qua FastAPI, MapLibre và chart, với một bộ lọc thời gian và một nguồn dữ liệu thống nhất. Có thể ghim snapshot hoặc export một lát cắt nhỏ bằng đúng DTO cho buổi báo cáo.
2. **Chọn dữ liệu replay nhỏ đã kiểm tra.** Kiểm kê Trino thấy 179 basin, CN bản `native-overlay-tr55-v3` có 178 CN II hợp lệ. Ngày **24/06/2022 UTC** có mưa GSMaP Standard, độ ẩm lớp 1 và surface runoff ERA5-Land trong Silver. Đây là ngày ứng viên cho demo dữ liệu, chưa xác minh có lũ hoặc chuỗi liên tục theo từng basin. Kiểm tra lượng mưa khác 0, cửa sổ 3 giờ, đủ khoảng ẩm trước đợt và đoạn khô khởi tạo trước khi chọn mốc minh họa. Có hồ sơ sự kiện cuối tháng 07/2025 với mốc dạng khoảng, nhưng vẫn phải xác minh coverage khí tượng và liên kết event–basin trước khi dùng làm case kiểm chứng.
3. **Chuẩn bị Replay cho một sự kiện thật.** Đọc khoảng warm-up trước đợt, tính SCS–CN tiến theo slot và publish một tập kết quả cửa sổ 3 giờ cho mỗi slot. Bắt đầu với CN II cố định, thêm ARC khi có độ ẩm đầu đợt và bộ phân vị có provenance. Ghim run/slot cho bản đồ, chart, phơi nhiễm và hai tuyến. Nếu chưa có ngưỡng, hiển thị E/R và coverage. Tuyến risk-aware cần bộ mức ưu tiên phù hợp, có thể dùng cấu hình thử nghiệm được gắn nhãn. Thử tua qua một slot thiếu và quay lại một slot đã xem. [Plan dashboard v2](FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md#46-historical-replay--chế-độ-phát-lại-trận-lũ)
4. **Mở rộng phương pháp và các luồng dữ liệu.** Persist storm state và ΔE, xử lý tính lại khi có revision nguồn, thêm 1h/6h, hiệu chỉnh trên các đợt tách riêng. Bổ sung CURRENT/IFS PROJECTED và operational as-of Replay khi đã xác minh freshness và archive. Dùng chung service impact/routing giữa hai mode.
5. **Cuối cùng nối adaptive streaming.** Pilot OpenWeather tại 1–2 basin, rồi thêm controller/quota, producer, Kafka, Spark Structured Streaming và lớp dự phóng có expiry. Với báo cáo sớm, biểu diễn luồng này bằng sơ đồ hoặc fixture có nhãn rõ.

Mốc đầu của demo là bản đồ thật và chart Silver. Demo Replay hoàn chỉnh khi chọn được một trận lũ, tua qua nhiều slot và thấy mưa, mức ưu tiên, phơi nhiễm và tuyến đường cùng đổi theo mốc. UI ghi rõ dữ liệu retrospective, năm hạ tầng và hạn chế. P0 đầy đủ của Web v2 còn gồm CURRENT/PROJECTED trong Live và truy vấn KG.
