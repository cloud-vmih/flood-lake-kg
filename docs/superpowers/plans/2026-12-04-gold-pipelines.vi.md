# Kế hoạch triển khai các DAG tầng Gold

> Khi triển khai, thực hiện lần lượt theo từng phần và kiểm tra đầu ra trước khi nối DAG kế tiếp. Các ô đánh dấu dùng để theo dõi tiến độ.

**Mục tiêu** — Công bố kết quả SCS–CN theo lưu vực và cửa sổ thời gian, đánh giá
trên các đợt đã chọn, rồi tái sử dụng kết quả cho Historical Replay, định tuyến
và giám sát tăng cường.

**Kiến trúc** — Airflow chọn phạm vi và ghim snapshot. Spark xử lý các lát dữ
liệu Silver cần thiết, rồi ghi Iceberg và audit qua Meta. Mỗi bộ assessment
đã công bố được dùng chung cho xếp hạng, dashboard, Replay và các consumer.

**Công nghệ** — Airflow, Spark, Iceberg, Polaris, MinIO và Trino. Luồng
OpenWeather ở giai đoạn sau dùng Kafka và Spark Structured Streaming.

**Căn cứ** — [Data contract hiện tại](../../schema_contract/data.md#4-gold-và-serving--mô-hình-đánh-giá-sản-phẩm) ·
[Phương pháp SCS–CN đa cửa sổ](../../FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md) ·
[Dashboard và Historical Replay](../../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md) ·
[Adaptive Streaming](../../FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md)

## 1. Chốt DAG mới và thứ tự triển khai

| Thứ tự | DAG hoặc thành phần | Khi chạy | Đầu ra |
| --- | --- | --- | --- |
| 1 | **Mới** `gold_basin_flood_assessment` | Bắt đầu bằng trigger tay, khoảng hồi cứu ngắn, CN II và cửa sổ 3 giờ. Sau đó thêm CURRENT, IFS PROJECTED và incremental vào cùng DAG. | `gold.basin_flood_assessment`. Mỗi set có một cấu hình và một tập basin nhất quán. |
| 2 | **Mới** `gold_scs_cn_reference` | Trigger khi chốt hoặc chủ động thay kỳ hiệu chỉnh, nguồn hay tập tham chiếu. Có thể triển khai song song sau khi bộ chọn dữ liệu đầu vào ổn định. | `gold.basin_scs_cn_reference` cho P99 mưa, Q33/Q67 độ ẩm và ngưỡng E/R nếu đã hiệu chỉnh. |
| 3 | **Mới** `gold_model_evaluation` | Trigger theo đợt và split kiểm chứng đã khóa. | `gold.model_evaluation` và bằng chứng tập mẫu dùng để so sánh. |
| 4 | **Mới** `gold_flood_replay` | Trigger theo ID sự kiện, revision, timeline và kiểu replay. | `gold.flood_replay_run`, `gold.flood_replay_slot` và tham chiếu assessment set đã công bố. |
| 5 | **Bổ sung tích hợp** `gold_road_accessibility` | DAG đã có. Kiểm thử nối sự kiện từ Gold đánh giá lũ khi đầu ra primary sẵn sàng. | Ba bảng Road Gold hiện hành. Giữ khả năng mô phỏng đóng đường độc lập. |
| 6 | **Job streaming** và DAG đối soát ở giai đoạn sau | Khi đã có dữ liệu OpenWeather archive, controller và Silver forecast. Streaming job xử lý revision tới, Airflow chạy đối soát theo lịch. | `gold.basin_streaming_assessment` với nhãn dự phóng bổ sung và thời hạn hiệu lực. |

`gold.basin_assessment_summary` là view truy vấn theo `assessment_set_id`,
mặc định dùng kết quả 3 giờ. Dashboard đọc geometry, weather, dân số, đường
và công trình trực tiếp từ Silver. Tính phơi nhiễm theo yêu cầu bằng cách
ghép assessment set với mapping Silver. Chỉ mở pipeline cho
`gold.basin_exposure_snapshot` khi cần lưu ảnh chụp để audit hoặc đã đo
thấy cần tái sử dụng kết quả tổng hợp. Knowledge Graph đọc các snapshot
Silver/Gold đã công bố theo thiết kế serving riêng.

## 2. Nền tảng dùng chung

| File hiện có | Cách dùng |
| --- | --- |
| `src/flashflood_data/shared/spark/models.py`, `snapshots.py` | Dùng `PinnedSnapshot`, `BuildSignature` và lịch sử build để ghim nguồn, phục hồi và bỏ qua đầu vào đã xử lý. |
| `src/flashflood_data/shared/spark/parquet_staging.py`, `manifest.py` | Ghi dữ liệu trung gian theo signature, kiểm checksum và giữ receipt để task retry tiếp tục được. Airflow truyền URI và ID qua XCom. |
| `src/flashflood_data/shared/spark/publish.py`, `audit.py` | Publish Iceberg và ghi snapshot refs, lineage, DQ qua Meta. Kiểm tra receipt trước khi công bố. |
| `src/flashflood_data/shared/quality/`, `src/flashflood_data/shared/spark/quality.py` | Dùng framework DQ hiện có. Chặn batch khi sai hợp đồng, lưu riêng dòng nguồn hỏng và ghi nguyên nhân cho phần dữ liệu thiếu. |
| `src/flashflood_data/pipelines/silver_weather/incremental_airflow.py`, `incremental_runtime.py` | Dùng asset `weather_incremental_updated` đã có. Payload chứa `change_id`, nguồn/product, `silver_snapshot_id` và các `valid_times` thay đổi. |

- [ ] Bổ sung schema theo [data.md](../../schema_contract/data.md), seed
  `config/shared/metadata.yaml` và thêm `config/quality/gold_basin_flood_assessment.yaml`.
  Dùng package theo từng pipeline. Tạo file schema dùng chung ở
  `src/flashflood_data/shared/gold_assessment_tables.py` và đăng ký trong
  `src/flashflood_data/storage/iceberg_schemas.py` cùng lúc với pipeline
  sở hữu từng bảng.
- [ ] Dùng `compose.yaml` tạo pool `gold_writer` một slot trước khi bật
  nhiều DAG ghi Gold. Asset và trigger thủ công cùng đi qua kiểm tra
  receipt. Giữ giới hạn writer chung cho luồng có thao tác với bảng
  quarantine đang dùng chung.
- [ ] Trong `tests/contract/storage/test_gold_flood_assessment_schema.py`,
  kiểm DDL/schema và khóa logic. Trong
  `tests/contract/infra/test_gold_flood_assessment_dag.py`, dùng DagBag
  kiểm bước phát hiện file và thứ tự task. Kiểm từng DAG do DAG Processor
  đăng ký trước khi unpause.

Quy tắc công bố áp dụng chung.

- Chuẩn UTC và khoảng nửa mở `[start,end)`. Ghim một phiên bản basin
  và một phạm vi cho cả tập xếp hạng.
- Lập `assessment_set_id` theo context và dấu vết dữ liệu thực dùng **của
  toàn bộ tập basin**. Lập `assessment_id` theo set và basin/version.
  Run ID và giờ ghi nằm trong audit. Nếu một basin đổi, dựng lại set cùng
  target với toàn bộ basin và giữ set cũ.
- Bằng chứng input gồm nguồn, biến, interval, revision/cycle, độ phủ và mốc
  khả dụng có thể kiểm chứng. Với operational as-of, kiểm thêm mốc thu nhận
  và publish từ Meta. Khi thiếu bằng chứng để chứng minh cutoff, ghi thiếu
  dữ liệu hoặc dùng chế độ hồi cứu có nhãn.
- Ghi đủ output và audit trước khi phát asset. Nếu output đã commit mà
  audit hoặc gửi asset thất bại, phục hồi từ receipt theo cùng ID. Truy
  vấn phục vụ chỉ chọn set đã công bố kèm bằng chứng đầy đủ.
- Thiếu input hợp lệ giữ dòng basin với null, coverage và reason code.
  Giá trị 0 hợp lệ vẫn giữ. Fatal gồm sai grain, snapshot không khớp và
  xung đột nội dung cho cùng ID.

## 3. DAG `gold_basin_flood_assessment`

Đầu vào chính gồm `silver.dim_basin`, `silver.basin_weather_value` và
`silver.basin_curve_number`. Khi đã fit tham chiếu, đọc thêm một
`reference_set_id` đã khóa và cấu hình trong `meta.parameter_sets`.

`plan_assessment → stage_weather_windows → compute_assessment → publish_assessment`

| File tạo theo thứ tự đọc | Công việc và nơi gọi |
| --- | --- |
| `src/flashflood_data/pipelines/gold_basin_flood_assessment/models.py` | Định nghĩa request, interval chuẩn, khóa tập kết quả, cờ DQ và mốc thời gian. Các file còn lại cùng dùng các kiểu này. |
| `config/pipelines/gold/basin_flood_assessment.yaml`, `.../config.py` | Khai báo phương án nguồn, 1/3/6 giờ, 3 giờ chính, coverage, freshness, nguồn runoff và ngưỡng theo version. `config.py` cung cấp cấu hình cho planner và scorer. |
| `.../inputs.py` | Đọc snapshot theo time range, basin version, source/variable. Chọn một revision hợp lệ cho mỗi interval. `stage_weather_windows` gọi file này và ghi selector cùng provenance. Reference gọi lại phần đọc và chọn revision. |
| `.../storm.py` | Chia đợt, khóa CN/ARC, tính P và E tích lũy, xuất ΔE từng interval. Đối chiếu công thức với `tools/replay_demo/assessment.py`, rồi dùng một kernel nghiệp vụ chung cho Assessment và Replay. |
| `.../scoring.py` | Tổng hợp P/E/R từ cùng cửa sổ, gắn mức ưu tiên, xếp hạng trong set và giữ riêng trạng thái dữ liệu. Dùng chung khi tính dự phóng. |
| `.../worklist.py` | Chọn target từ yêu cầu hoặc sự kiện Silver. Tìm đoạn cần đọc lại khi revision chạm vào trạng thái đợt. Trả nhóm công việc theo scope, cấu hình và target. |
| `.../spark_job.py`, `.../runtime.py` | Spark chạy kernel trên dãy interval theo basin. Runtime ghim phiên bản, gọi Spark, kiểm receipt, ghi kết quả và audit. Replay gọi lại runtime hoặc dùng set đã có. |
| `.../airflow.py`, `airflow/dags/gold_basin_flood_assessment.py` | Nối bốn task. Trigger tay trước, rồi bổ sung asset Silver và reconcile phạm vi khi kiểm thử incremental đạt. |

Trong bảng trên, `...` là package
`src/flashflood_data/pipelines/gold_basin_flood_assessment/`.

- [x] **Lát đầu tiên** dùng một khoảng hồi cứu có coverage đã kiểm tra,
  GSMaP Standard nếu đủ điều kiện và ERA5-Land `surface_runoff` theo cấu
  hình lịch sử, CN II cố định. Đọc thêm đoạn chuẩn bị trước đầu timeline để
  tìm đầu đợt. Nếu chưa có ngưỡng đã khóa, công bố P/E/R, coverage và để
  mức ưu tiên, rank trống. Bài thử xác nhận P = 0 được giữ, một giờ thiếu
  không thành giờ khô và cùng đầu vào chạy lại không thêm dòng.
- [ ] **Bổ sung ARC, 1/3/6 giờ và đối chứng** đọc độ ẩm 0–7 cm hợp lệ trước
  khi mở đợt. Dùng CN II với cờ fallback khi không đủ điều kiện chọn ARC
  và CN II tồn tại. Tính ΔE một lần từ P tích lũy đầu đợt, cộng ΔE theo
  từng cửa sổ. Chỉ gắn mức theo ngưỡng E và R riêng, cùng cửa sổ và đúng
  cấu hình. Giá trị ngưỡng thử nghiệm mang label tương ứng. Bài thử
  kiểm ΔE không âm, tổng ΔE khớp E cuối đợt, cửa sổ cắt hai đợt,
  thiếu một tín hiệu, tie và ngưỡng chưa có.
- [ ] **Nối CURRENT và IFS PROJECTED**. CURRENT dùng chuỗi quan trắc vệ
  tinh đã chọn và runoff đủ điều kiện trên cùng cửa sổ. GSMaP NOW có thể
  phát hành mỗi 30 phút, nhưng giữ nguyên khoảng hiệu lực thực tế và
  tránh cộng các mốc 1 giờ chồng lấn. PROJECTED chọn IFS cycle theo
  as-of, sao trạng thái thực ở observation cutoff rồi nối forecast tới
  các mốc đủ dữ liệu. Dùng đúng `runoff` của IFS và một cycle cho cửa sổ
  theo policy. Nhánh dự phóng giữ trạng thái riêng. Kiểm late issue,
  overlap, gap, trộn cycle và bất biến trạng thái CURRENT.
- [ ] **Nối incremental sau khi chạy tay đạt**. Mỗi `change_id` dẫn đến một
  worklist có mốc nguồn thay đổi và các cửa sổ ảnh hưởng. Khi revision làm
  đổi đầu đợt, CN hoặc ΔE, đọc từ checkpoint trước điểm đổi đến nơi
  trạng thái hội tụ hoặc biên đợt kế đã xác nhận. Xếp lại toàn tập basin
  ở các target bị ảnh hưởng. Dùng manifest Silver và receipt Gold để dò
  việc còn thiếu khi Docker mở lại. Giữ backlog hồi cứu ra khỏi ưu tiên
  live. Đo thời gian từ commit Silver tới publish Gold theo nguồn và
  phân tách thời gian đọc, tính, ghi và audit.

Kernel dùng `S = 25400/CN − 254`, `Ia = 0.2 × S` theo cấu hình phương
pháp, `E(P) = 0` khi `P ≤ Ia`, và `E(P) = (P − Ia)²/(P − Ia + S)`
khi `P > Ia`. Mỗi interval trả `ΔE = E(P_cuối) − E(P_đầu)`. Với ngưỡng
đủ điều kiện, hai tín hiệu đạt ngưỡng cho `PRIORITY_REVIEW`, một tín hiệu
đạt cho `MONITOR`, các tín hiệu hợp lệ đều dưới ngưỡng cho `NOT_FLAGGED`.
Ghi `PARTIAL` khi còn một tín hiệu và `NO_DATA` khi thiếu cả hai. Xếp
hạng trong từng set theo mức ưu tiên, tỷ số giảm dần và `basin_id` tăng dần.

Giai đoạn đầu giữ trạng thái đợt và ΔE trong staging theo run. Trước lần
bật incremental theo checkpoint dài hạn, bổ sung producer sở hữu
`silver.basin_storm_state` và `silver.basin_excess_interval` theo contract
Silver. Tách bước đó thành DAG `silver_basin_storm_state` khi cần dùng
checkpoint qua nhiều lần chạy. Producer và Gold dùng chung kernel
`storm.py`; DAG Silver ghi checkpoint, DAG Gold đọc snapshot đã audit.

Test mục tiêu nằm ở `tests/unit/pipelines/gold_basin_flood_assessment/`
và smoke Spark/Iceberg tạm ở
`tests/integration/pipelines/test_gold_basin_flood_assessment.py`.

## 4. DAG `gold_scs_cn_reference`

`plan_reference → fit_reference → publish_reference`

| File tạo | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/scs_cn_reference.yaml` | Khai báo kỳ fit, vùng, mùa, sản phẩm mưa/ẩm, tiêu chí coverage và phiên bản tham chiếu. |
| `src/flashflood_data/pipelines/gold_scs_cn_reference/reference.py` | Dùng bộ chọn interval của Assessment, tính P99 mưa 3 giờ trên cửa sổ đủ dữ liệu và Q33/Q67 độ ẩm theo basin, mùa và product. Lưu cỡ mẫu dự kiến, hợp lệ và lý do thiếu. |
| `src/flashflood_data/pipelines/gold_scs_cn_reference/runtime.py` | Ghim tập đầu vào, chạy thống kê, ghi theo reference ID xác định và chốt snapshot. |
| `src/flashflood_data/pipelines/gold_scs_cn_reference/airflow.py`, `airflow/dags/gold_scs_cn_reference.py` | Trigger thủ công theo kỳ hiệu chỉnh, xuất `reference_set_id` cho cấu hình tính Gold. |

- [ ] Khóa kỳ fit bằng danh sách đợt calibration đã công bố trước test.
  Giữ ngưỡng E/R theo nguồn, window và loại đánh giá trong bộ tham số có
  version. Chỉ dùng ngưỡng đã chọn từ calibration hoặc được khai báo rõ
  là experimental. Tập holdout chỉ dùng đánh giá.
- [ ] Trong `tests/unit/pipelines/gold_scs_cn_reference/test_reference.py`,
  dùng hai product có phân phối khác nhau, một basin thiếu giờ và một
  basin P99 bằng 0. Kiểm Q33 ≤ Q67, cỡ mẫu đúng và mẫu ngoài kỳ fit không
  tham gia. Retry cùng cấu hình và snapshot trả cùng set.

## 5. DAG `gold_model_evaluation`

`plan_evaluation → evaluate_cohort → publish_evaluation`

| File tạo | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/model_evaluation.yaml` | Danh sách đợt, split, chính sách nhãn, mốc chấm, bộ tham số và biến thể. |
| `src/flashflood_data/pipelines/gold_model_evaluation/cohort.py` | Đọc `silver.observed_flood_event`, `silver.event_basin` và bằng chứng nguồn. Ghép basin và đợt đủ tin cậy, ghi tập chung so sánh và lý do loại. |
| `src/flashflood_data/pipelines/gold_model_evaluation/metrics.py` | So mưa 3h/P99, CN II, CN theo độ ẩm và CN theo ẩm + runoff. Tính top-k recall, rank, workload, coverage, fallback và lead time khi có giờ sự kiện đủ chính xác. |
| `src/flashflood_data/pipelines/gold_model_evaluation/runtime.py` | Chọn assessment set đã audit cho từng biến thể, pin nhãn và ghi bảng metric cùng cohort manifest. |
| `src/flashflood_data/pipelines/gold_model_evaluation/airflow.py`, `airflow/dags/gold_model_evaluation.py` | Chạy đánh giá theo experiment đã khóa. |

- [ ] Tách split theo cả đợt mưa. Đối chiếu cùng scope và tập basin–đợt ở
  các biến thể. Không ghi nhãn âm cho nơi chỉ thiếu hồ sơ. Báo tỷ lệ
  thiếu dữ liệu trên toàn phạm vi bên cạnh kết quả trên tập đủ tín hiệu.
- [ ] Trong `tests/unit/pipelines/gold_model_evaluation/test_cohort.py`,
  kiểm một basin chỉ gán qua tên xã, một event chỉ biết ngày, một tập
  thiếu nhãn âm và một đợt xuất hiện ở hai split. Chỉ tính lead time
  khi có thời gian quan trắc đủ chính xác. Không tính FAR/CSI khi
  thiếu mẫu số nhãn âm có căn cứ.

## 6. DAG `gold_flood_replay`

`plan_replay → resolve_assessment_sets → build_replay_slots → publish_replay`

| File tạo | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/flood_replay.yaml` | Cấu hình timeline, số phút mỗi slot, giới hạn batch và các lựa chọn dữ liệu hạ tầng. |
| `src/flashflood_data/pipelines/gold_flood_replay/planner.py` | Chọn revision sự kiện, warm-up, loại replay, snapshot hạ tầng, cấu hình assessment và danh sách slot. |
| `src/flashflood_data/pipelines/gold_flood_replay/slots.py` | Tìm set Gold đủ điều kiện theo từng slot. Ghi coverage và lý do ở slot thiếu. |
| `src/flashflood_data/pipelines/gold_flood_replay/runtime.py` | Khi thiếu set cần tính, gửi request có giới hạn thời gian tới Assessment. Dùng lại set phù hợp đã công bố. Task chờ Assessment để trống pool writer cho task con. Chốt `READY` sau khi kiểm tất cả tham chiếu bắt buộc. |
| `src/flashflood_data/pipelines/gold_flood_replay/airflow.py`, `airflow/dags/gold_flood_replay.py` | Trigger thủ công theo event và timeline. Giữ một run theo cấu hình và snapshot cố định. |

- [ ] Bắt đầu với một event hồi cứu có giờ hoặc khoảng thời gian đủ để chọn
  timeline. Chọn `operational_as_of` khi kho đã có đủ bằng chứng nguồn
  khả dụng và được publish ở từng slot. Ghi phiên bản hạ tầng đang dùng
  để phân biệt hạ tầng lịch sử và hạ tầng hiện có dùng khi hồi cứu.
- [ ] Trong `tests/unit/pipelines/gold_flood_replay/test_slots.py`, thử ba
  slot với một slot thiếu; tua lại phải trả cùng set. Kiểm snapshot mất
  hoặc không truy được thì chưa chuyển `READY`. Giữ ít nhất snapshot
  được ghim hoặc artifact tương đương cho phần phải tái lập. Không phát
  vật liệu hồi cứu vào luồng kích hoạt live.
- [ ] Dùng snapshot/API theo `replay_run_id` và `slot_index` để đọc bản đồ,
  phơi nhiễm và định tuyến. Người dùng di chuyển timeline qua các slot
  đã tính và không cần trigger Airflow khi bấm Play.

## 7. Nối DAG Road Gold đã có

- [ ] Dùng
  `src/flashflood_data/pipelines/gold_road_accessibility/airflow.py` và
  `runtime.py` đang có. Producer Assessment phát đúng asset
  `flood_assessment_updated`, URI
  `iceberg://flood_lakehouse/gold/flood_assessment_updated`. Audit dùng
  job name `gold_basin_flood_assessment` và build metadata có
  `assessment_set_id`. Event primary cho Road chứa
  `assessment_set_id`, `target_time` và snapshot Iceberg đã công bố.
  Chỉ phát set CURRENT 3 giờ thuộc luồng live cho đầu nối tự động ban đầu.
  Replay/retrospective chọn set qua request riêng.
- [ ] Trong
  `tests/integration/pipelines/test_gold_assessment_to_road.py`, mô phỏng
  một set 3 giờ đúng basin version và target. Kiểm Road ghi cùng set,
  báo unknown nếu thiếu tín hiệu và retry không tạo trùng kịch bản.
  Thử nhiều event liên tiếp để Road nhận đúng set đủ điều kiện.
- [ ] Giữ bước chạy thủ công từ [runbook Road](../../runbooks/road_routing_accessibility.md)
  để đối chứng một cạnh đóng và một tuyến vòng. API tiếp tục tính tuyến
  theo yêu cầu từ kịch bản đã ghim. `gold.evacuation_route` là schema
  dành cho tuyến cần lưu.

## 8. Gold cho adaptive streaming

- [ ] Khi `silver.basin_minutely_forecast` đã có revision, coverage và
  thời điểm nguồn, tạo
  `src/flashflood_data/pipelines/gold_streaming_assessment/refine.py` để
  sao trạng thái đợt, chọn interval forecast theo horizon và tính mưa
  dư bằng kernel chung. Giữ runoff IFS theo giờ và provenance nguồn phối
  hợp. Forecast hợp lệ được hiển thị theo expiry của chính nó.
- [ ] Tạo `src/flashflood_data/pipelines/gold_streaming_assessment/stream_job.py`
  để ghi `gold.basin_streaming_assessment` theo `base_assessment_id`,
  revision forecast, target và cấu hình. Chạy job theo microbatch, giữ
  revision đã ghi khi dữ liệu nền thay đổi và tạo revision rebase mới.
- [ ] Đặt lịch đối soát theo batch qua DAG
  `airflow/dags/gold_streaming_assessment_reconcile.py` khi luồng streaming
  đã chạy. Đối soát revision, checkpoint và expiry. Quyền phân bổ API nằm
  trong controller. Test revision trùng, hết hạn, rebase khi GSMaP mới
  tới và trạng thái primary giữ nguyên khi OpenWeather lỗi.

## 9. Mốc nghiệm thu đầu tiên

1. Đọc một khoảng Silver có đủ mưa/cửa sổ và một phiên bản CN đã publish.
2. Trigger `gold_basin_flood_assessment` hồi cứu với CN II và khung 3 giờ.
3. Kiểm tra bằng Trino thấy một `assessment_set_id` chứa đúng tập basin,
   có P/E/R, nguồn, coverage và lý do thiếu. Đối chiếu vài basin bằng bộ
   dữ liệu nhỏ có thể tính tay.
4. Chạy lại cùng đầu vào, kiểm số dòng và set ID giữ nguyên. Thử một cập
   nhật trong cửa sổ để kiểm revision mới và set cũ còn truy được.
5. Kiểm tra audit và pipeline consumer đọc đúng snapshot trước khi nối
   Reference, tiến tới Replay và bật lịch live.
