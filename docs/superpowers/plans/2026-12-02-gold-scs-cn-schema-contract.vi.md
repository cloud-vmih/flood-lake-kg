# Kế hoạch schema contract Gold cho SCS-CN, độ ẩm đất và runoff

**Mục tiêu** — lưu kết quả xếp hạng basin theo giờ và bốn biến thể, truy lại phiên bản CN, nguồn thời tiết, bộ tham số và bằng chứng đánh giá.

**Kiến trúc** — dùng ba bảng Iceberg cho thống kê tham chiếu, kết quả tính theo basin và đánh giá thực nghiệm. Airflow và Spark chốt snapshot đầu vào, tạm lưu các slot thời tiết đã chọn, rồi ghi bảng Gold và bằng chứng Meta theo run.

**Công nghệ** — Airflow, Spark, MinIO, Polaris, Iceberg và Trino.

**Căn cứ** — [Phương án SCS-CN, độ ẩm và runoff](../../Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx) · [Kế hoạch pipeline hiện có](2026-12-02-scs-cn-moisture-runoff.vi.md) · [Schema hiện có](../../schema_contract/data.md#4-gold-và-serving--mô-hình-đánh-giá-sản-phẩm).

## 1. Phạm vi contract

Catalog local kiểm tra ngày 02/12/2026 chưa có namespace `gold`. Bản CN `native-overlay-tr55-v3` đã có 179 basin trong phạm vi nghiên cứu. Có 178 basin có đủ ba giá trị CN và `4121027110` còn `warning` với độ phủ 94,59%. Gold chọn một `cn_build_version` cho toàn bộ lần tính và giữ basin thiếu CN trong tập dự kiến xếp hạng.

| Bảng hoặc thành phần | Vai trò trong phương án |
| --- | --- |
| `gold.basin_scs_cn_reference` | Thêm contract cho P99 mưa 3 giờ và Q33/Q67 độ ẩm theo basin. Dùng lại cùng thống kê đã khóa trong hiệu chỉnh và đánh giá. |
| `gold.basin_scs_cn_assessment` | Thêm bảng kết quả chính. Một dòng cho mỗi basin, giờ, biến thể và phiên bản đầu vào trong lần xếp hạng. |
| `gold.model_evaluation` | Cập nhật contract để đánh giá bốn biến thể trên các đợt và tập mẫu chung. |
| `meta.parameter_sets`, `meta.pipeline_runs`, `meta.table_snapshot_ref`, `meta.quality_results`, `meta.lineage_edges` | Dùng lại để quản lý tham số, snapshot, chất lượng và lineage. |
| `gold.basin_forcing`, `gold.basin_dynamic_indicator` | Giữ thiết kế cho các sản phẩm tái sử dụng. Pilot lưu slot đã chọn vào staging và tham chiếu các slot trong assessment. |
| `gold.basin_edge_routing_parameter`, `gold.hydro_state` | Giai đoạn routing dùng topology, `Tc`, `Kb` và lưu lượng mô hình. |
| `gold.basin_exposure_snapshot`, `gold.hazard_assessment`, `gold.road_disruption_scenario`, `gold.evacuation_route` | Giai đoạn đánh giá tác động và hỗ trợ sơ tán. Khi có quy tắc ghép, `hazard_assessment` có thể tham chiếu assessment SCS-CN cụ thể. |
| `serving.basin_scs_cn_latest` | View giai đoạn sau pilot để đọc kết quả mới nhất đã audit cho biến thể đã chọn, rồi ghép geometry và exposure Silver. |

Đầu ra của pilot là **độ sâu mưa dư, runoff tham chiếu và thứ hạng ưu tiên rà soát**. Chọn một nguồn runoff cho mỗi cấu hình và ghi version rõ ràng.

```mermaid
flowchart LR
    W["Silver basin_weather_value"] --> S["Chọn slot 1 giờ"]
    W --> REF["Gold basin_scs_cn_reference"]
    B["Silver dim_basin"] --> A["Gold basin_scs_cn_assessment"]
    C["Silver basin_curve_number"] --> A
    R["Meta parameter_sets"] --> REF
    R --> A
    S --> A
    REF --> A
    A --> E["Gold model_evaluation"]
    F["Bằng chứng flood event đã xác minh"] --> E
    A --> V["Serving view"]
    E --> V
```

## 2. Bảng tham chiếu theo basin

### `gold.basin_scs_cn_reference`

Một dòng cho một thống kê đã khóa, theo basin, nhóm thời gian và chính sách nguồn. `reference_id` là hash của `reference_set_id`, `reference_kind`, `basin_id`, `basin_version`, `season_id` và `reference_source_key`. `reference_set_id` cố định giai đoạn fit, tập snapshot, quy tắc chọn dữ liệu và version thuật toán phân vị.

| Thuộc tính | Kiểu | Ý nghĩa |
| --- | --- | --- |
| `reference_id` | string ! PK | ID bất biến của thống kê dùng để join. |
| `reference_set_id` | string ! | Tập tham chiếu đã khóa. |
| `basin_id`, `basin_version` | string ! FK | Cặp khóa từ `silver.dim_basin`. |
| `reference_kind` | string ! | `rain_3h_p99` hoặc `soil_moisture_0_7cm_q33_q67`. |
| `season_id` | string ! | Mã mùa theo tham số. Dùng `all_year` cho P99 toàn kỳ nếu đó là quy tắc đã chốt. |
| `reference_source_key`, `source_policy_id` | string ! | Chính sách mưa dùng để fit P99, hoặc product độ ẩm dùng để fit Q33/Q67. |
| `reference_start`, `reference_end` | timestamp ! | Kỳ fit UTC nửa mở. |
| `p99_3h_mm` | double ? | Chỉ điền cho loại P99. |
| `q33_m3m3`, `q67_m3m3` | double ? | Chỉ điền cho độ ẩm 0–7 cm và đúng product. |
| `expected_sample_count`, `valid_sample_count` | long ! | Mẫu số dự kiến và số giờ/cửa sổ hợp lệ sau chọn revision. |
| `parameter_set_id`, `pipeline_run_id` | string ! FK | Cấu hình fit và run chứa tham chiếu snapshot. |
| `quality_status`, `reason_codes_json` | string !, JSON string ! | Tín hiệu thiếu mẫu, P99 bằng 0 hoặc lý do thống kê chưa dùng được. |

P99 dùng các cửa sổ mưa 3 giờ đủ slot. Q33/Q67 dùng tối đa một mẫu mỗi giờ, cùng basin, mùa, product và depth. Số mẫu tối thiểu nằm trong `meta.parameter_sets`. P99 thiếu hoặc bằng 0 sẽ để điểm baseline null. Nếu thống kê độ ẩm thiếu hoặc mẫu quá cũ, biến thể độ ẩm có thể dùng ARC II và lưu mã lý do fallback.

## 3. Bảng kết quả đánh giá theo giờ

### `gold.basin_scs_cn_assessment`

Một dòng cho mỗi basin thuộc tập dự kiến, ở mỗi giờ, mỗi biến thể và mỗi lần chốt đầu vào. Duy trì một tập xếp hạng nhất quán khi dữ liệu về muộn làm thay đổi điểm của một vài basin.

- `assessment_context_id` hash từ `basin_version`, `basin_scope_hash`, `window_end`, `evaluation_mode`, `as_of_time`, `variant_id`, `source_policy_id`, `parameter_set_id` và `method_version`.
- `assessment_set_id` hash từ `assessment_context_id` và digest của đầu vào thực dùng cho **toàn bộ** tập basin tại giờ đó. Digest gồm lựa chọn dữ liệu hoặc lý do thiếu của mỗi basin, CN build, tham chiếu và trạng thái đợt đã dùng.
- `assessment_id` hash từ `assessment_set_id`, `basin_id` và `basin_version`. Chuẩn hóa UTC, thứ tự key và thứ tự phần tử trước khi hash. Một revision dùng chung cho các dòng cùng tập xếp hạng. Run ID, giờ ghi bảng và cách chia batch đứng ngoài khóa.

| Nhóm | Thuộc tính | Kiểu | Ý nghĩa |
| --- | --- | --- | --- |
| Định danh | `assessment_id` | string ! PK | ID bất biến của dòng. |
| Định danh | `assessment_context_id`, `assessment_set_id`, `basin_scope_hash` | string ! | Context nghiệp vụ, revision của tập xếp hạng và dấu vết tập basin. |
| Basin | `basin_id`, `basin_version` | string ! FK | Basin L12 đã chốt. |
| Cấu hình | `variant_id`, `evaluation_mode`, `source_policy_id`, `method_version` | string ! | Cấu hình tính và chính sách chọn nguồn. |
| Cấu hình | `parameter_set_id`, `pipeline_run_id` | string ! FK | Tham số bất biến và run Meta. |
| Cửa sổ | `window_start`, `window_end`, `as_of_time`, `generated_at` | timestamp ! | Cửa sổ 3 giờ, cutoff dữ liệu và mốc tạo kết quả riêng biệt. |
| Đợt mưa | `rain_event_id`, `rain_event_start`, `event_open_as_of_time` | string ?, timestamp ?, timestamp ? | ID đợt tính từ basin/version, giờ mở đợt, chính sách nguồn và version luật xác định đợt. Có thể null ngoài đợt hoặc khi trạng thái chưa xác định. |
| Mưa | `p3h_mm`, `p_event_mm`, `p99_3h_mm` | double ? | Mưa trong 3 giờ, mưa tích lũy của đợt đến `window_end` và baseline P99 đã dùng. |
| Tham chiếu | `rain_reference_id`, `moisture_reference_id` | string ? FK | Thống kê cụ thể đã dùng. |
| Độ ẩm | `soil_moisture_0_7cm_m3m3` | double ? | Giá trị đã chọn để quyết định ARC đầu đợt. |
| Độ ẩm | `soil_moisture_valid_time`, `soil_moisture_available_at` | timestamp ? | Thời điểm hiệu lực và khả dụng theo bằng chứng nguồn. |
| CN | `cn_build_version`, `arc_class` | string ?, string ? | Version CN Silver và ARC I/II/III thực dùng. |
| CN | `cn_used`, `cn_coverage_fraction` | double ? | Giá trị CN và độ phủ từ Silver. Giữ độ phủ khi có dòng CN warning. |
| Tín hiệu | `e3h_mm`, `r3h_mm` | double ? | Mưa dư SCS-CN và runoff nguồn trong 3 giờ. |
| Tín hiệu | `runoff_product`, `runoff_cycle_id` | string ? | Product runoff và cycle IFS được chốt nếu dùng. |
| Ngưỡng | `ecrit_mm`, `rcrit_mm` | double ? | Ngưỡng thực dùng, có version qua bộ tham số. |
| Kết quả | `priority_group` | string ? | Nhóm ưu tiên của biến thể kết hợp. |
| Kết quả | `score`, `basin_rank`, `ranked_basin_count` | double ?, int ?, int ! | Điểm, hạng và mẫu số xếp hạng cùng giờ/biến thể. |
| Chất lượng | `assessment_status`, `quality_status` | string ! | Trạng thái nghiệp vụ `scored`, `partial` hoặc `no_data` và trạng thái QA riêng. |
| Bằng chứng | `reason_codes_json`, `input_refs_json` | JSON string ! | Lý do thiếu/fallback và các input có version đã dùng. |

**Bốn biến thể và xếp hạng**

| Biến thể | Điểm và điều kiện chính |
| --- | --- |
| `b0_rain_p99` | `p3h_mm / p99_3h_mm` với cửa sổ mưa đủ và P99 dương. Basin thiếu CN vẫn có thể có điểm. |
| `cn_fixed` | `e3h_mm` tính với CN II đã khóa ở đầu đợt. |
| `cn_moisture` | `e3h_mm` tính với CN theo ARC đầu đợt. |
| `cn_moisture_runoff` | So nhóm ưu tiên, rồi `max(E3h/Ecrit, R3h/Rcrit)` từ các tín hiệu hợp lệ. Giữ riêng E3h và R3h. |

Trong biến thể kết hợp, khi có đủ hai tín hiệu, gán `PRIORITY_REVIEW` nếu cả hai đạt ngưỡng, `MONITOR` nếu một tín hiệu đạt ngưỡng và `NO_FLAG` nếu cả hai dưới ngưỡng. Xếp hạng theo thứ tự nhóm đó. Khi chỉ còn một tín hiệu, giữ lý do thiếu và gán `MONITOR` nếu tín hiệu đạt ngưỡng, `INCOMPLETE` nếu dưới ngưỡng. `INCOMPLETE` có thể giữ điểm chẩn đoán và để hạng null. Thiếu cả hai dùng `NO_DATA` với điểm và hạng null. Khi hòa điểm, xếp theo `basin_id` tăng dần. Một basin thiếu CN chỉ mất phần tín hiệu phụ thuộc CN.

**Cửa sổ, provenance và tính lại**

- Mỗi cửa sổ gồm ba slot đúng một giờ, nửa mở `[window_start, window_end)`. Mưa 0 mm được giữ. Thiếu một slot khiến tín hiệu cần đủ cửa sổ thành null. NOW tham gia khi khoảng tích lũy khớp đúng slot và chính sách cho phép.
- Cấu hình ERA5-Land dùng `surface_runoff + subsurface_runoff` theo mm của cùng slot. Cấu hình IFS dùng biến `runoff` tổng và ba slot của cùng cycle. Mỗi sản phẩm có chính sách và bộ ngưỡng riêng.
- `retrospective_era5_land` và `retrospective_ifs` ghi cutoff dữ liệu của lần phân tích hồi cứu, cùng giả định lớp phủ tĩnh WorldCover 2021. `replay_as_of` kiểm tra từng đầu vào đã khả dụng ở cutoff tương ứng, gồm cutoff mở đợt cho độ ẩm và thời điểm bản CN được phép dùng. Những cửa sổ chưa có bằng chứng về thời điểm khả dụng theo hợp đồng được đánh dấu thiếu.
- `input_refs_json` có schema version. Lưu tham chiếu tối đa ba slot cho mỗi tín hiệu 3 giờ, khóa dòng Silver, `source_slice_id`, nguồn/product, cycle, revision, khoảng thực, coverage, unit và thời điểm khả dụng của slot. ERA5 runoff có hai tham chiếu thành phần mỗi slot. Chọn độ ẩm bằng một tham chiếu riêng. Phần trạng thái tích lũy mang digest, đầu đợt và tham chiếu checkpoint hoặc phạm vi hồi đọc trên snapshot đã pin. Giữ evidence chạy cho các bản đã dùng để đánh giá.
- Một thay đổi dữ liệu về muộn tính lại cửa sổ bị ảnh hưởng. Nếu làm thay đổi mưa tích lũy hoặc ranh đợt, tính lại các giờ phụ thuộc tới biên đợt đã xác nhận và xếp hạng lại toàn bộ tập basin ở những giờ đó. Đầu vào giống nhau dùng lại `assessment_id` và snapshot. Chỉ tạo revision mới nếu context hoặc đầu vào thực dùng đổi.
- Pilot chỉ tạo dòng cho cửa sổ thử nghiệm cấu hình. Dùng staging cho các slot đã chọn. Một row assessment giữ tín hiệu, điểm và tham chiếu; snapshot refs ở Meta giữ bộ đầu vào cấp run.

## 4. Bảng đánh giá thực nghiệm

### `gold.model_evaluation`

Một dòng mỗi experiment, split và biến thể. Dùng cùng tập đợt, giờ chấm, tập basin và nhãn đủ căn cứ cho bốn biến thể. `evaluation_id` hash từ experiment, mode, split, biến thể, bộ tham số, phiên bản nhãn, cửa sổ và digest danh sách `assessment_set_id` được chọn.

| Thuộc tính | Kiểu | Ý nghĩa |
| --- | --- | --- |
| `evaluation_id` | string ! PK | ID kết quả đánh giá. |
| `experiment_id`, `split_id`, `variant_id`, `evaluation_mode`, `model_version` | string ! | Định danh experiment và cấu hình được đánh giá. |
| `parameter_set_id`, `pipeline_run_id` | string ! FK | Tham số và run đánh giá. |
| `event_catalog_version`, `label_protocol_version`, `evaluation_scope_hash` | string ! | Phiên bản nhãn, phương pháp ghép basin–đợt và phạm vi so sánh chung. |
| `window_start`, `window_end` | timestamp ! | Kỳ đánh giá UTC. |
| `assessed_event_count`, `evaluated_basin_count`, `common_sample_count` | long ! | Số đợt, số basin duy nhất và số mẫu basin–giờ trong tập chung. |
| `verified_positive_pair_count`, `top5_hit_count`, `flagged_pair_count` | long ! | Số cặp basin–đợt dương đã xác minh, số cặp lọt top 5 và số cặp được gắn cờ. Đếm mỗi cặp một lần theo quy tắc giờ chấm. |
| `top5_recall`, `pod_recall`, `false_alarm_ratio`, `csi`, `median_lead_time_hours` | double ? | Điểm số với mẫu số đã công bố. FAR/CSI điền khi có căn cứ nhãn âm phù hợp. Lead time dùng đợt có giờ sự kiện và giờ cờ đáng tin. |
| `cohort_manifest_uri` | string ! | Evidence bất biến chứa các tập assessment được chọn, mẫu đủ điều kiện và lý do loại. |
| `metrics_json`, `quality_status` | JSON string !, string ! | Chi tiết mẫu số, rank distribution, tỷ lệ thiếu, quy tắc đánh giá và chất lượng nhãn. |

Tách tập theo **đợt mưa**, giữ nguyên mọi basin và giờ của cùng đợt trong một split. Khóa P99, Q33/Q67, quy tắc nguồn và ngưỡng trước holdout. Khi chạy đánh giá, xếp hạng trong **tập chung đủ tín hiệu cho cả bốn biến thể** và ghi rõ mẫu số. Biến thể độ ẩm trong phép so sánh chính cần có mẫu độ ẩm hợp lệ. Dùng `unconfirmed` cho nơi chưa có báo cáo. Chỉ coi liên kết flood event là nhãn dương cấp basin khi đã xác minh điểm hoặc footprint. Nếu chỉ biết ngày, tính phát hiện trong đợt theo quy tắc giờ chấm đã chốt.

## 5. DQ, lineage và công bố

| Mức | Ví dụ | Xử lý |
| --- | --- | --- |
| Fatal | Trùng khóa, snapshot/raster revision thuộc sai basin version, slot chồng lấn, provenance replay vượt cutoff | Chặn publish tập xếp hạng và ghi lỗi run. |
| Reject | Giá trị CN, độ ẩm, runoff hoặc coverage sai miền, mốc cửa sổ vô hiệu | Ghi evidence vào `quarantine.rejected_rows` với `layer=gold`. Lọc trước khi chốt digest và hạng, ghi số dòng loại và mẫu số thực. |
| Warning | CN dưới ngưỡng, slot thiếu, độ ẩm quá cũ, ARC II fallback | Giữ dòng với tín hiệu đủ điều kiện, null và mã lý do cho phần thiếu. |
| Kiểm tra hợp đồng | Grain, đơn vị `mm` cho độ sâu, độ ẩm `m3/m3`, `0 ≤ coverage ≤ 1`, `Q33 ≤ Q67` | Áp dụng policy có version và ghi `meta.quality_results`. |

`meta.parameter_sets.parameters_json` giữ version schema, profile nguồn, khoảng khô, ngưỡng mưa, tuổi tối đa của độ ẩm, season mapping, coverage, số mẫu tối thiểu, tham chiếu P99/Q33/Q67, Ecrit/Rcrit và luật xếp hạng. Dùng một bộ cấu hình fit riêng để tạo thống kê tham chiếu. Bộ tham số scoring sau đó trỏ về tập tham chiếu đã ghi. `meta.pipeline_runs.parameter_set_id` tham chiếu đúng bộ đã dùng. Chốt toàn bộ snapshot input/output trong `meta.table_snapshot_ref` và cạnh ở `meta.lineage_edges`. Manifest tự phục hồi cần ghi kết quả từng bảng để retry có thể hoàn tất Meta từ snapshot đã commit.

Một writer cho từng bảng Gold. Quarantine dùng chung với Silver nên thao tác ghi cần cùng cơ chế serialize khi hai tầng chạy đồng thời. Bắt đầu bằng Iceberg partition theo tháng `window_end` cho assessment sau khi kiểm tra hỗ trợ từ publisher và nhu cầu lọc. Các bảng tham chiếu và đánh giá có thể giữ unpartitioned trong pilot. Giữ kết quả các revision cũ để đối chiếu. Serving lọc theo biến thể, phạm vi và tham số phát hành, rồi chọn theo `window_end`, `as_of_time` và mốc audit thành công. Chọn **một** `assessment_set_id` và dùng cùng tập đó cho bản đồ và danh sách.

## 6. Thứ tự triển khai và nghiệm thu

| Bước | File sẽ làm | Đầu ra và điều kiện nghiệm thu |
| --- | --- | --- |
| 1. Đăng ký contract | `docs/schema_contract/data.md`, `src/flashflood_data/storage/iceberg_schemas.py`, `config/shared/metadata.yaml`, `config/quality/gold_scs_cn.yaml` | Chốt kiểu, nullability, khóa và seed registry cho ba bảng. Fixture kiểm schema Arrow/Iceberg và grain. |
| 2. Chuẩn bị Meta và Spark | `src/flashflood_data/shared/spark/audit.py`, `src/flashflood_data/shared/spark/staging.py`, `src/flashflood_data/shared/spark/quality.py`, `compose.yaml` nếu cần pool | Truyền `parameter_set_id`, thêm namespace staging Gold và ghi đúng `layer` quarantine. Thử hai writer, retry và giữ hành vi các pipeline Silver. |
| 3. Chọn slot và fit tham chiếu | `config/pipelines/gold/scs_cn_assessment.yaml`, `src/flashflood_data/pipelines/gold_scs_cn/inputs.py`, `reference.py` trong cùng package | Pin Weather và dim basin. Smoke GSMaP + ERA5-Land. Fixture kiểm NOW lệch 30 phút, ERA5 thiếu một thành phần, IFS trộn cycle, future leakage, P99 bằng 0 và Q33/Q67 thiếu mẫu. |
| 4. Publish assessment | `src/flashflood_data/pipelines/gold_scs_cn/episodes.py`, `scoring.py`, `runtime.py`, `spark_job.py`, `airflow.py` trong cùng package và `airflow/dags/gold_scs_cn_assessment.py` | Tính đủ bốn biến thể, khóa CN đầu đợt, xử lý qua biên tháng, ghi theo business key. Đo rerun cùng đầu vào và revision muộn. Thử một basin CN warning, một basin đủ CN và trường hợp chỉ có runoff. |
| 5. Đánh giá | `config/pipelines/gold/scs_cn_experiments.yaml`, `src/flashflood_data/pipelines/gold_scs_cn/evaluation.py`, `tools/smoke/scs_cn_historical_review.py` | Kiểm chia tập theo đợt, nhãn basin, tập mẫu chung, top 5 và tỷ lệ thiếu trước khi publish `gold.model_evaluation`. Xác minh đủ dữ liệu IFS trước khi chấm cấu hình IFS. |
| 6. Serving | `tools/queries/scs_cn_serving.sql`, `docs/runbooks/scs_cn_assessment.md` | View đọc đúng revision đã audit, ghép geometry Silver và phân biệt `INCOMPLETE` với `NO_DATA`. Kiểm dashboard đọc một cohort cùng thời điểm. |

- [ ] Một cửa sổ thử nghiệm ghi được 4 biến thể và truy được snapshot, revision, tham số đầu vào đã dùng.
- [ ] Một lần chạy lại giữ số dòng và snapshot nếu lựa chọn đầu vào giống nhau. Một revision ảnh hưởng một vài basin tạo tập hạng mới cho đúng giờ cần tính.
- [ ] Lần dừng sau commit và trước audit có thể phục hồi bằng manifest, giữ tham chiếu đúng snapshot đã ghi.
- [ ] Kết quả trên tập đánh giá có mẫu số và phiên bản nhãn rõ ràng. Quan sát thêm dữ liệu và chốt tham số pilot trước khi công bố mức cải thiện.

```sql
-- Ví dụ nghiệm thu sau khi bảng đã được tạo.
SELECT basin_id, basin_rank, ranked_basin_count, priority_group,
       p3h_mm, cn_used, e3h_mm, r3h_mm, reason_codes_json
FROM lakehouse.gold.basin_scs_cn_assessment
WHERE assessment_set_id = '<assessment_set_id đã chọn>'
ORDER BY basin_rank NULLS LAST, basin_id;
```
