# Schema tham chiếu ngoài phương pháp hiện tại

Tài liệu này lưu thiết kế diễn toán dòng chảy cũ và phần tìm kiếm văn bản
để tham chiếu khi cần. Phương pháp hiện tại dùng SCS–CN, độ ẩm đầu đợt và
runoff khí tượng để đánh giá theo cửa sổ. Schema phục vụ định tuyến đường bộ,
Historical Replay và Knowledge Graph nằm trong hợp đồng chính.
[Schema chính](data.md) · [Phương pháp đa cửa sổ](../FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md)

## 1. Thiết kế Gold trước đây

Các bảng dưới đây phục vụ mô hình truyền dòng chảy và các đầu ra theo
thiết kế cũ. Mô hình SCS–CN hiện tại có bảng kết quả `gold.basin_flood_assessment`.
Phần đánh giá thực nghiệm vẫn dùng tên `gold.model_evaluation` trong hợp
đồng hiện tại với grain theo tập mẫu, cấu hình, metric và chiều phân nhóm.

### Routing thủy văn — thiết kế tham chiếu

Luồng này mô tả mô phỏng truyền dòng chảy giữa các basin. Các contract
routing thủy văn được giữ để tham chiếu. Luồng định tuyến trên mạng đường
dùng kết quả `basin_flood_assessment` và được mô tả ở mục Phơi nhiễm và định
tuyến đường bộ.

```mermaid
flowchart LR
  SW["Silver basin_weather_value"] --> BF["basin_forcing"]
  BF --> DI["basin_dynamic_indicator"]
  BF --> HS["hydro_state"]
  EP["basin_edge_routing_parameter"] --> HS
  HS --> HA["hazard_assessment"]
  DI --> HA
  EX["basin_exposure_snapshot"] --> HA
  HA --> ME["model_evaluation"]
```

Toàn bộ các bảng trong mục này là **đích**. `q_out_m3s` là lưu lượng **modeled/proxy**; dữ liệu trạm đo, nếu có, cần bảng observation riêng và provenance riêng. Replay chỉ được dùng đầu vào có `available_at <= as_of_time`. `valid_time` khác `issued_at`/`published_at`; cửa sổ tích lũy luôn `[window_start, window_end)`. Khi một sản phẩm đọc nhiều bảng/snapshot, `input_snapshot_table`/`input_snapshot_id` chỉ là input chính; danh sách đầy đủ phải được ghi ở `meta.table_snapshot_ref` theo `pipeline_run_id`.

#### `gold.basin_forcing` — một dòng / `forcing_id`

**Vai trò:** Tổng hợp mưa và runoff từ lưới nguồn thành chuỗi forcing theo basin và thời gian.

Business uniqueness: basin/version × product × source cycle × valid time × window × revision × `as_of_time`. `forcing_id` là hash của tuple này.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `forcing_id` | string ! PK | ID forcing đã tổng hợp. |
| `basin_id` | string ! FK | Basin L12. |
| `basin_version` | string ! FK | Boundary dùng để aggregate. |
| `source_product` | string ! | ERA5-Land, IFS, GSMaP, v.v. |
| `source_cycle_id` | string ! | Chu kỳ/reanalysis source. |
| `model_run_time` | timestamp ? | Run time dự báo; null với reanalysis. |
| `valid_time` | timestamp ! | Thời điểm forcing áp dụng. |
| `window_start` | timestamp ! | Đầu khoảng tích lũy. |
| `window_end` | timestamp ! | Cuối khoảng tích lũy. |
| `source_revision` | int ! | Revision nguồn. |
| `available_at` | timestamp ! | Thời điểm source khả dụng. |
| `as_of_time` | timestamp ! | Mốc tri thức của lần aggregate. |
| `runoff_depth_mm` | double ? | Độ sâu runoff trong cửa sổ; không nhân trực tiếp SoilGrids. |
| `precipitation_mm` | double ? | Mưa tích lũy trong cửa sổ. |
| `grid_coverage_ratio` | double ! | Phần basin có grid hợp lệ, 0–1. |
| `input_snapshot_table` | string ! | Bảng Iceberg chứa input. |
| `input_snapshot_id` | long ! | Snapshot của bảng input. |
| `pipeline_run_id` | string ! FK | Run tổng hợp. |
| `quality_status` | string ! | QA unit, temporal, coverage. |

#### `gold.basin_dynamic_indicator` — một dòng / `indicator_id`

**Vai trò:** Tính các chỉ báo động như mưa nhiều cửa sổ, FFG và phân vị runoff.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `indicator_id` | string ! PK | ID chỉ báo theo context/version. |
| `basin_id` | string ! FK | Basin. |
| `basin_version` | string ! FK | Boundary version. |
| `forcing_id` | string ! FK | Forcing dùng để tính. |
| `valid_time` | timestamp ! | Mốc hiệu lực chỉ báo. |
| `as_of_time` | timestamp ! | Cutoff dữ liệu được biết. |
| `precip_1h_mm` | double ? | Mưa 1 giờ. |
| `precip_3h_mm` | double ? | Mưa 3 giờ. |
| `precip_6h_mm` | double ? | Mưa 6 giờ. |
| `antecedent_precip_24h_mm` | double ? | Mưa 24 giờ trước đó. |
| `ffg_1h_mm` | double ? | Ngưỡng FFG 1 giờ, chỉ khi có method. |
| `ffg_3h_mm` | double ? | FFG 3 giờ. |
| `ffg_6h_mm` | double ? | FFG 6 giờ. |
| `ffg_method` | string ! | `calibrated`, `proxy`, `absent`. |
| `soil_moisture` | double ? | Chỉ báo ẩm đất động nếu nguồn cho phép. |
| `runoff_percentile` | double ? | Phân vị runoff theo baseline xác định. |
| `indicator_version` | string ! | Method/baseline version. |
| `pipeline_run_id` | string ! FK | Run tính chỉ báo; input 3/6/24 giờ nằm trong run snapshot refs. |
| `quality_status` | string ! | QA input window/coverage. |

#### `gold.basin_edge_routing_parameter` — `(topology_version, basin_version, upstream_basin_id, scenario_id, parameter_set_id)`

**Vai trò:** Gắn thời gian truyền và suy giảm theo kịch bản cho từng cạnh topology basin.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `topology_version` | string ! PK/FK | Topology Silver đang dùng. |
| `basin_version` | string ! PK/FK | Boundary chung của hai basin. |
| `upstream_basin_id` | string ! PK/FK | Cạnh routing gắn với basin thượng nguồn. |
| `scenario_id` | string ! PK | Fast/central/slow hoặc kịch bản khác. |
| `parameter_set_id` | string ! PK/FK | Bộ tham số bất biến. |
| `velocity_ms` | double ? | Vận tốc giả định/hiệu chuẩn trên cạnh. |
| `travel_time_hours` | double ? | Thời gian truyền qua cạnh. |
| `attenuation_factor` | double ? | Hệ số suy giảm. |
| `method_version` | string ! | Phương pháp ước lượng tham số cạnh. |

#### `gold.hydro_state` — một dòng / `hydro_state_id`

**Vai trò:** Lưu trạng thái dòng chảy do mô hình runoff-routing tính tại outlet của từng basin.

Business uniqueness: basin/version × valid time × source cycle × scenario × hydro model × parameter set × input revision × as-of time.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `hydro_state_id` | string ! PK | ID trạng thái routing. |
| `basin_id` | string ! FK | Basin tại outlet. |
| `basin_version` | string ! FK | Boundary version. |
| `valid_time` | timestamp ! | Mốc trạng thái. |
| `as_of_time` | timestamp ! | Cutoff dữ liệu dùng để replay. |
| `source_cycle_id` | string ! | Chu kỳ forcing nguồn. |
| `scenario_id` | string ! | Kịch bản routing. |
| `hydro_model_version` | string ! | Phiên bản mô hình. |
| `parameter_set_id` | string ! FK | Bộ beta/alpha/attenuation. |
| `input_revision` | string ! | Hash/revision đầu vào. |
| `beta` | double ! | Beta thực dùng. |
| `kb_hours` | double ! | `beta × tc_hours` thực dùng. |
| `alpha_1h` | double ? | Suy giảm 1 giờ thực dùng. |
| `local_inflow_m3s` | double ? | Dòng vào địa phương từ runoff × diện tích riêng. |
| `q_upstream_m3s` | double ? | Tổng inflow từ thượng nguồn sau routing. |
| `q_out_m3s` | double ? | Lưu lượng ra basin do mô hình tính. |
| `estimate_kind` | string ! | `modeled` hoặc `proxy`; không dùng `observed`. |
| `input_snapshot_table` | string ! | Bảng Iceberg input chính. |
| `input_snapshot_id` | long ! | Snapshot của bảng đó. |
| `pipeline_run_id` | string ! FK | Run mô hình. |
| `quality_status` | string ! | QA cân bằng nước/topology/missing. |

#### `gold.hazard_assessment` — một dòng / `assessment_id`

**Vai trò:** Kết hợp threat, susceptibility và exposure thành đánh giá, impact và mức alert có phiên bản.

Business uniqueness: basin/version × scenario × valid time × as-of × policy/model/parameter versions × assessment revision.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `assessment_id` | string ! PK | ID đánh giá bất biến. |
| `basin_id` | string ! FK | Basin đánh giá. |
| `basin_version` | string ! FK | Boundary version. |
| `scenario_id` | string ! | Kịch bản. |
| `valid_time` | timestamp ! | Mốc nguy cơ áp dụng. |
| `as_of_time` | timestamp ! | Cutoff tri thức của đánh giá. |
| `issued_at` | timestamp ! | Lúc tạo assessment. |
| `hydrological_threat_score` | double ? | Điểm threat động. |
| `hydrological_threat_level` | string ! | `NO_DATA`, `LOW`, các mức tăng dần theo policy. |
| `static_susceptibility_score` | double ? | Điểm dễ tổn thương tĩnh, tách khỏi threat. |
| `static_susceptibility_level` | string ? | Mức susceptibility. |
| `exposure_score` | double ? | Điểm exposure, dùng cho impact/ưu tiên. |
| `impact_level` | string ? | Mức tác động ước tính. |
| `alert_level` | string ! | Mức alert tổng hợp theo policy. |
| `reason_codes_json` | json ! | Các lý do/quy tắc kích hoạt. |
| `provisional` | boolean ! | Đánh giá tạm thời/chưa hiệu chuẩn. |
| `confidence_level` | string ! | Độ tin cậy đầu ra. |
| `hydro_state_id` | string ? FK | Hydro state đã dùng, null nếu policy không dùng routing. |
| `indicator_id` | string ? FK | Dynamic indicator đã dùng. |
| `exposure_reference_date` | date ? FK | Snapshot exposure nếu tính impact. |
| `exposure_build_version` | string ? FK | Ghép với basin/version/date để trỏ exposure. |
| `risk_policy_version` | string ! | Phiên bản chính sách ngưỡng. |
| `hydro_model_version` | string ! | Phiên bản mô hình runoff-routing. |
| `parameter_set_id` | string ! FK | Bộ tham số. |
| `assessment_revision` | int ! | Revision của cùng context. |
| `pipeline_run_id` | string ! FK | Run đánh giá, mang đầy đủ input snapshot refs. |
| `published_at` | timestamp ? | Lúc sản phẩm được công bố. |
| `quality_status` | string ! | QA input freshness/lineage. |

### Sản phẩm và tham chiếu đánh giá thủy văn

#### `gold.model_evaluation` — ví dụ thuộc tính trong thiết kế trước

**Vai trò:** Lưu kết quả đánh giá mô hình so với catalog sự kiện quan trắc đã kiểm chứng.

Chỉ có ý nghĩa khi nhãn quan trắc và quy tắc ghép basin–thời gian đã được kiểm chứng.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `evaluation_id` | string ! PK | ID experiment đánh giá. |
| `model_variant` | string ! | Biến thể thử nghiệm. |
| `hydro_model_version` | string ! | Model được đánh giá. |
| `parameter_set_id` | string ! FK | Bộ tham số. |
| `event_catalog_version` | string ! | Catalog nhãn sự kiện. |
| `label_protocol_version` | string ! | Quy tắc gán nhãn. |
| `window_start` | timestamp ! | Đầu kỳ đánh giá. |
| `window_end` | timestamp ! | Cuối kỳ đánh giá. |
| `pod_recall` | double ? | Probability of detection/recall. |
| `false_alarm_ratio` | double ? | Tỷ lệ báo sai. |
| `csi` | double ? | Critical Success Index. |
| `median_lead_time_hours` | double ? | Lead time trung vị. |
| `evaluated_basin_count` | long ! | Số basin có nhãn hợp lệ. |
| `metrics_json` | json ! | Metrics chi tiết, mẫu số và CI. |

#### `serving.basin_latest` — `(basin_id, basin_version, scenario_id, product_view)`

**Vai trò:** Cung cấp bản đánh giá mới nhất đã chọn theo quy tắc cho API, dashboard hoặc truy vấn nhanh.

Bảng/view này chọn revision bằng quy tắc ổn định: `as_of_time`, `valid_time`, `assessment_revision`, freshness và quality. `NO_DATA` không được coi như `LOW`.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `basin_id` | string ! PK/FK | Basin. |
| `basin_version` | string ! PK/FK | Geometry version. |
| `scenario_id` | string ! PK | Kịch bản. |
| `product_view` | string ! PK | API/view tiêu thụ. |
| `latest_assessment_id` | string ? FK | Assessment được chọn; null khi NO_DATA. |
| `as_of_time` | timestamp ! | Mốc truy vấn sản phẩm. |
| `valid_time` | timestamp ? | Mốc trạng thái được chọn. |
| `q_proxy_m3s` | double ? | Lưu lượng modeled/proxy, không phải trạm. |
| `q_percentile` | double ? | Phân vị so baseline có version. |
| `hydrological_threat_level` | string ! | Threat hiện tại hoặc `NO_DATA`. |
| `susceptibility_level` | string ? | Mức tĩnh. |
| `alert_level` | string ! | Mức alert phục vụ. |
| `state` | string ! | `NO_DATA`, `LOW` hoặc mức tăng dần. |
| `provisional` | boolean ! | Có/không tạm thời. |
| `confidence_level` | string ! | Độ tin cậy. |
| `freshness_seconds` | long ? | Độ cũ dữ liệu so với `as_of_time`. |
| `assessment_revision` | int ? | Revision được chọn. |
| `updated_at` | timestamp ! | Lần cập nhật view/materialization. |

## 2. Tìm kiếm ngữ nghĩa tài liệu

Thiết kế dưới đây dành cho giai đoạn bổ sung tìm kiếm ngữ nghĩa.
Luồng trích xuất và đối chiếu sự kiện hiện dùng `silver.source_document`,
`silver.flood_event_mention` và `silver.event_evidence`.

### `silver.document_chunk` — một dòng / `chunk_id`; projection tương lai, ngoài scope hiện tại

**Vai trò:** Chia văn bản tài liệu thành các đoạn có thể tìm kiếm và trích dẫn.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `chunk_id` | string ! PK | ID đoạn tài liệu. |
| `document_id` | string ! FK | Tài liệu chứa đoạn. |
| `raw_object_id` | string ! FK | File gốc. |
| `chunk_index` | int ! | Vị trí đoạn trong tài liệu. |
| `chunk_text` | string ! | Văn bản sau trích xuất. |
| `extraction_version` | string ! | Cách trích xuất/chia đoạn. |
| `created_at` | timestamp ! | Lúc tạo đoạn. |
| `quality_status` | string ! | QA OCR/language/empty text. |

### Projection `DocumentChunkNode`

| Label | Thuộc tính | Kiểu | Nguồn / ý nghĩa |
| --- | --- | --- | --- |
| `DocumentChunkNode` | `chunk_id` | string ! | `silver.document_chunk`. |
| `DocumentChunkNode` | `document_id` | string ! | Tài liệu chứa chunk. |
| `DocumentChunkNode` | `source_uri` | string ! | URL nguồn từ `silver.source_document`. |
| `DocumentChunkNode` | `chunk_text_ref` | string ! | Tham chiếu văn bản chunk; nội dung ở Silver. |
| `DocumentChunkNode` | `extraction_version` | string ! | Phiên bản extraction. |

Trong thiết kế này, `kg.evidence` có thể bổ sung tham chiếu dưới đây để
truy vết tới chunk. Quan hệ `MENTIONS` lưu trên cạnh KG.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `chunk_id` | string ? FK | Document chunk nếu là evidence văn bản. |

### Qdrant index — một point / `(chunk_id, embedding_model_version)`; ngoài Iceberg/KG

**Vai trò:** Lập chỉ mục vector cho document chunk để tìm kiếm ngữ nghĩa; có thể dựng lại từ Silver.

| Thuộc tính | Kiểu / ràng buộc | Ý nghĩa |
| --- | --- | --- |
| `point_id` | string ! PK | ID point ổn định. |
| `chunk_id` | string ! FK logic | Chunk nguồn ở Silver. |
| `embedding_model_version` | string ! | Model embedding. |
| `vector_dimension` | int ! | Số chiều vector. |
| `source_snapshot_table` | string ! | Bảng chứa chunk. |
| `source_snapshot_id` | long ! | Snapshot của bảng đó. |
| `payload_ref` | string ! | Tham chiếu metadata/text nguồn. |

Vector số thực nằm trong payload/vector store của Qdrant, không lưu ở bảng data contract này. Point có thể được rebuild từ chunk và model version.
