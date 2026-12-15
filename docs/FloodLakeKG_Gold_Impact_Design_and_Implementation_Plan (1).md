# FloodLakeKG — Thiết kế tầng Gold và kế hoạch tự động đánh giá tác động bằng Knowledge Graph

**Phiên bản:** 1.1 | **Ngày:** 08/12/2026 | **Trạng thái:** Thiết kế mục tiêu, chưa triển khai/benchmark.

Iceberg lưu release chính thức, Trino truy vấn bảng, Neo4j cung cấp quan hệ
và FastAPI phục vụ Web GIS và routing. Redis phục vụ lớp Live tạm thời theo
[kế hoạch Live](superpowers/plans/2026-12-12-dashboard-live-replay.vi.md#8-nhánh-e--streaming-cho-live).
Các tên bảng trong tài liệu là contract đề xuất, cần đối chiếu repo trước migration.

## 1. Mục tiêu, phạm vi và tài liệu liên quan

Hệ thống phải tự động đánh giá tác động khi kết quả nguy cơ lũ thay đổi, không phụ thuộc vào người dùng click basin. Dashboard, bản đồ đường/công trình và routing sử dụng cùng một phiên kết quả đã được công bố. Người dùng vẫn có thể query KG để giải thích quan hệ cụ thể và tính đường theo yêu cầu.

Phạm vi chính:

- 179 basin HydroBASINS L12 tại vùng nghiên cứu Sơn La; đánh giá hiện tại và dự phóng tới 6 giờ.
- Giữ phương pháp SCS–CN + độ ẩm trước đợt + runoff; cửa sổ 1h/3h/6h, mặc định 3h trước hiệu chỉnh; 12h/24h là bối cảnh.
- GSMaP NOW và IFS phục vụ luồng đánh giá chính theo các nhánh đã kiểm chứng. OpenWeather pilot bổ sung lớp forecast tại điểm cho các phiên đang theo dõi. Việc dùng forecast này trong Gold cần bước hiệu chỉnh riêng. [Plan OpenWeather](FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md)
- Impact: basin hạ lưu liên quan, road edges, facilities, khu dân cư/xã (nếu mapping đã có). Đầu ra là phơi nhiễm tiềm tàng, không phải bản đồ ngập hoặc thiệt hại xác nhận.
- Routing: hard exclusion theo basin được gắn cờ, định tuyến on-demand trên graph còn lại. Không precompute mọi cặp origin–destination. Không dùng hệ số phạt cho cạnh nguy cơ.
- Không khôi phục local inflow, upstream inflow, outflow, linear reservoir hay B0–B3 cũ. Không sử dụng KG để giả lập truyền sóng lũ.

### 1.1. Tài liệu cơ sở và phạm vi thay thế

| Tài liệu hiện có | Phần sử dụng hoặc cập nhật |
|---|---|
| `Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx` | SCS–CN, chọn CN theo độ ẩm đầu đợt, hai tín hiệu E/R và giới hạn diễn giải |
| `FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md` | Contract assessment, multi-window, thời gian, projected và provisional |
| `FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md` | Event, revision, reconciliation, adaptive monitoring; control state SQLite single-writer, không PostgreSQL |
| `FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md` | Các màn hình, API, KG/routing; thay thiết kế serving bằng Trino trực tiếp |
| `data(1).md`, mục 1, 3, 4, 5 | ID và version của Silver, Meta, Gold cũ, KG contract; Gold cũ có các bảng runoff-routing không còn là phương pháp chính |
| `pipeline_architecture_and_roadmap(1).md` và thiết kế DQ 05/10/2026 | Orchestration, lineage, snapshot, publish gate, quarantine và recovery |

Tài liệu này chốt **Gold → KG impact → Gold → Trino → API**, không thay thế nội dung phương pháp thủy văn. Các bảng/cột mới bên dưới là đề xuất kỹ thuật bổ sung. Không xem các plan cũ là bằng chứng code đã triển khai.

Bản 1.1 thay toàn bộ soft penalty/lambda bằng hard exclusion; ba plan đi kèm được đồng bộ ngày 08/12/2026. Tên file Web giữ hậu tố v2 để không phá liên kết tài liệu.

## 2. Kiến trúc tổng thể

```mermaid
flowchart TD
    W[Weather ingestion: GSMaP / IFS / ERA5] --> S[Silver weather + CN + storm state]
    S --> A[Primary assessment engine]
    OW[Adaptive OpenWeather streaming] --> P[Provisional assessment engine]
    A --> G1[Gold assessment + summary]
    P --> G1
    G1 --> R[Assessment state resolver]
    R --> E[Impact engine: tự động khi input thay đổi]
    ST[Silver: basin / road / facility / mapping] --> K[Neo4j KG versioned]
    K --> E
    E --> G2[Gold: contribution + basin / road / facility impact]
    G1 --> M[Validate and publish manifest]
    G2 --> M
    M --> T[Trino: đọc published release]
    T --> F[FastAPI]
    ST --> F
    K --> X[On-demand explanation]
    X --> F
    F --> D[Web GIS / Timeline / Impact]
    F --> RT[On-demand routing]
    RT --> D
```

| Component | Trách nhiệm | Source of truth / output |
|---|---|---|
| Iceberg + Polaris + MinIO | Lưu input chuẩn hóa, output bất biến, lịch sử và Meta | Lakehouse |
| Airflow | Điều phối batch, trigger/reconcile impact và publish | Run metadata + event |
| Kafka/Spark (mở rộng) | Xử lý forecast revisions, phát thông báo assessment mới | Gold provisional + event |
| Neo4j | Quan hệ có version, traversal và giải thích | Projection tái tạo từ Silver; không phải nơi lưu lịch sử impact chính |
| Impact engine | Query KG, tính contribution, tổng hợp target state | Gold |
| Trino | Đọc các bảng Gold/Silver theo release đã publish | SQL query, không ghi nghiệp vụ từ frontend |
| FastAPI | Chọn release, API, tính đường, optional cache | Không lưu lịch sử chính |
| React/MapLibre | Hiển thị bản đồ, slider, chi tiết, route | Không tính impact hoặc quyết định loại cạnh trên trình duyệt |

**Phân biệt ba loại tính toán:** quan hệ không gian/topology precompute khi thay đổi dữ liệu nền; đánh giá hazard/impact tự động theo event; truy vấn giải thích KG và tìm đường on-demand. Không cần query toàn graph mỗi lần refresh.

## 3. Hợp đồng thời gian, phiên bản và phạm vi

### 3.1. Hai chiều thời gian

- `as_of_time`: giới hạn thông tin mà assessment được phép sử dụng. Dữ liệu nguồn phải đã khả dụng và hệ thống đã biết tại thời điểm đó.
- `target_time`: thời điểm cuối cửa sổ E/R, có thể nằm trước hoặc sau as_of_time; thống nhất với tên trong plan multi-window. `valid_time` là alias API nếu cần, không tạo hai semantics khác nhau.
- `window_hours`: chiều dài rolling window, khác forecast horizon.
- `forecast_lead_minutes`: target_time − as_of_time đối với dự phóng.
- `observation_cutoff`: cuối coverage mưa vệ tinh liên tục hợp lệ. CURRENT có thể cũ hơn as_of_time.
- `computed_at`: thời điểm tính; `published_at` của release là thời điểm kết quả đầy đủ có thể được phục vụ. Không dùng as_of_time thay cho published_at.
- `expires_at`: thời điểm provisional hết hiệu lực; freshness của primary theo policy, không phải cùng một TTL cho mọi nguồn.

Chuẩn UTC; UI hiển thị UTC+7. Khoảng tích lũy `[window_start, window_end)`. Không coi forecast đã đi qua target_time là observed data. Khi replay operational phải kiểm tra cả thời điểm input đã được biết và thời điểm release thực sự publish.

### 3.2. Lưới thời gian phục vụ

MVP dùng các mốc forecast giờ đến +6h, căn chỉnh theo coverage nguồn; CURRENT lấy target thực có dữ liệu. Cả bốn plan thống nhất các mốc +1…+6h nếu IFS và aggregation cho phép. Nếu chưa đủ dữ liệu chỉ publish mốc thực sự có, hoặc mốc expected với NO_DATA; không nội suy thành mốc đã kiểm chứng.

Ví dụ as_of=16:00, target CURRENT=15:30 và forecast targets=17:00…22:00. UI phải hiện rõ CURRENT 15:30, cập nhật 16:00. Target +1h dùng window 3h kết thúc 17:00, không phải dự báo 3 giờ tiếp theo. Nếu 179 basin × 3 window × 7 mốc = 3.759 dòng detail cho một config/release. Đây là ước lượng thiết kế, không phải benchmark.

### 3.3. Phiên bản nghiệp vụ

| ID | Ý nghĩa |
|---|---|
| `assessment_id` | Một kết quả detail bất biến (basin, type, as_of, target, window, config, revision) |
| `summary_id` | Kết quả chọn window/policy của một basin; trỏ child assessment IDs |
| `assessment_run_id` | Phiên sản xuất assessment, có thể publish độc lập cho controller |
| `graph_version` | Phiên KG hoàn chỉnh; pin cả basin/topology/road/facility/mapping versions |
| `release_id` | Một bộ kết quả dashboard/routing hoàn chỉnh, bao phủ toàn scope và tập target đã khai báo |
| `impact_run_id` | Phiên tính impact cho release, FK pipeline run |
| `pipeline_run_id` | ID audit trong Meta |
| `iceberg_snapshot_id` | ID snapshot của **một bảng Iceberg**, không phải release_id |
| `scenario_id` | LIVE, HISTORICAL_REPLAY, WHAT_IF hoặc config scenario tương ứng |

Không dùng `MAX(valid_time)` hoặc `MAX(as_of_time)` trên từng bảng để ghép dashboard. Release là đơn vị nhất quán giữa nhiều bảng. LIVE, replay, thử nghiệm không dùng chung con trỏ latest.

## 4. Dữ liệu đầu vào và KG

### 4.1. Tái sử dụng Silver contract

| Bảng hiện có trong schema contract | Mục đích |
|---|---|
| `silver.dim_basin` | basin_id, basin_version, geometry, area |
| `silver.basin_edge` | topology_version, upstream_basin_id, downstream_basin_id, edge_status |
| `silver.dim_road_node` | road_node_id, road_version, geometry |
| `silver.dim_road_edge` | road_edge_id, road_version, from/to_node_id, length, base_travel_time, oneway |
| `silver.road_basin` | Quan hệ road–basin, length_inside_m, intersection_ratio |
| `silver.dim_facility`, `silver.facility_basin` | Cơ sở, version và mapping basin |
| `silver.river_crossing`, `silver.river_basin` | Điểm giao đường–sông, reach mapping để giải thích phơi nhiễm |
| `silver.population_grid` | Population exposure nếu đã có aggregate/mapping phù hợp |
| `silver.observed_flood_event`, `silver.event_basin`, `silver.event_evidence` | Hồ sơ sự kiện, kiểm chứng và bằng chứng (không suy ra mọi road đã đóng) |
| `silver.basin_cn_features`, `silver.basin_storm_state`, `silver.basin_excess_interval` | Bổ sung theo plan phương pháp mới |

Giữ `road_edge_id` làm canonical routing edge ID, không tạo thêm `road_segment_id` khác nghĩa. Nếu road hai chiều được lưu dưới dạng một feature, routing xây hai cạnh có hướng với ID ổn định và mapping rõ về source edge. Không dùng OSM way ID đơn lẻ làm khóa routing.

### 4.2. Ontology tối thiểu

- `(Basin)-[:FLOWS_TO]->(Basin)`: hướng downstream, dừng ở terminal hoặc exits_AOI; không tạo cạnh giả để nối qua ngoài AOI.
- `(RoadEdge)-[:INTERSECTS]->(Basin)`: có length_inside_m, intersection_ratio, mapping version.
- `(Facility)-[:LOCATED_IN]->(Basin)`: ánh xạ cơ sở–lưu vực.
- `(RoadEdge)-[:CROSSES]->(RiverReach)` và road network connectivity từ Silver.
- Quan hệ với admin/settlement/population chỉ thêm khi có mapping và version; không tự suy ra số dân bị ngập.

Tên label/predicate minh họa cần map sang ontology thực tế (`KG_NODE`, `KG_EDGE`, `KG_EVIDENCE` trong schema cũ). Dùng uniqueness constraint trên node/edge business key + version và index theo graph_version/basin_id. Loader chỉ đánh dấu version READY sau kiểm tra counts, FK, topology, mapping coverage và evidence. Graph version đang được dùng phải bất biến trong suốt một impact run; khi rebuild tạo version mới, không trộn cạnh của hai bản.

### 4.3. Truy vấn KG tự động

Khi có assessment mới, lấy danh sách basin cần tính (MONITOR, PRIORITY_REVIEW và các trạng thái cần kiểm tra thiếu dữ liệu). Query trực tiếp các road/facility liên quan và tập downstream theo policy giới hạn. Đầu tiên dùng batch query theo tập basin IDs thay vì một query cho mỗi basin × target × window.

Cypher minh họa (label và tên property cần khớp graph loader; không phải câu lệnh đã chạy):

```cypher
UNWIND $basin_ids AS bid
MATCH (b:Basin {basin_id: bid, graph_version: $graph_version})
MATCH (r:RoadEdge)-[rel:INTERSECTS]->(b)
WHERE r.graph_version = $graph_version
  AND rel.graph_version = $graph_version
RETURN b.basin_id AS source_basin_id,
       r.road_edge_id AS target_entity_id,
       r.road_version AS target_version,
       rel.intersection_ratio AS intersection_ratio,
       rel.edge_id AS evidence_edge_id
```

```cypher
UNWIND $basin_ids AS bid
MATCH (b:Basin {basin_id: bid, graph_version: $graph_version})
MATCH p=(b)-[:FLOWS_TO*1..3]->(d:Basin)
WHERE all(n IN nodes(p) WHERE n.graph_version = $graph_version)
  AND all(e IN relationships(p) WHERE e.graph_version = $graph_version)
RETURN b.basin_id AS source_basin_id, d.basin_id AS target_basin_id,
       min(length(p)) AS min_hops
```

`1..3` chỉ là giới hạn traversal thử nghiệm cho MVP, phải được cấu hình/kiểm chứng; không đại diện khoảng cách hay thời gian truyền lũ. Lưu evidence path chọn deterministically (min hops rồi edge IDs), giới hạn số path và đánh dấu truncation. Không lan truyền ngược chiều, không recursive propagation từ một downstream potential như thể nó là hazard mới.

Có thể cache tập quan hệ `(graph_version, source_basin_id, traversal_policy_id)` trong worker RAM hoặc materialize một mapping dataset Silver nếu benchmark cho thấy cần. Đây là cache quan hệ tĩnh, không phải cache risk score. Khi graph version đổi thì invalidate. Không thêm DB riêng. Query KG on-demand vẫn hỗ trợ hiển thị path chi tiết, nhưng kết quả phải khớp graph version của release, hoặc báo không thể tái tạo.

## 5. Từ assessment đến impact: quy tắc nghiệp vụ

### 5.1. Assessment resolver

1. Đọc phiên primary assessment đã publish (CURRENT/PROJECTED) và summary theo đúng policy window. 3h mặc định; MAX_PRIORITY chỉ dùng khi đã hiệu chỉnh.
2. Chọn revision hợp lệ theo exact context, source versions, target_time, as_of_time và freshness; không trộn replay/experiment vào LIVE.
3. Với provisional, chỉ dùng khi base_assessment_id thuộc primary đã chọn, target khớp, forecast chưa hết hạn, coverage/quality đạt và policy cho phép. Provisional chưa có threshold kiểm chứng chỉ hiển thị tín hiệu, không tự tạo quyết định loại cạnh chính thức.
4. Lưu primary và provisional riêng; effective level có thể nâng mức chú ý theo policy đã khóa, không hạ primary. Không tăng mức hazard của basin hạ lưu chỉ vì có upstream candidate.
5. Chọn một effective summary mỗi basin × target trong release, ghi rõ source IDs và lý do. Xếp hạng primary theo tập hợp basin cùng context, không lấy thứ hạng cũ như probability.

Phân biệt `priority_level` (nghiệp vụ), `data_status` (OK/PARTIAL/STALE/NO_DATA) và `quality_status` (passed/warning theo DQ framework). NO_DATA là trạng thái riêng; NOT_FLAGGED/PARTIAL không phải xác nhận an toàn.

### 5.2. Loại tác động và giới hạn

| impact_type | Điều kiện | Output MVP |
|---|---|---|
| DIRECT_EXPOSURE | Road giao cắt hoặc facility nằm trong basin được gắn cờ | Phơi nhiễm; direct flag hợp lệ kích hoạt hard exclusion cho road edge |
| DOWNSTREAM_POTENTIAL | Target basin/đối tượng có quan hệ downstream | Cần rà soát, không kết luận ngập; mặc định không tự loại cạnh |
| ACCESSIBILITY_IMPACT | Kết quả network analysis cho thấy khả năng tiếp cận suy giảm | P1; chỉ tính khi có road graph và rule rõ ràng |
| CONFIRMED_IMPACT | Bằng chứng thực tế đúng entity, thời gian, nguồn | Lưu evidence; không suy diễn từ SCS–CN hoặc quan hệ graph |

Ví dụ A PRIORITY_REVIEW và FLOWS_TO B → C. B/C được gắn nhãn downstream potential tại mốc đánh giá A, không phải dự đoán lũ đến B/C tại đúng giờ đó. Các road/facility thuộc B/C có thể liệt kê để rà soát, nhưng không mặc định loại toàn bộ. Nếu B cũng có hazard của chính nó, direct exposure của B được tính độc lập. Bảo toàn cả hai loại evidence.

### 5.3. Impact aggregation và routing eligibility

MVP dùng categorical severity: `NOT_FLAGGED < MONITOR < PRIORITY_REVIEW`. Lấy MAX mức hợp lệ từ direct contributions, không cộng nhiều basin hay coi ratio là xác suất. Có thể giữ `risk_index` 0/0.5/1 **chỉ để hiển thị/xếp ưu tiên minh họa**, không dùng trong cost. Downstream potential giữ riêng. Unknown input không bị xóa khi đã có cờ từ nguồn khác.

**Routing policy — `strict_basin_exclusion_v1`:** Hard exclusion là yêu cầu đã chốt; lựa chọn bảo thủ cho MVP là ánh xạ “basin có nguy cơ” thành `MONITOR` hoặc `PRIORITY_REVIEW` trong `effective_priority` (3h mặc định, MAX_PRIORITY chỉ sau hiệu chỉnh). Mọi directed road edge có giao cắt không gian hợp lệ với ít nhất một basin như vậy bị loại khỏi graph ứng viên, không tăng trọng số rồi vẫn cho phép đi qua. `NOT_FLAGGED` chỉ đủ điều kiện khi dữ liệu/mapping đầy đủ và còn hiệu lực; `NO_DATA`, `STALE`, `PARTIAL` không đủ để xác nhận không có cờ thì loại theo chính sách strict. Bằng chứng đóng đường còn hiệu lực cũng loại cạnh. Downstream potential đơn thuần không phải hazard của basin đích, không tự loại road hạ lưu nếu basin đích chưa được gắn cờ và không có bằng chứng đóng đường. Đây là chính sách tránh vùng nguy cơ của đồ án, không phải xác nhận ngập/đường bị đóng ngoài thực tế. Không tự mở lại cạnh vì thiếu dữ liệu hoặc forecast giảm. Không có đường hợp lệ thì trả `NO_ROUTE`/`NO_RELIABLE_ROUTE`, không fallback sang đường bị loại. Baseline không áp dụng lớp cấm do mô hình, chỉ để đối chiếu và vẫn tôn trọng đóng đường xác nhận, hướng đi/access.

| Điều kiện theo thứ tự ưu tiên | `routing_status` | `is_routing_excluded` |
|---|---|---|
| Evidence đóng đường còn hiệu lực | EXCLUDED_CONFIRMED_CLOSURE | true |
| Bất kỳ direct basin nào có effective_priority MONITOR/PRIORITY_REVIEW đủ điều kiện | EXCLUDED_RISK | true |
| Không có cờ hợp lệ nhưng input/mapping thiếu, stale, chưa kiểm chứng hoặc PARTIAL | EXCLUDED_UNKNOWN | true |
| Tất cả direct basin NOT_FLAGGED, mapping/coverage/freshness đầy đủ | ELIGIBLE | false |

Không có giao cắt chỉ được coi ELIGIBLE nếu mapping đã hoàn tất, cạnh thuộc scope được đánh giá và có căn cứ coverage; cạnh ngoài vùng đánh giá là UNKNOWN. Dùng geometry intersection/đoạn giao cắt đã xác minh (bao gồm đoạn đi qua rất ngắn, không bỏ chỉ vì tỷ lệ nhỏ); chỉ tiếp xúc biên xử lý theo spatial policy versioned, mặc định bảo thủ. Nếu một đường đi qua basin nguy cơ, loại **toàn bộ edge định tuyến tương ứng**; có thể split geometry ở boundary khi build static graph để tăng độ chính xác, bảo toàn directed connectivity và version. Nếu nhiều basin giao một edge, OR các cờ loại; chỉ mở lại khi tất cả cờ hết và coverage hợp lệ. Không suy ra `passable=true` từ ELIGIBLE.

```text
risk_excluded(e,t) = any(direct basin has eligible flagged assessment at t)
excluded(e,t) = confirmed_closed OR risk_excluded OR unknown_under_strict_policy
candidate_cost(e,t) = base_cost(e) if not excluded(e,t) else OMIT_EDGE
```

Lưu `routing_policy_id`, `impact_policy_id`, `blocking_basin_ids`, `reason_codes` và closure evidence. `is_confirmed_closed` độc lập với `is_routing_excluded`; cờ mô hình không được ghi thành confirmed closure.

## 6. Thiết kế Gold: danh mục và quan hệ bảng

```mermaid
erDiagram
    BASIN_FLOOD_ASSESSMENT ||--o{ BASIN_ASSESSMENT_SUMMARY : selected_in
    BASIN_STREAMING_ASSESSMENT ||--o{ BASIN_EFFECTIVE_ASSESSMENT : optional_ref
    BASIN_ASSESSMENT_SUMMARY ||--o{ BASIN_EFFECTIVE_ASSESSMENT : primary_ref
    RELEASE ||--|{ BASIN_EFFECTIVE_ASSESSMENT : covers
    BASIN_EFFECTIVE_ASSESSMENT ||--o{ IMPACT_CONTRIBUTION : source
    RELEASE ||--o{ IMPACT_CONTRIBUTION : contains
    RELEASE ||--o{ BASIN_IMPACT : contains
    RELEASE ||--o{ ROAD_SEGMENT_IMPACT : contains
    RELEASE ||--o{ FACILITY_IMPACT : contains
```

Quan hệ summary–detail thực tế có thể nhiều child IDs; sơ đồ chỉ minh họa lineage. Khóa duy nhất/FK là logical contract, Iceberg không tự thực thi PK/FK. Kiểm tra bằng writer + DQ tests. Dùng `road_edge_id` dù logical table tên `road_segment_impact` theo plan trước.

| Dataset | Grain (business key) | Vai trò |
|---|---|---|
| `gold.basin_flood_assessment` | basin/version × type × as_of × target × window × config × revision | Detail primary CURRENT/PROJECTED |
| `gold.basin_assessment_summary` | basin/version × type × as_of × target × policy × config × revision | Summary chọn window, rank |
| `gold.basin_streaming_assessment` | basin/version × as_of × target × window × config × revision | Provisional detail, base + expiry |
| `gold.basin_effective_assessment` | release_id × basin_id/version × target_time | Kết quả đã resolve cho dashboard/impact |
| `gold.impact_contribution` | release_id × source_basin/version × target_type/id/version × impact_type × target_time | Evidence nguồn đóng góp |
| `gold.basin_impact` | release_id × target_basin_id/version × target_time | Downstream potential tổng hợp |
| `gold.road_segment_impact` | release_id × road_edge_id/version × target_time | Trạng thái phơi nhiễm và quyết định loại cạnh đường |
| `gold.facility_impact` | release_id × facility_id/version × target_time | Phơi nhiễm cơ sở |
| `meta.risk_release_manifest` | release_id | Publication gate, input/output refs, coverage |

`gold.basin_forcing` và `gold.basin_exposure_snapshot` có thể tái sử dụng nếu contract đúng phương pháp mới. Không nhân đôi forcing từ Silver nếu không có nhu cầu. `gold.model_evaluation` cập nhật model variant, parameter refs theo SCS–CN, không đưa discharge metric thiếu cơ sở vào. `gold.evacuation_route` chỉ tùy chọn lưu audit/demo, không bắt buộc lưu mọi request.

### 6.1. Quy ước schema

Kiểu dưới đây là logical Iceberg types: `string`, `int`, `long`, `double`, `boolean`, `timestamptz` (UTC), `list<T>`. Map `timestamptz` sang kiểu Trino/engine tương thích. `?` nullable; trường còn lại required trừ khi có chú thích. Các bảng output thêm `pipeline_run_id`, `quality_status`, `computed_at`, `schema_version`. Lưu tham số và input snapshot đầy đủ qua `meta.parameter_sets`, `meta.table_snapshot_ref`, `meta.lineage_edges`. Không tự tạo giá trị default cho input thiếu.

### 6.2. `gold.basin_flood_assessment` (primary detail)

| Nhóm | Fields | Diễn giải |
|---|---|---|
| Identity | `assessment_id:string`, `assessment_run_id:string`, `basin_id:string`, `basin_version:string`, `scenario_id:string`, `assessment_type:string`, `configuration_id:string`, `assessment_revision:int`, `supersedes_id:string?` | CURRENT/PROJECTED; ID xác định từ natural key và input digest |
| Time | `as_of_time:timestamptz`, `target_time:timestamptz`, `window_start:timestamptz`, `window_end:timestamptz`, `window_hours:int`, `observation_cutoff:timestamptz?`, `forecast_lead_minutes:int?`, `published_at:timestamptz?` | Publish primary độc lập; không đồng nghĩa release đã ready |
| Storm/CN | `rain_event_id:string?`, `storm_state_id:string?`, `cn_base:double?`, `cn_selected:double?`, `arc_class:string?`, `soil_moisture_at_event_start:double?`, `cn_fallback:boolean`, `rain_event_accum_mm:double?`, `excess_event_accum_mm:double?` | Nếu window cắt nhiều đợt, refs của tất cả đợt qua lineage, không giả một CN đại diện cả window |
| Signals | `rainfall_mm:double?`, `excess_rainfall_mm:double?`, `runoff_mm:double?`, `excess_threshold_mm:double?`, `runoff_threshold_mm:double?`, `excess_ratio:double?`, `runoff_ratio:double?`, `ranking_ratio:double?` | E và R cùng window; ngưỡng dương theo config/source |
| Output | `priority_level:string`, `priority_rank:int?`, `reason_codes:list<string>`, `data_status:string`, `threshold_version:string`, `parameter_set_id:string` | Rank theo context, NO_DATA không rank |
| Provenance | `precipitation_source_refs:list<string>`, `runoff_source_refs:list<string>`, `soil_moisture_source_ref:string?`, `precipitation_coverage:double?`, `runoff_coverage:double?`, `source_freshness_seconds:long?`, `input_digest:string` | Ref tới source/revision + Meta; coverage thời gian/không gian chi tiết theo contract |

`gold.basin_streaming_assessment` dùng phần detail tương thích và thêm `base_assessment_id:string`, `forecast_revision_ids:list<string>`, `monitoring_session_id:string`, `expires_at:timestamptz`, `sampling_policy_id:string`, `source_mix:string`, `eligible_for_escalation:boolean`. Không ghi đè primary.

### 6.3. `gold.basin_assessment_summary` và `gold.basin_effective_assessment`

Summary theo grain bảng danh mục, gồm `summary_id`, `assessment_run_id`, `basin_id`, `basin_version`, `scenario_id`, `assessment_type`, `as_of_time`, `target_time`, `configuration_id`, `aggregation_policy_id`, `summary_revision`, `selected_assessment_id?`, `child_assessment_ids:list<string>`, `trigger_window_hours:int?`, `priority_level`, `ranking_ratio?`, `priority_rank?`, `data_status`, `reason_codes`, `published_at?`. Các mốc/cửa sổ thiếu vẫn có state NO_DATA để biết coverage.

| Field effective | Type | Ý nghĩa |
|---|---|---|
| release_id, basin_id, basin_version | string | Khóa release và basin |
| target_time | timestamptz | Mốc đánh giá; giữ đúng target nguồn |
| primary_summary_id, primary_assessment_id | string? | Tham chiếu primary đã chọn |
| provisional_assessment_id | string? | Tham chiếu provisional nếu có |
| primary_as_of_time, provisional_as_of_time | timestamptz? | Thời điểm từng assessment, không giả đồng nhất |
| primary_priority, provisional_priority | string? | Hai trạng thái tách riêng |
| effective_priority | string | Policy đã resolve, NO_DATA nếu không đủ |
| effective_data_status | string | OK/PARTIAL/STALE/NO_DATA |
| trigger_window_hours | int? | Cửa sổ selected |
| is_provisional | boolean | Có dùng provisional để nâng mức |
| expires_at | timestamptz? | Hạn của contribution provisional |
| resolver_policy_id, reason_codes | string, list<string> | Policy/lý do |
| effective_input_digest | string | Để diff chính xác cả thay đổi score/evidence |

Không cần ép current target của mọi basin giống nhau nếu coverage khác; release phải khai báo grid phục vụ, target thiếu đúng grid được biểu diễn NO_DATA. Nếu UI cần một mốc CURRENT chung, chọn mốc căn chỉnh có coverage theo policy; không trộn các mốc quan trắc khác nhau vào một bản đồ mà không gắn timestamp. Provisional hết hạn kích hoạt rebuild; API cũng kiểm tra expiry trước khi trả kết quả live, không phụ thuộc scheduler chạy đúng giây.

### 6.4. `gold.impact_contribution`

| Field | Type | Ý nghĩa |
|---|---|---|
| contribution_id, release_id, impact_run_id | string | ID hash của grain + policy; phiên tính |
| source_basin_id, source_basin_version | string | Basin gây contribution |
| target_entity_type, target_entity_id, target_entity_version | string | BASIN / ROAD_EDGE / FACILITY (mở rộng SETTLEMENT) |
| target_time | timestamptz | Mốc source assessment, không phải ETA lũ |
| impact_type | string | Loại impact mục 5.2 |
| primary_assessment_id, provisional_assessment_id | string? | Dẫn tới evidence assessment |
| source_priority, data_status | string | Trạng thái của basin và input |
| risk_index | double? | Chỉ số heuristic; null nếu không xác định hoặc downstream informational |
| eligible_for_exclusion | boolean | True nếu direct exposure từ basin gắn cờ đủ điều kiện; downstream mặc định false |
| intersection_ratio, length_inside_m | double? | Evidence spatial đối với road |
| hop_count | int? | Khoảng cách topology, không phải thời gian truyền |
| evidence_edge_ids | list<string> | Path/edge refs, không lưu mọi path |
| graph_version, impact_policy_id | string | Phiên quan hệ và quy tắc |
| reason_codes | list<string> | Lý do/unknown/truncation |

Nếu nhiều path dẫn đến cùng target từ cùng basin, chọn evidence path đại diện một cách xác định và dedup grain. Có thể lưu thêm evidence refs nếu cần, không nhân score theo số path. Contribution chứa cảnh báo và unknown cần giải thích; absence chỉ có ý nghĩa khi coverage rõ ràng.

### 6.5. Các bảng tổng hợp impact

**`gold.road_segment_impact`** — output chính của routing:

| Field | Type | Ý nghĩa |
|---|---|---|
| release_id, impact_run_id | string | Context |
| road_edge_id, road_version, graph_version | string | Join đúng cạnh Silver |
| target_time | timestamptz | Mốc risk được đánh giá |
| impact_status | string | NOT_FLAGGED / MONITOR / PRIORITY_REVIEW / UNKNOWN / CONFIRMED_CLOSED |
| risk_index | double? | MAX direct contribution, không phải probability |
| routing_status | string | ELIGIBLE / EXCLUDED_RISK / EXCLUDED_UNKNOWN / EXCLUDED_CONFIRMED_CLOSURE |
| is_routing_excluded | boolean | Quyết định hard exclusion theo policy, không phải xác nhận đường đóng |
| blocking_basin_ids | list<string> | Các basin trực tiếp kích hoạt loại cạnh do nguy cơ |
| routing_policy_id, impact_policy_id | string | Version rule |
| contributing_basin_ids | list<string> | Basin đóng góp được chọn |
| contribution_count | int | Số contribution unique |
| has_unknown_input | boolean | Có basin/mapping thiếu dữ liệu |
| is_confirmed_closed | boolean | Có evidence đóng đường còn hiệu lực hay không; false không xác nhận mở |
| closure_evidence_ref | string? | Bằng chứng cụ thể, có thời hạn/nguồn |
| data_status | string | Coverage/freshness |
| reason_codes | list<string> | Giải thích |

MVP chọn **dense output cho road impact** trong phạm vi road graph và các target phục vụ, kể cả UNKNOWN hoặc NOT_FLAGGED. Cách này đơn giản hóa join routing và thu hồi cảnh báo, tránh nhầm missing=0. Chỉ materialize contribution thưa. Nếu số road edges lớn vượt benchmark, đổi sang sparse impact + bảng coverage theo scope/version/target, yêu cầu resolver tái dựng được trạng thái của mọi cạnh; không mặc định absent=normal. Không lưu geometry lặp trong Gold.

**`gold.facility_impact`**: `release_id`, `impact_run_id`, `facility_id`, `facility_version`, `target_time`, `graph_version`, `impact_status`, `risk_index?`, `contributing_basin_ids`, `impact_types:list<string>`, `has_unknown_input`, `data_status`, `reason_codes`, `impact_policy_id`. Có thể dense cho danh mục cơ sở nhỏ; nếu sparse phải có coverage. Accessibility đánh giá riêng khi có network analysis; không đồng nghĩa facility bị hư hỏng.

**`gold.basin_impact`**: `release_id`, `impact_run_id`, `target_basin_id`, `basin_version`, `target_time`, `graph_version`, `impact_types:list<string>`, `upstream_source_basin_ids`, `min_hop_count?`, `potential_downstream:boolean`, `has_unknown_input`, `data_status`, `reason_codes`, `impact_policy_id`. Tách khỏi hazard của target basin, không ghi đè SCS–CN. Có thể lưu dense 179 basin × target để hiển thị rõ trạng thái.

Khu dân cư/xã và population: mở rộng `gold.impact_contribution` target type và summary `gold.admin_exposure` khi có mapping đáng tin. Thống kê population là số người sống trong vùng được gắn cờ, không phải số người thực sự bị ảnh hưởng. Khử trùng lặp theo grid/cell hoặc overlap-weighting; không cộng tổng dân số lặp từ nhiều contribution.

## 7. Publication manifest và tính nhất quán nhiều bảng

Iceberg commit atomic ở cấp từng bảng, không giả định transaction đồng thời trên nhiều bảng. Vì vậy cần một publication manifest trong Iceberg Meta làm **điểm công bố duy nhất**. Đây không phải database serving mới.

### 7.1. `meta.risk_release_manifest`

| Field | Type | Ý nghĩa |
|---|---|---|
| release_id | string | ID bất biến, hash từ scope + input digest + policies + grid |
| scope_id, scenario_id, product_view | string | LIVE/replay/what-if và phạm vi |
| generation | long | Thứ tự công bố live tăng dần do single publisher cấp |
| release_as_of_time | timestamptz | Cutoff phát hành logic |
| assessment_run_ids | list<string> | Các primary/provisional runs được sử dụng |
| impact_run_id, pipeline_run_id | string | Audit |
| parent_release_id | string? | Phiên trước để giải thích diff |
| graph_version, basin_version, road_version, facility_version | string | Versions bắt buộc |
| resolver_policy_id, impact_policy_id, routing_policy_id | string | Policy versions |
| target_times | list<timestamptz> | Grid phục vụ |
| expected_basin_count, expected_road_count, expected_facility_count | long | Denominator theo graph version |
| coverage_summary_json | string | Expected/actual row counts theo target, unknown counts, mapping coverage |
| input_digest | string | Hash input refs + policies; retry key |
| output_snapshot_refs_json | string | Danh sách table_name + iceberg_snapshot_id + row_count; ref Meta |
| status | string | PUBLISHED đối với manifest cuối; trạng thái BUILDING/FAILED theo pipeline_runs |
| published_at | timestamptz | Mốc publish thật |
| freshness_deadline | timestamptz? | Giới hạn sử dụng live theo policy; kiểm tra cả expiry từng record |

MVP: chỉ append row manifest PUBLISHED sau khi mọi bảng đã commit và DQ đạt. Nếu lỗi, không có manifest PUBLISHED; trạng thái attempt ở `meta.pipeline_runs` và DQ/lineage. Các rows đã ghi dở vẫn invisible với API vì không được join qua release đã publish. Có thể dọn orphan release sau grace period và audit, không xóa published history tùy tiện.

### 7.2. Quy trình publish

1. Chọn input refs chính xác (assessment snapshots và IDs, graph READY, Silver versions), xây immutable plan + input_digest.
2. Tính effective và impact; ghi idempotent các bảng Gold theo release_id. Retry cùng input dùng cùng release_id; replace/upsert chỉ trong release chưa publish, không sửa release đã publish.
3. Kiểm tra logical keys, coverage, row counts, FK/evidence và rule; ghi `meta.table_snapshot_ref`, `meta.quality_results`, `meta.lineage_edges`.
4. Single publisher đọc latest LIVE generation. Nếu input đã stale/superseded trong lúc compute thì không promote vào LIVE; lưu lịch sử riêng nếu cần. So sánh cutoff/revisions được chọn, không chỉ thứ tự event arrival. Serialize batch và stream promotion (cùng một DAG hoặc một publisher worker duy nhất; không để Spark và Airflow độc lập promote).
5. Append manifest PUBLISHED với generation kế tiếp; kiểm tra lại commit thành công. Nếu commit response mất, tra release_id trước khi retry; tránh duplicate manifest.
6. Sau manifest mới emit `flood.risk_release.published`. Event mất không làm mất output: reconciliation đọc manifest đã publish. Không phát SSE từ bước assessment chưa hoàn thành impact.

Không cần con trỏ mutable hay PostgreSQL. Query latest bằng release manifest; giữ `generation` monotonic theo scope/scenario/product_view; ở MVP một worker publish và kiểm tra uniqueness. Trino có thể đọc output theo release_id vì output published bất biến, và dùng pinned table snapshots để audit/replay khi cần. Retention phải bảo đảm snapshot refs và dữ liệu historical còn truy cập được theo SLA, tránh expire các snapshot đang được giữ cho replay. Không đồng nhất thời gian retention snapshot vật lý với retention rows nghiệp vụ.

## 8. Orchestration: tự động chạy khi assessment thay đổi

```mermaid
sequenceDiagram
    participant A as Assessment pipeline
    participant I as Iceberg Gold
    participant O as Airflow impact DAG
    participant K as Neo4j
    participant M as Meta manifest
    participant F as FastAPI/Trino
    A->>I: Commit + DQ primary/provisional
    A-->>O: Assessment updated (wake-up)
    O->>I: Read eligible latest inputs
    O->>K: Query graph version + related entities
    K-->>O: Relationship evidence
    O->>I: Write effective + contribution + impact
    O->>O: Validate coverage / lineage
    O->>M: Publish complete release
    F->>M: Resolve latest published release
    F->>I: Query by release_id and target_time
```

### 8.1. Trigger contract

- Primary assessment publish khi GSMaP NOW/IFS revision hợp lệ thay đổi output, kể cả current hay projected thay đổi.
- Streaming assessment publish khi có forecast revision thực sự mới hoặc rebase; cùng contract logical event `flood.assessment.updated`.
- Các trigger khác: graph version mới READY, policy change, expiry/freshness transition, source correction, closure evidence update. Không cần chờ thời tiết mới để thu hồi provisional hết hạn.
- Event là wake-up, không phải nguồn sự thật. Airflow reconcile theo committed input/manifest. Nếu chưa tích hợp Kafka, dùng Airflow asset event hoặc dependency trigger; scheduled reconciliation vẫn cần. Không yêu cầu streaming để hoàn thành batch MVP.

```json
{
  "event_type": "flood.assessment.updated",
  "event_id": "hash-of-assessment-run-and-revision",
  "assessment_run_id": "AR_1600",
  "scenario_id": "LIVE",
  "as_of_time": "2026-12-06T09:00:00Z",
  "assessment_type": "PROJECTED",
  "changed_basin_ids": ["A", "B"],
  "changed_target_times": ["2026-12-06T10:00:00Z"],
  "input_ref": {"table": "gold.basin_assessment_summary", "snapshot_id": 12345},
  "published_at": "2026-12-06T09:01:00Z"
}
```

Event minh họa; không nhét mọi road/geometry vào event/XCom. Danh sách changed IDs chỉ là hint để tối ưu; reconcile vẫn xác minh input thật. Nếu không có changed IDs, full recompute. Dedup dựa vào input_digest/release_id, không chỉ Kafka offset. Event duplicate, trễ, đảo thứ tự không được làm live rollback.

### 8.2. DAG đề xuất `gold_impact_and_publish`

| Task | Input → Output | Điều kiện thành công |
|---|---|---|
| `discover_pending` | Published assessments + graph + policy + latest release → build request | Skip nếu digest không đổi và chưa có expiry/coverage transition |
| `pin_inputs` | Build request → input refs | Versions READY, scenario/time hợp lệ |
| `resolve_assessment` | Primary/provisional → effective state | Một row/basin/target, explicit missing |
| `query_kg_relations` | Basin IDs + graph version → relation refs | Batch, evidence đúng version; no silent empty on failure |
| `calculate_contributions` | Effective + relationships → contribution | No duplicate; direct/downstream tách |
| `aggregate_impacts` | Contribution + reference catalog → basin/road/facility state | MAX severity, OR hard exclusion, unknown flags, closure evidence, dense coverage |
| `commit_gold` | Output files → Iceberg | Idempotent theo release_id |
| `validate_and_audit` | Gold output + Meta → publish decision | DQ và lineage đầy đủ |
| `publish_release` | Approved release → manifest | Single writer, supersession guard |
| `notify` | Manifest → event hoặc API polling visibility | Chỉ notify published release |

Cấu hình khởi đầu: `max_active_runs=1` cho publisher DAG; scheduler/asset wakes và reconciliation định kỳ (ví dụ 1–5 phút trong demo, đo overhead), catchup theo chính sách riêng. Lỗi Neo4j/Trino/MinIO là operational failure: retry, không biến thành tập impact rỗng hoặc DQ rejection giả. Backfill/replay chạy scope riêng, không promote LIVE. Không sửa acquisition watermark GSMaP khi fallback/impact lỗi.

### 8.3. Full recompute trước, incremental sau

Với 179 basin, MVP full recompute toàn bộ effective state và impact của một release (cả current và horizon). Query relation set một lần mỗi basin/version, tái dùng cho các target. Compute batch/vectorized join; không chạy 179 × 7 × 3 truy vấn KG. Khi risk hoặc evidence thay đổi, rebuild complete state. Khi không đổi digest, skip; nếu time grid/expiry thay đổi thì vẫn cần release mới.

Incremental P1/P2: diff theo `(basin_id, target_time)` và effective_input_digest giữa release cũ/mới; lấy union target bị ảnh hưởng từ contribution cũ và mới. Recompute MAX severity và OR exclusion từ **mọi contribution còn hiệu lực** của target, không chỉ phần thay đổi. Xóa contribution hết hiệu lực khỏi state release mới, không xóa historical rows. Nếu graph/policy đổi hoặc diff không đủ, full recompute. Output vẫn là logical complete release; không ghép delta tùy tiện ở dashboard. Coalesce nhiều event trong một khoảng ngắn nếu cần, không bỏ qua cập nhật critical đã công bố; benchmark trước.

## 9. Ví dụ xử lý tăng/giảm nguy cơ

Ví dụ giả lập tại target 17:00, road R01 giao cắt A và B; H01 trong A, B là downstream của A. Score quy ước chỉ minh họa.

| Release (as_of) | A | B | R01 direct index (minh họa) | H01 | Downstream từ A | Routing R01 |
|---|---|---|---:|---|---|---|
| S1 (16:00) | PRIORITY_REVIEW | MONITOR | max(1,0.5)=1 | PRIORITY_REVIEW | B cần rà soát | EXCLUDED_RISK |
| S2 (16:10) | MONITOR | PRIORITY_REVIEW | max(0.5,1)=1 | MONITOR | B cần rà soát | EXCLUDED_RISK |
| S3 (16:30) | NOT_FLAGGED | PRIORITY_REVIEW | 1 | NOT_FLAGGED | Thu hồi contribution A | EXCLUDED_RISK |
| S4 (17:00) | NOT_FLAGGED | NOT_FLAGGED | 0 nếu đủ coverage | NOT_FLAGGED | Không còn cờ từ A | ELIGIBLE nếu coverage OK |
| S5 (17:10) | NO_DATA | NOT_FLAGGED | null/UNKNOWN nếu không có direct flag khác | UNKNOWN | Chưa đánh giá được | EXCLUDED_UNKNOWN |

S1–S5 là các revision lịch sử cho cùng target (ví dụ S5 là cập nhật hiện tại/reanalysis sau target; không còn là forecast tương lai). Bảng nhằm minh họa retract, không phải lịch vận hành thực tế. Với S2, nếu chỉ OpenWeather cho thấy A giảm thì không được hạ primary; ví dụ giả định primary đã xác nhận MONITOR. Nếu A unknown và B vẫn PRIORITY_REVIEW thì R01 giữ EXCLUDED_RISK kèm `has_unknown_input=true`. Không xóa risk B khi A hết cờ.

## 10. Dashboard query trực tiếp Gold qua Trino

### 10.1. API contract

| Endpoint đề xuất | Đọc dữ liệu |
|---|---|
| `GET /api/v1/risk/releases/latest?scope_id=son_la&scenario_id=LIVE&product_view=operational` | Manifest latest; release_id, generation, timestamps, coverage, target grid |
| `GET /api/v1/map/basin-risk?release_id=...&target_time=...` | effective + basin impact + dim_basin geometry |
| `GET /api/v1/map/road-risk?release_id=...&target_time=...&bbox=...` | road impact + road edges cùng version |
| `GET /api/v1/map/facility-risk?release_id=...&target_time=...` | facility impact + dimension |
| `GET /api/v1/basins/{id}?release_id=...&target_time=...` | effective → primary/stream detail theo ID, window chart |
| `GET /api/v1/impact/{type}/{id}?release_id=...&target_time=...` | contribution và summary, evidence refs |
| `GET /api/v1/graph/subgraph?...` | Neo4j version từ release hoặc lưu evidence path nếu không còn graph version |
| `POST /api/v1/routing/compare` | road graph + road impact cùng release; on-demand baseline/candidate |
| `GET /api/v1/stream/updates` | Optional SSE, chỉ phát release đã publish |

Frontend giữ release_id cố định cho tất cả request trong một lần render. Khi release mới xuất hiện, tải layers cần thiết rồi đổi UI cùng phiên; request cũ trả muộn không ghi đè mới. Timeline chỉ cho chọn target_times đã publish; 1h/3h/6h selector hiển thị detail, nhưng route mặc định dùng effective policy của release, không tự thay quyết định loại cạnh theo tab chart. Nếu cần routing theo window khác, tạo scenario/release tương ứng; không đổi policy on-demand mà chưa materialize impact.

### 10.2. SQL minh họa

Tên catalog `lakehouse` chỉ là placeholder; thay bằng catalog/schema thật. Dùng bind parameters trong backend, không nối chuỗi input người dùng vào SQL. Ví dụ `?` là placeholder của driver cần xác minh.

```sql
SELECT release_id, generation, release_as_of_time, published_at,
       target_times, graph_version, road_version, freshness_deadline
FROM lakehouse.meta.risk_release_manifest
WHERE scope_id = 'son_la'
  AND scenario_id = 'LIVE' AND product_view = 'operational'
  AND status = 'PUBLISHED'
ORDER BY generation DESC
LIMIT 1;
```

```sql
SELECT r.road_edge_id, r.road_version, r.geometry_wkb,
       i.target_time, i.impact_status, i.risk_index,
       i.routing_status, i.is_routing_excluded, i.blocking_basin_ids, i.has_unknown_input,
       i.is_confirmed_closed, i.data_status
FROM lakehouse.gold.road_segment_impact i
JOIN lakehouse.silver.dim_road_edge r
  ON i.road_edge_id = r.road_edge_id
 AND i.road_version = r.road_version
JOIN lakehouse.meta.risk_release_manifest m
  ON m.release_id = i.release_id AND m.status = 'PUBLISHED'
WHERE i.release_id = ? AND i.target_time = ?;
```

```sql
SELECT source_basin_id, impact_type, risk_index,
       primary_assessment_id, provisional_assessment_id,
       evidence_edge_ids, graph_version, reason_codes
FROM lakehouse.gold.impact_contribution
WHERE release_id = ? AND target_time = ?
  AND target_entity_type = 'ROAD_EDGE'
  AND target_entity_id = ? AND target_entity_version = ?;
```

Nếu dùng dense road state, DQ bắt buộc tất cả cạnh/target expected có row; route loader đối chiếu số lượng với dimension. Nếu thiếu bất ngờ sau publish, báo integrity error, không silently inner-join mất cạnh rồi tuyên bố không có đường. Geometry lấy từ Silver đúng version, serialize GeoJSON ở API; có thể tải geometry một lần theo version và cập nhật properties/risk nhẹ hơn. Với road layer lớn, bbox/pagination hoặc vector tiles sau benchmark. Không để browser query Trino/Neo4j trực tiếp.

### 10.3. Realtime delivery không thêm DB

MVP polling endpoint latest release mỗi 30–60 giây (UI cadence, không phải cadence khí tượng). Chỉ query các layers khi `release_id` thay đổi hoặc user đổi target. Optional SSE: FastAPI đọc manifest hoặc nhận publish event và gửi notification; client reconnect query latest, tránh mất notification. API dùng HTTP ETag/release_id nếu cần. Không query KG ở mỗi refresh.

Nếu release mới đang BUILDING/FAILED, vẫn hiển thị release cũ với `published_at`, coverage, age và stale warning. Nếu hết freshness/expiry: không coi cũ là live; với quyết định loại cạnh dựa trên provisional đã hết hạn, MVP yêu cầu rebuild release hoặc không cung cấp route live dựa vào release đó (có thể hiển thị historical), thay vì thay lẻ trạng thái loại cạnh khiến bản đồ lệch routing. Nếu chưa có release nào, trả NO_DATA/503 theo API contract. Cache RAM chỉ tùy chọn benchmark, không nằm trong MVP bắt buộc; mất cache không mất data.

## 11. Risk-aware routing — hard exclusion

Routing engine đọc bulk `gold.road_segment_impact` qua Trino, join road graph Silver theo `road_edge_id`, `road_version`, pin `release_id`, `target_time` và graph version. Không query Trino cho từng cạnh khi chạy Dijkstra/A*. Có thể giữ static graph trong RAM theo version; tạo filtered graph/view per request, không sửa graph chung hoặc ghi đè Gold. Dashboard chỉ hiển thị kết quả backend.

**Routing policy — `strict_basin_exclusion_v1`:** Hard exclusion là yêu cầu đã chốt; lựa chọn bảo thủ cho MVP là ánh xạ “basin có nguy cơ” thành `MONITOR` hoặc `PRIORITY_REVIEW` trong `effective_priority` (3h mặc định, MAX_PRIORITY chỉ sau hiệu chỉnh). Mọi directed road edge có giao cắt không gian hợp lệ với ít nhất một basin như vậy bị loại khỏi graph ứng viên, không tăng trọng số rồi vẫn cho phép đi qua. `NOT_FLAGGED` chỉ đủ điều kiện khi dữ liệu/mapping đầy đủ và còn hiệu lực; `NO_DATA`, `STALE`, `PARTIAL` không đủ để xác nhận không có cờ thì loại theo chính sách strict. Bằng chứng đóng đường còn hiệu lực cũng loại cạnh. Downstream potential đơn thuần không phải hazard của basin đích, không tự loại road hạ lưu nếu basin đích chưa được gắn cờ và không có bằng chứng đóng đường. Đây là chính sách tránh vùng nguy cơ của đồ án, không phải xác nhận ngập/đường bị đóng ngoài thực tế. Không tự mở lại cạnh vì thiếu dữ liệu hoặc forecast giảm. Không có đường hợp lệ thì trả `NO_ROUTE`/`NO_RELIABLE_ROUTE`, không fallback sang đường bị loại. Baseline không áp dụng lớp cấm do mô hình, chỉ để đối chiếu và vẫn tôn trọng đóng đường xác nhận, hướng đi/access.

- **Baseline:** shortest/fastest theo `base_cost`, giữ confirmed closure và static access constraints, có thể đi qua edge bị loại do nguy cơ/unknown để minh họa trade-off; ghi rõ không phải đề xuất sơ tán.
- **CURRENT / SNAPSHOT:** chỉ giữ `routing_status=ELIGIBLE` tại target đã chọn, cost = length hoặc estimated travel time, không có lambda. Dijkstra/A* trên graph đã lọc.
- **CONSERVATIVE:** chọn trước departure và lookahead trong phạm vi forecast tới +6h; loại hợp của các edge bị loại tại mọi target cần thiết trong khoảng này (kể cả current anchor và các mốc bao phủ chuyến đi). Mốc hourly là discrete assessment, không chứng minh an toàn giữa mốc. Không nội suy hoặc bỏ qua target thiếu; kiểm tra coverage và freshness của toàn khoảng, nếu không đủ trả `NO_RELIABLE_ROUTE`. Nếu ETA vượt lookahead, mở rộng lookahead và tính lại nếu đủ dữ liệu; nếu ngoài +6h thì trả cảnh báo/không cung cấp candidate cho chuyến đi đó. Current/target snapshot chỉ là ảnh chụp một mốc, không phải route theo thời gian thực di chuyển.
- Tôn trọng one-way, directed edges, access, bridge/tunnel và connectivity; không nối đường chỉ vì geometry giao nhau. Snap trên graph phù hợp, không snap xuyên basin/đoạn bị loại để tạo đường giả. Nếu origin nằm trong vùng bị loại và không có cạnh hợp lệ để ra, trả `NO_ROUTE` với lý do, không tự nới policy. Đích cơ sở y tế/trường không mặc định là shelter xác nhận.
- Nếu mất cạnh hợp lệ vì nguy cơ: `NO_ROUTE`; nếu không thể xác định vì thiếu/expired coverage: `NO_RELIABLE_ROUTE`; phân biệt với disconnected baseline bằng reason codes. Không tự fallback, không vẽ đường thẳng. Nếu release mới, đánh dấu tuyến cũ outdated và cho tính lại theo release mới. Không xác nhận tuyến an toàn.

Request minh họa:

```json
{
  "release_id": "S001",
  "origin": {"node_id": "N001"},
  "destination": {"node_id": "N123"},
  "target_time": "2026-12-06T09:00:00Z",
  "departure_time": "2026-12-06T09:00:00Z",
  "mode": "CONSERVATIVE",
  "cost_mode": "TRAVEL_TIME",
  "routing_policy_id": "strict_basin_exclusion_v1",
  "lookahead_minutes": 60
}
```

Response gồm release_id, graph/road version, routing_policy_id, mode, target/lookahead, baseline/candidate status, ordered edge IDs, geometry, distance, estimated travel time, base cost, excluded edge counts/reasons, blocking basin IDs, coverage/freshness và warnings. Candidate tuyệt đối không chứa edge bị loại trong context đã chọn. Không dùng weighted cost hoặc penalty. Gold lưu quyết định trên edge; không lưu mọi cặp O-D. Time-dependent routing để sau MVP, cần kiểm chứng temporal model.

## 12. Lưu trữ vật lý, retention và hiệu năng

- Iceberg partition khởi đầu theo `days(as_of_time)` cho assessment detail và `days(release_as_of_time)` cho impact output nếu bổ sung cột denormalized này từ manifest/build plan. Không partition mỗi basin/road/minute/release_id (nhiều partition nhỏ). Sort/cluster theo release_id, target_time, entity_id nếu engine hỗ trợ. Dùng UTC.
- Append historical versions; deterministic ID và idempotent write. Không dùng `is_current` update hàng loạt để làm duy nhất publish gate. View latest là logical view qua manifest.
- Estimate: 179 × 3 × 7 = 3.759 detail/run; nếu 48 run/ngày thì 180.432 detail/day, chưa tính revisions/streaming. Road dense = `N_road_edges × N_target × N_release`; 10.000 cạnh giả định × 7 × 48 = 3.360.000 road rows/day. Đây là lý do benchmark road output sớm; 179 basin không đủ để kết luận road table nhỏ.
- Contribution sparse, không tạo Cartesian product basin × tất cả road. Không lặp geometry trong mỗi forecast. Cần đo actual row bytes, file sizes, snapshot count, number of graph traversals, Trino query latency, memory route loader.
- Compaction/snapshot expiration/orphan cleanup theo policy bảo toàn release history và pinned refs còn cần replay. Bắt đầu với compaction khi small-file metrics vượt ngưỡng, không cam kết lịch trước benchmark. Retention streaming archive theo mục tiêu thực nghiệm. Không reset Raw hoặc backfill vô ích.
- Khi dense road history quá lớn, thiết kế sparse + coverage và materialize full logical state ở query/API; cần test equivalence trước migration. Không đánh đổi unknown semantics để tiết kiệm storage.

## 13. DQ, observability và recovery

Tái sử dụng `meta.pipeline_runs`, `meta.quality_results`, `meta.table_snapshot_ref`, `meta.lineage_edges`, `meta.parameter_sets`; quarantine theo framework đã thiết kế. `quality_status=passed|warning` với target row; reject row/object không được công bố như hợp lệ. `NO_DATA`/UNKNOWN nghiệp vụ là trạng thái output có chủ đích, không nhất thiết DQ fatal. Khi thiếu row vì reject phải biểu diễn missing/unknown đúng coverage trước publish hoặc block release theo policy.

| Kiểm tra | Hành động |
|---|---|
| Duplicate business key, mismatched graph/road/basin version | Fatal, block publish |
| Manifest row count/coverage không khớp, thiếu required output | Fatal hoặc explicit NO_DATA theo contract trước publish |
| Evidence edge/assessment ref không tồn tại | Block hoặc reject contribution theo policy, không giả empty relation |
| Nonfinite/negative base cost, score ngoài [0,1] khi hợp lệ | Reject/repair theo versioned policy; không publish routing sai |
| Direct flag còn hiệu lực nhưng road ELIGIBLE, hoặc excluded edge xuất hiện trong candidate | Fatal semantic test; không publish/trả candidate sai |
| Downstream potential bị gán confirmed closure hoặc hazard target | Fatal semantic test |
| Provisional expired hoặc base superseded | Không dùng escalation; rebuild release |
| Neo4j/Trino/MinIO timeout, worker crash | Retry operational, preserve previous release |
| Source outage / coverage thiếu | Degraded/unknown; không fill zero; nếu có fallback ghi source/config riêng |

Metric tối thiểu: assessment→impact lag, impact→publish lag, release age, target coverage, unknown road ratio, flagged count, changed contributions, KG query count/time, Trino p50/p95 map/route input latency, duplicate/retry counts, expired provisional count, snapshot/file count. Theo dõi Airflow UI và operational SQL views trước khi làm UI DataOps riêng.

Recovery runbook:

1. Impact run lỗi trước Gold commit: retry cùng pinned inputs hoặc rebuild request nếu graph/input đã superseded.
2. Commit một phần: không publish manifest; retry repair cùng release_id, không chạy lại weather ingest.
3. Manifest publish xong nhưng notification fail: reconcile latest manifest, phát lại idempotent; không tạo release mới chỉ vì event lỗi.
4. Graph version unavailable: không fallback sang graph version khác; rebuild từ Silver refs hoặc giữ previous release có warning.
5. Provider outage: use valid fallback theo phương pháp riêng hoặc explicit NO_DATA; historical replay để demo. Không advance watermark GSMaP vì nguồn khác đã có data.
6. Backfill/correction: append revision với scenario/cutoff đúng; không thay latest live bằng kết quả cũ đến trễ.

## 14. Migration từ contract cũ và tổ chức code

| Contract cũ | Xử lý đề xuất |
|---|---|
| `gold.hydro_state`, `gold.basin_edge_routing_parameter` | Deprecate khỏi active assessment; giữ lịch sử nếu đã tồn tại, không drop mù |
| `gold.hazard_assessment` | Thay active producer/consumer bằng `basin_flood_assessment` + summary/effective. Nếu cần compatibility view, chỉ map semantics tương thích; không map mưa dư sang q_proxy |
| `gold.road_disruption_scenario` | Thay bằng `road_segment_impact` versioned release. Deprecate `routing_penalty_multiplier`/`eligible_for_penalty` nếu đã tạo, không đổi nghĩa cột cũ; regenerate output theo policy/version mới. `passable` không tự suy từ risk; closure evidence riêng |
| `serving.basin_latest` | Không cần schema/database vật lý; optional SQL view qua published manifest/effective |
| KG AssessmentNode/DisruptionNode cũ | Nếu cần giữ làm projection, trỏ IDs mới và predicate rõ potential/confirmed; không cần sync mọi dynamic revision vào Neo4j |
| Web dashboard v2 API | Chuyển sang explicit release_id + target_time; giữ KG/routing/history/DataOps modules |
| Streaming controller | Giữ event/quota contract; SQLite persistent volume single-writer với transaction, quota ledger, restart/recovery theo plan streaming. Không dùng Gold làm transactional counter từng API request |

Cấu trúc đề xuất (map vào package thực tế, không tạo framework thứ hai):

```text
orchestration/
  assessment/             # SCS-CN, storm, multi-window, projected
  impact/
    models.py             # Pydantic/Arrow contracts
    resolver.py           # primary/provisional selection
    graph_repository.py   # versioned Neo4j queries
    relation_cache.py     # optional in-process
    contribution.py       # direct/downstream rules
    aggregation.py        # road/facility/basin state
    service.py            # orchestration entrypoint
  publication/
    release_manifest.py   # deterministic ID + input plan
    validator.py          # reuse orchestration/dq
    publisher.py          # single publisher / retry repair
  airflow/dags/
    gold_impact_and_publish.py
config/
  impact_policy.yaml
  routing_policy.yaml
  gold_publication.yaml
api/
  repositories/gold.py    # Trino SQL with pinned release
  repositories/graph.py
  routes/{risk,map,impact,graph,routing,events}.py
  routing/{graph_loader,edge_cost,shortest_path}.py
tests/
  unit/impact/
  unit/publication/
  integration/gold/
  integration/routing/
```

### 14.1. Config thử nghiệm

```yaml
assessment:
  windows_hours: [1, 3, 6]
  default_window_hours: 3
  forecast_max_hours: 6
  forecast_target_step_minutes: 60
impact:
  mode: full_recompute
  graph_max_downstream_hops: 3
  downstream_exclusion_enabled: false
  direct_severity_index: {NOT_FLAGGED: 0.0, MONITOR: 0.5, PRIORITY_REVIEW: 1.0}
  road_output_mode: dense
routing:
  policy_id: strict_basin_exclusion_v1
  excluded_priority_levels: [MONITOR, PRIORITY_REVIEW]
  unknown_policy: EXCLUDE
  confirmed_closure_policy: EXCLUDE
  cost_mode: TRAVEL_TIME
  allow_risk_fallback: false
publication:
  single_writer: true
  scenario_id: LIVE
  product_view: operational
  reconcile_interval_seconds: 120
api:
  latest_release_poll_seconds: 30
```

Các số trong YAML là seed config, không phải ngưỡng hiệu chỉnh. Freshness, coverage, traversal bounds, coverage strict/unknown, threshold E/R và storage retention cần chốt trong Phase 0/benchmark. Không gán chúng thành tham số thủy văn đã được kiểm chứng.

## 15. Kế hoạch triển khai (test-first)

| Phase | Công việc | Điều kiện nghiệm thu |
|---|---|---|
| P0 — Contract audit | Rà repo, map schema cũ/mới, chốt IDs/time/policy, đếm road edges | Migration plan không phá historical data; fixture và schema tests |
| P1 — KG reference | Xây graph READY từ Silver, constraints, batch traversal, evidence | Direct mapping khớp Silver; downstream đúng hướng/version; terminal/exit hợp lệ |
| P2 — Assessment Gold | Implement multi-window primary + summary, DQ, event | 179 basin × expected grid, NO_DATA rõ, idempotent publish, no leakage |
| P3 — Impact engine | Resolver, relation query, contribution, MAX aggregation | Không cần user click; tăng/giảm/unknown và multi-basin đúng; không giả ngập |
| P4 — Publication | Commit Gold + Meta, manifest, retry/reconcile | Crash từng bước không lộ partial release; late event không rollback LIVE |
| P5 — API + GIS + routing | Trino query explicit release, map layers, route engine | Dashboard/routing cùng release/version; closure và unknown đúng policy |
| P6 — Streaming (mở rộng) | Provisional trigger/rebase/expiry, coalesce, controller state | Không hạ primary; không cần thêm impact engine; quota/restart được kiểm chứng |
| P7 — Benchmark/replay | Historical demo, full vs incremental nếu cần, performance | Có báo cáo latency/storage/DQ; ghi rõ chưa kiểm chứng thủy văn/impact |

P1/P2 có thể thực hiện song song sau P0. P3–P5 là core của đồ án. Streaming không được chặn việc hoàn thành core. Không thêm Postgres phục vụ dashboard. Nếu benchmark không đạt, ưu tiên bulk SQL, pruning, geometry separation, optional memory cache trước khi cân nhắc hạ tầng khác.

### 15.1. Test matrix

| ID | Tình huống | Expected |
|---|---|---|
| T01 | A chuyển NOT_FLAGGED → PRIORITY_REVIEW | Tự trigger KG, tạo impact và publish mà không mở web |
| T02 | A giảm, B vẫn high, road giao cả hai | MAX giữ B; contribution A được thu hồi ở release mới |
| T03 | Tất cả basin hết cờ | Dense road NOT_FLAGGED với coverage OK; historical release giữ nguyên |
| T04 | Thiếu assessment hoặc road mapping | UNKNOWN/PARTIAL, EXCLUDED_UNKNOWN, không mặc định risk 0 |
| T05 | A downstream đến B/C | B/C có potential label, không bị ghi đè hazard; downstream không tự loại road |
| T06 | Có nhiều path/duplicate event | Unique contribution, retry không thêm duplicate |
| T07 | Graph đổi version trong khi tính | Pin hoặc block/retry; không mix version |
| T08 | Crash sau commit road nhưng trước facility/manifest | API chỉ đọc release cũ; retry repair thành công |
| T09 | Notification mất / event đến trễ | Reconcile manifest; generation không rollback |
| T10 | OpenWeather revision mới hoặc hết hạn | Recompute provisional, no downgrade primary, expiry được thu hồi |
| T11 | Route request đang chạy khi release mới publish | Request dùng release đã pin; trả release_id; UI đánh dấu cũ nếu cần |
| T12 | Đường confirmed closed / unknown / oneway | Closure exclude, unknown policy rõ, direction đúng |
| T13 | Forecast target chưa có dữ liệu, route dài hơn horizon | Báo thiếu coverage, không tự nội suy hoặc tuyên bố an toàn |
| T14 | Replay as-of, backfill muộn | Không dùng data chưa biết; không promote live |
| T15 | Dense/sparse (nếu chuyển) | Cùng logical road risk state và routing cost |
| T16 | KG timeout hoặc nguồn mất | Không publish empty impact giả; stale/degraded rõ |
| T17 | Route ngắn đi qua MONITOR hoặc PRIORITY_REVIEW | Cạnh bị loại tuyệt đối; chọn đường vòng hoặc NO_ROUTE |
| T18 | Origin mắc trong vùng bị loại / chỉ còn đường nguy cơ | NO_ROUTE, không snap xuyên vùng hoặc fallback |
| T19 | Cạnh chỉ có cờ ở target tương lai trong lookahead | Conservative loại cạnh ở toàn request; thiếu target thì NO_RELIABLE_ROUTE |
| T20 | Provisional hợp lệ nâng effective từ NOT_FLAGGED sang MONITOR | Release mới loại edge; experimental chưa đủ điều kiện không đổi effective |

### 15.2. Demo end-to-end

- Nạp một đợt lịch sử có đủ input hoặc chạy fixture giả lập được ghi nhãn rõ ràng.
- Publish primary forecast +6h; một basin chuyển PRIORITY_REVIEW.
- Quan sát Airflow tự chạy impact DAG; truy vấn contribution và road impact Gold bằng Trino, không thao tác dashboard.
- Mở Web GIS, chọn target, xem road/facility potential và KG explanation.
- Tính shortest route và risk-aware candidate trên cùng release; hiển thị cạnh bị loại/evidence/unknown.
- Cập nhật assessment làm A giảm trong khi B còn high; kiểm tra road vẫn bị loại nếu B còn cờ.
- Giả lập crash trước manifest; web giữ release trước. Retry thành công rồi thấy release mới.
- Nếu có OpenWeather archive/streaming pilot: minh họa nâng provisional và thu hồi khi hết hạn. Không trình diễn forecast giả như dữ liệu live.

## 16. Definition of Done và quyết định cuối

- [ ] Gold contract đã map với repo và tạo schema/test fixtures phù hợp.
- [ ] Assessment thay đổi tự động trigger KG/impact; no browser dependency.
- [ ] Gold lưu đủ assessment, contribution, aggregated impact và release manifest, truy vết được phiên bản nguồn/graph/policy.
- [ ] Đường/công trình hết cờ và dữ liệu thiếu được xử lý đúng; nhiều basin không đếm trùng. Hard exclusion và OR theo tất cả basin giao edge; không có fallback sang đường bị loại.
- [ ] Dashboard và routing đọc Trino trực tiếp, pin cùng release_id và versions, không dùng PostgreSQL serving.
- [ ] KG on-demand chỉ phục vụ explanation, không phải điều kiện để routing biết cạnh bị loại.
- [ ] Publish/recovery idempotent, no partial release, no rollback do late events.
- [ ] Benchmark actual volume, latency, storage, concurrency; ghi rõ giới hạn và chính sách retention.
- [ ] Không diễn giải SCS–CN/KG potential thành probability, discharge routing, inundation hay xác nhận tuyến sơ tán an toàn.

**Quyết định cuối:** Lakehouse Gold là source of truth cho assessment và impact. Neo4j là công cụ suy luận quan hệ có version; Impact Engine tự động gọi KG hoặc tái sử dụng relation cache khi đầu vào thay đổi rồi materialize kết quả. Manifest là gate công bố. Trino/FastAPI phục vụ dashboard và routing từ một release nhất quán. Bản thiết kế không đòi hỏi database serving riêng, không thay đổi phương pháp SCS–CN. Cần xác nhận code/schema thực tế, số road edges, chất lượng mapping, threshold/policy, thời gian nguồn và latency trước khi coi là triển khai hoàn thành.
