# Kế hoạch tính tác động trong KG và định tuyến sơ tán qua nhiều basin

> Cập nhật 07/12/2026. Dùng [kế hoạch chính thức Gold, KG và định tuyến sơ tán](2026-12-07-gold-kg-impact-evacuation-routing.vi.md) khi triển khai. Quy tắc định tuyến nhiều basin của bản này đã được đưa vào kế hoạch chốt.

> Khi triển khai, dùng skill `executing-plans` để nghiệm thu từng task. Các ô bên dưới theo dõi tiến độ.

**Mục tiêu** — Mỗi khi có assessment mới, hệ thống tự tính và lưu tác động vào Knowledge Graph. Dashboard đọc kết quả đã công bố. Bộ định tuyến dùng kết quả đó để tìm đường đến cơ sở y tế hoặc điểm sơ tán, có xét tình trạng của mọi basin mà tuyến đi qua.

**Kiến trúc** — Gold công bố một tập assessment theo mốc đánh giá. DAG `kg_assessment_impact` ghim phiên bản đầu vào, dùng KG tìm đối tượng phơi nhiễm, tạo trạng thái theo cạnh và tính khả năng tiếp cận trên mạng đường có hướng. KG lưu kết quả tổng hợp và dấu vết dùng để tính tuyến. API tìm tuyến chi tiết khi có yêu cầu, dùng đúng phiên bản kết quả mà dashboard đang xem.

**Công nghệ** — Airflow, Iceberg/Polaris, Spark/Sedona cho phép giao hình học theo phiên bản, Neo4j theo thiết kế dashboard, Python cho bộ định tuyến hiện có.

**Căn cứ** — [Schema KG](../../schema_contract/data.md#5-knowledge-graph) · [Thiết kế dashboard](../../FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md#44-impact--knowledge-graph) · [Lộ trình Gold](2026-12-04-gold-pipelines.vi.md) · [Runbook graph đường](../../runbooks/road_routing_accessibility.md).

## 1. Luồng đích

```mermaid
flowchart LR
    S[Silver · basin, đường, dân số, cơ sở, báo cáo đường] --> G[KG · topology và quan hệ theo phiên bản]
    A[Gold · assessment set đã audit] --> I[DAG kg_assessment_impact]
    G --> I
    I --> P[KG · kết quả tác động đã công bố]
    P --> D[Dashboard · map và cảnh báo]
    P --> R[API · tìm tuyến theo impact_run_id]
    G --> R
    R --> D
```

Luồng vận hành dùng `gold.basin_flood_assessment` làm nguồn đánh giá. KG giữ kết quả tác động và khả năng tiếp cận phục vụ live/replay. Ba bảng Road Gold hiện có tiếp tục phục vụ luồng cũ trong quá trình chuyển đổi. Khi dashboard và replay đã đọc kết quả KG, chuyển quyền xuất kết quả live sang `kg_assessment_impact` và pause DAG Road Gold cũ ở chế độ vận hành. Giữ lịch sử đã công bố để tra cứu khi cần.

### Quy tắc quan trọng nhất

**Basin đang mở chỉ xác định đối tượng hiển thị và điểm xuất phát. Tập cạnh tránh và đồ thị tìm đường được xây từ toàn AOI định tuyến tại cùng một mốc.** Ví dụ, dashboard đang mở basin A. Tuyến ngắn nhất tới trạm y tế đi qua basin B đang lũ. Bộ định tuyến phải loại đoạn giao vùng cần tránh ở B, sau đó thử tuyến qua basin C hoặc một cơ sở y tế khác tùy yêu cầu.

- Đọc cùng `assessment_set_id`, `target_time`, `run_mode`, chính sách và phiên bản basin cho toàn phạm vi đã đánh giá. Nhận diện basin có kết quả, basin thiếu kết quả và phần đường nằm ngoài phạm vi đánh giá. Một trigger thử với `basin_ids` giới hạn đi vào luồng thử nghiệm, tách khỏi tập live chính. Ghim `road_status_time` riêng để áp tình trạng đường live hiện hành khi mốc assessment chưa đổi. Replay ghim cả hai mốc. V1 dùng cùng một mốc trạng thái cho toàn tuyến.
- `silver.road_basin` hiện phản ánh giao tuyến với basin thủy văn Sơn La. AOI routing có thể rộng hơn. Khi dựng graph, kiểm độ phủ hình học của toàn chiều dài mỗi cạnh bằng phép giao và hợp geometry. Phần mép hoặc phần đi qua basin ngoài tập đánh giá mang `UNKNOWN` cho rủi ro lũ. Nếu cần tuyến qua phần đó được đánh giá, bổ sung dữ liệu basin và assessment cho hành lang đã chọn.
- Một cạnh có thể giao nhiều basin. Chỉ cần giao dương với **một vùng được policy đánh dấu cần tránh**, cả cạnh bị loại trong chế độ `avoid_flood`. Báo cáo đóng một chiều chỉ chặn đúng chiều có hiệu lực. Việc chặn theo basin hoặc footprint là quy tắc định tuyến theo đánh giá, lưu riêng với bằng chứng đóng đường thật.
- V1 ưu tiên footprint ngập đã xác minh cùng thời hiệu khi có geometry. Khi Gold chỉ có tín hiệu đủ điều kiện `PRIORITY_REVIEW`, policy pilot có thể đánh dấu basin đó cần tránh **theo mô hình**, ghi `BASIN_AVOID_BY_POLICY`. `MONITOR` được trả dưới nhãn theo dõi. `PARTIAL`, `NO_DATA`, dữ liệu quá cũ, cạnh thiếu mapping và basin chưa được đánh giá mang `UNKNOWN`; ngưỡng chưa hiệu chỉnh chỉ dùng trong phiên thử nghiệm có nhãn rõ. Chính sách dùng cho live chính thức được khai báo và version hóa trong config.
- Chế độ `avoid_flood` loại cả cạnh có trạng thái chưa xác minh. Nếu chỉ còn đường qua phần `UNKNOWN`, API trả `UNVERIFIED_CORRIDOR`. Khi cả hai lượt kiểm đều không tìm thấy đường tới điểm đích và graph đủ bằng chứng, trả `NO_ROUTE_IN_SCOPE`. Nếu còn cửa ra biên chưa kiểm chứng, trả `UNKNOWN_SCOPE`. Chỉ gọi **có thể mất tiếp cận** khi trước đó còn đường hợp lệ và phép kiểm trong phạm vi đã biết cho thấy mất kết nối tới nhóm đích.

## 2. Dữ liệu lưu trong KG

Tách graph gốc tương đối ổn định khỏi kết quả theo thời gian. `kg.node`, `kg.edge`, `kg.evidence` trong schema contract là hợp đồng logic. Các label dưới đây là phần đề xuất bổ sung trên cùng graph store.

| Thành phần | Grain và thuộc tính chính | Nguồn và cách dùng |
| --- | --- | --- |
| `Basin`, `Settlement`, `Facility`, `Crossing` | ID nghiệp vụ + version. Geometry tham chiếu dữ liệu nguồn. | `silver.dim_basin`, điểm khu dân cư từ `silver.road_access_point`, `silver.dim_facility`, `silver.river_crossing`. |
| Quan hệ phơi nhiễm | `RoadEdge INTERSECTS Basin`, `Facility LOCATED_IN Basin`, `Settlement LOCATED_IN Basin`, `Crossing LOCATED_ON RoadEdge`. Giữ nguồn, phép giao và độ tin cậy. | Dùng `silver.road_basin`, `silver.facility_basin` và phép giao đã ghim phiên bản. Dân số nền đọc `silver.population_by_basin`. Với footprint, dùng `silver.population_grid` và phép giao diện tích để ước lượng phần phơi nhiễm. |
| Mạng định tuyến | `RoadNode` nối bằng `ROAD_ARC` có hướng. Cạnh mang `road_edge_id`, `direction`, `length_m`, `travel_time_s`, `vehicle_profile_id`. `AccessPoint` tham chiếu cạnh và `edge_fraction`. | `silver.dim_road_node`, `silver.dim_road_edge`, `silver.road_edge_travel_profile`, `silver.road_access_point`. Giữ chiều một chiều và topology tách mức từ Silver. |
| `RoadStatusEvidence` | `evidence_id`, cạnh, chiều, `[valid_from,valid_to)`, `available_at`, nguồn, độ tin cậy và trạng thái đối chiếu. | Chiếu từ `silver.road_status_evidence`. Quyết định thật có thể đến sau assessment và làm phát sinh lần tính tác động mới. |
| `ImpactEvaluation` | `impact_run_id`, `assessment_set_id`, `assessment_snapshot_id`, `target_time`, `road_status_time`, `as_of_time`, bộ version graph và policy, trạng thái, DQ, số lượng kết quả, `published_at`. | Đại diện cho một tập kết quả đồng nhất. Dashboard và API cùng truyền `impact_run_id`. |
| `BasinImpact` và liên kết tác động | Một basin/version trên một `impact_run_id`. Giữ số liệu dân số ước tính, số cơ sở, số cầu và chiều dài giao nếu đủ nguồn. Liên kết những đối tượng chịu tác động với căn cứ. | Loại bản sao theo ID. Nếu đếm trên nhiều basin, hợp phần giao của cùng đối tượng trước khi cộng. Nhãn phân biệt `potential_exposure`, `verified_footprint` và `coverage_unknown`. |
| `RoadImpact` và `AccessImpact` | Road theo cạnh/chiều có thay đổi hoặc cần cảnh báo, giữ lý do và `evidence_id` hoặc basin gây tránh. Access theo điểm khu dân cư, nhóm đích và `impact_run_id`, giữ mức tiếp cận, đích đã chọn, khoảng cách/thời gian và chênh lệch. | Lưu các trạng thái tác động, đi vòng, mất tiếp cận hoặc thiếu bằng chứng. Lưu số lượng đã đánh giá và quy tắc suy ra phần không thay đổi để dashboard phân biệt thiếu dữ liệu với kết quả bình thường. |

Chỉ lưu **tổng hợp tiếp cận và bằng chứng tác động**, cùng cấu hình của kịch bản người dùng cần chia sẻ. Tuyến A → B chi tiết được tính theo yêu cầu. Replay đọc `impact_run_id` đã công bố hoặc tính lại khi có đủ graph version, snapshot và báo cáo khả dụng tại as-of của slot.

## 3. Bản đồ file và thứ tự triển khai

Các đường dẫn package bên dưới tương đối từ `src/flashflood_data/`.

| File | Vai trò và phụ thuộc |
| --- | --- |
| `config/pipelines/knowledge_graph/impact.yaml` **mới** | AOI, mode được công bố, profile, nhóm đích, policy tránh lũ và quy tắc coverage có version. |
| `pipelines/knowledge_graph/{contracts,graph_store,projection,coverage}.py` **mới** | Hợp đồng snapshot/ID, adapter ghi đọc graph, chiếu dữ liệu Silver, kiểm coverage dọc cạnh. `projection.py` dùng `coverage.py` và ghi qua `graph_store.py`. |
| `pipelines/knowledge_graph/{airflow_sync,airflow_impact,runtime,exposure,road_impacts,publish}.py` **mới** | DAG đồng bộ nền KG, DAG chạy theo assessment, ghim đầu vào, tính phơi nhiễm, dựng tập cạnh tránh và công bố kết quả. |
| `airflow/dags/{kg_graph_sync,kg_assessment_impact}.py` **mới** | Entrypoint Airflow. Tách lịch cập nhật topology khỏi lịch đánh giá tác động. |
| `pipelines/gold_basin_flood_assessment/airflow.py` | Phát event sau khi Gold publish và audit. Bên nhận dùng snapshot ID và các assessment set trong payload. |
| `serving/routing/{graph,api}.py`, `serving/routing/impact_inputs.py` **mới** | Dùng lại `Network`, xây adapter đọc `impact_run_id` và graph từ KG, giữ graph trong bộ nhớ theo version, áp điều kiện đường trước khi tìm tuyến. |
| `pipelines/gold_road_accessibility/scenario.py` | Dùng chung hàm duyệt khả năng tiếp cận. Tách phần kernel khi cần để KG và luồng Road Gold cũ cùng gọi. |
| `serving/impact/{api,repository}.py` **mới** | Trả tác động theo basin đã công bố và trạng thái cập nhật. Repository ghim `impact_run_id` theo yêu cầu API. |
| `compose.yaml`, `requirements/lakehouse.txt` và `requirements.lock` | Khai báo graph store và client theo phiên bản đã thử trên stack project. |
| `docs/schema_contract/data.md`, `docs/FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md`, kế hoạch Gold, `README.md` và `docs/runbooks/kg_impact_routing.md` **mới** | Cập nhật khi triển khai để tài liệu và code dùng cùng hợp đồng. Runbook ghi cách bootstrap, kiểm tuyến qua nhiều basin, replay và rollback. |

### Task 1 — Chiếu mạng đường và đối tượng phơi nhiễm vào KG

- [ ] Viết test `tests/unit/pipelines/knowledge_graph/test_projection.py`. Fixture gồm một đường một chiều, một cầu vượt có hình học giao nhưng khác nút giao, hai khu dân cư nối tại vị trí giữa cạnh và một điểm chưa snap. Test chạy hai lần cùng snapshot phải giữ số node/cạnh. Hai phiên bản đường phải truy được riêng. Dùng các fixture graph/overlay đang có ở `tests/integration/silver/test_road_topology.py` và `test_road_overlay.py` làm đối chiếu.
- [ ] Thêm `KGGraphVersion` trong `contracts.py`, chứa `routing_aoi_version`, `road_version`, `basin_version`, `routing_profile_version`, `access_build_version`, map snapshot và `projection_version`. Ghim qua Meta audit. Từ `projection.py`, dùng logic tạo đường và điểm nối đang có ở `gold_road_accessibility/runtime.py` để ánh xạ Silver vào graph. Ghi theo batch với ID xác định từ khóa nguồn/version qua `graph_store.py`.
- [ ] Viết `coverage.py` để tạo mapping **toàn cạnh** trên AOI routing. Tái sử dụng quan hệ `silver.road_basin` khi đầy đủ và ghép hình học vào tập basin khả dụng khi cần. Kiểm phần thiếu bằng `road_geometry - union(assessed_basin_geometries)` trong CRS đo mét. Giữ nguyên các quan hệ một cạnh giao nhiều basin. Lưu phạm vi mapping riêng với trạng thái basin đã có đánh giá tại mỗi mốc.

  ```text
  E1 giao A 140 m + B 60 m     → giữ cả A và B
  E2 dài 300 m, phủ 240 m      → 60 m chưa phủ, giữ thông tin gap
  Cầu và đường dưới cầu cắt nhau trên bản đồ, nút khác nhau → hai kết nối độc lập
  ```

- [ ] Thêm `kg_graph_sync` với trigger tay cho bootstrap hoặc cập nhật version. Trước khi công bố graph, kiểm đầu–cuối mỗi cạnh có node, các access point đã snap nối đúng cạnh/version, và ghi báo cáo phần ngoài coverage theo phiên bản. Đánh dấu graph đã công bố bằng một bản ghi trong KG sau khi tất cả batch hoàn tất, rồi phát `kg_graph_updated` để tính lại tác động trên graph mới.
- [ ] Chạy `.venv/bin/pytest -q tests/unit/pipelines/knowledge_graph/test_projection.py tests/integration/silver/test_road_topology.py tests/integration/silver/test_road_overlay.py`. Nghiệm thu với một graph AOI routing Sơn La, ghi lại số nút, cạnh, điểm nối và tổng chiều dài chưa phủ assessment.

### Task 2 — Assessment tự kích hoạt tính tác động cho toàn phạm vi

- [ ] Viết `tests/unit/pipelines/knowledge_graph/test_road_impacts.py` và `tests/contract/infra/test_kg_impact_dag.py`. Fixture tối thiểu có hai assessment cùng target, một đủ phạm vi và một chạy thử một basin, cùng ba loại đầu vào đường là báo đóng theo chiều, cảnh báo basin và đoạn còn thiếu coverage. Kiểm event phát lại cho cùng đầu vào chỉ có một `impact_run_id`.
- [ ] Bổ sung event `flood_assessment_updated` sau publish đã audit ở `gold_basin_flood_assessment/airflow.py`. Payload có `schema_version` và `sets[]` gồm `assessment_set_id`, `snapshot_id`, `target_time`, `run_mode`, `row_count`. `kg_assessment_impact` nghe event và đọc từng set đúng snapshot. DAG cũng nghe `road_status_updated` và `kg_graph_updated`, rồi reconcile các receipt chưa xử lý. Chọn policy `run_mode=operational`, `assessment_type=CURRENT` cho live. Hồi cứu và PROJECTED được truy xuất theo phạm vi riêng. Nghiệm thu bằng dữ liệu hồi cứu trong khi luồng Gold operational được hoàn thiện theo lộ trình Gold.
- [ ] Trong `runtime.py`, lập công việc theo slot, ghim một snapshot assessment, một graph và snapshot road status tương thích. Tạo `impact_run_id` từ identity tập assessment, version graph/scope/profile/access, tập revision road status có hiệu lực và `impact_policy_version`. Lưu mốc `road_status_time` và as-of dùng để chọn báo cáo trong provenance. Nếu timer thức dậy chỗ tập bằng chứng vẫn trùng, dùng lại ID. Với cùng target, cập nhật live từ revision đã audit mới nhất theo thứ tự khả dụng. Retry hoặc run đến muộn chỉ cập nhật active pointer nếu bản đó còn là bản cần phục vụ.
- [ ] `exposure.py` truy vấn KG theo tất cả basin gắn cờ trong tập và tính liên kết phơi nhiễm. Với mỗi road arc, `road_impacts.py` kết hợp trạng thái pháp lý của hướng, tập vùng lũ/né lũ từ tất cả basin và bằng chứng đóng/mở theo thời hiệu. Các lý do cùng tồn tại. Một báo `OPEN` chỉ cập nhật trạng thái thực địa tương ứng. Hạn chế né lũ từ assessment vẫn được xét.

  ```python
  matched = basin_keys_by_edge[edge_id]
  flood_hit = bool(matched & avoid_basin_keys) or intersects_verified_flood
  unknown = has_uncovered_length or any(basin in unknown_basins for basin in matched)
  blocked = legally_forbidden or closed_by_report or flood_hit
  eligible_for_avoid_flood = not blocked and not unknown
  ```

- [ ] Dùng lại logic `Network.distances_to()` và `evaluate_accessibility()` để chạy ngược từ nhiều cơ sở thuộc một nhóm đích một lượt cho mỗi đồ thị và thước đo. Tập đích ưu tiên điểm sơ tán đã xác minh hoặc cơ sở y tế đã snap hợp lệ. Lưu kết quả tham chiếu cho cùng graph/profile và so sánh với đồ thị áp policy toàn vùng. Khi dùng chức năng mô phỏng do người dùng chọn, bắt đầu từ trạng thái live có hiệu lực rồi áp thêm tập giả định. Khi một cạnh bị gián đoạn, kiểm ảnh hưởng tới cả điểm xuất phát nằm ngoài basin đó.
- [ ] `publish.py` ghi staging theo `impact_run_id`. Chỉ sau khi đủ batch phơi nhiễm, cạnh và khả năng tiếp cận mới chuyển trạng thái sang `published`, ghi nguồn/audit và cập nhật active pointer. Dashboard đọc từ một ID đã công bố. Khi road status hết hiệu lực theo mốc `valid_to`, reconcile tạo lần tính cho trạng thái mới theo cùng quy tắc dedup.
- [ ] Chạy `.venv/bin/pytest -q tests/unit/pipelines/knowledge_graph tests/contract/infra/test_kg_impact_dag.py tests/unit/pipelines/gold_road_accessibility/test_accessibility.py`. Test ghi dở, chạy lại, report đến muộn, report mở đường, báo cáo một chiều, graph đổi version và dữ liệu thiếu. Test một basin bị hạ mức làm đường vòng xuất hiện trở lại.

### Task 3 — Dashboard đọc tác động và tìm tuyến theo kết quả đã công bố

- [ ] Viết `tests/integration/pipelines/test_kg_impact_routing.py`. Fixture có bản A, trạm y tế Q và hai tuyến. Tuyến ngắn 2 km đi qua basin B đang lũ, tuyến dài 4 km qua basin C đã được đánh giá. Mở dashboard ở basin A vẫn phải trả tuyến 4 km. Sau đó đánh dấu C chưa được đánh giá, kiểm trả `UNVERIFIED_CORRIDOR` hoặc `UNKNOWN_SCOPE` đúng tình huống.
- [ ] Trong `serving/impact/api.py`, thêm endpoint `GET /api/v1/impact/basins/{basin_id}?impact_run_id=...`. Repository đọc một lần công bố, trả `target_time`, `as_of_time`, `published_at`, `exposure`, `road_impacts`, `access_impacts`, `coverage` và phiên bản graph. Frontend liên kết bằng `impact_run_id` đã trả. Nếu assessment mới đang chạy, dashboard giữ kết quả gần nhất kèm mốc và trạng thái đang cập nhật.
- [ ] Trong `serving/routing/impact_inputs.py`, đọc trạng thái cạnh cho **toàn graph** theo `impact_run_id` trước khi lọc kết quả hiển thị theo basin. Cache `Network` theo road/profile/access version và tập trạng thái cạnh theo `impact_run_id`. Tìm `shortest` theo mét hoặc `fastest` theo giây trên cùng tập cạnh được phép. Khi chọn nhóm đích, dùng kết quả tiếp cận đã lưu để chọn cơ sở phù hợp. Khi chọn một cơ sở cụ thể, dùng điểm đích được snap tương ứng.

  ```python
  blocked_or_unknown = impact.closed_arcs | impact.avoid_arcs | impact.unknown_arcs
  route = network.route(origin, destination, metric="distance", closed=blocked_or_unknown)
  # Lặp kiểm toàn bộ ordered_edge_refs theo impact_run_id trước khi trả kết quả.
  ```

- [ ] API trả tuyến gắn `impact_run_id`, thời điểm đánh giá, profile, khoảng cách, ETA nếu đủ dữ liệu thời gian, geometry, điểm đích và lý do tránh tuyến cũ. Cảnh báo khác nhau cho `DETOUR`, `ISOLATED_IN_SCENARIO`, `UNVERIFIED_CORRIDOR` và `UNKNOWN_SCOPE`. Historical Replay dùng đúng phiên bản của slot. Trạng thái đóng/mở thật hiển thị theo evidence, kịch bản người dùng thể hiện rõ giả định.
- [ ] Chạy `.venv/bin/pytest -q tests/integration/pipelines/test_kg_impact_routing.py tests/unit/pipelines/silver_road/test_routing_previews.py`. Kiểm thêm trường hợp cùng một cạnh giao cả A và B, origin ngoài B, trạm gần nằm ngoài vùng đã đánh giá, đường một chiều, hai tuyến có cùng chi phí, và báo cáo đến sau mốc replay.

### Task 4 — Đo hiệu năng và chuyển dashboard sang KG

- [ ] Đưa vào runbook cách chạy `kg_graph_sync`, chọn assessment set đã audit, trigger tác động theo `assessment_set_id`, xem active pointer rồi đối chiếu tuyến. Đo riêng thời gian từ Gold publish đến KG publish, query theo basin, kiểm khả năng tiếp cận và tìm một tuyến. Đo trên graph Sơn La với cache nguội và cache đã nạp. Ghi p50/p95 và số node/cạnh, số basin, số đường bị chặn.
- [ ] Tái sử dụng kết quả khi cùng graph, profile, tập cạnh tránh và tập đích. Đổi đánh giá làm thay đổi một cạnh có thể ảnh hưởng tới nhiều basin, nên lần đánh giá kế tiếp tính lại khả năng tiếp cận trên mạng đường liên quan theo tập cạnh mới. Tối ưu theo cache và batch trước khi giới hạn theo các basin đang hiển thị.
- [ ] Kiểm song song một kịch bản Road Gold và kết quả KG cùng đầu vào. Sau khi khớp phạm vi và giải thích được sai lệch từ chính sách né lũ mới, đổi dashboard và replay sang `impact_run_id`. Pause `gold_road_accessibility` trước khi bật phát event vào luồng KG ở môi trường vận hành để tránh tính song song luồng cũ. Lưu kết quả nghiệm thu và cách quay lại API cũ trong runbook.
- [ ] Cập nhật schema contract, sơ đồ dashboard và roadmap sau khi kiểm smoke. Cảnh báo live ghi rõ **nguồn ảnh hưởng và độ mới**, cùng căn cứ dữ liệu nếu tuyến đi qua vùng còn thiếu.

## 4. Điều kiện nghiệm thu bắt buộc

| Bài thử | Kết quả cần đạt |
| --- | --- |
| Dashboard đang mở basin A, tuyến ngắn đi qua basin B đang lũ | Tuyến khuyến nghị tránh cạnh ở B và tìm đường thay thế qua phần graph được đánh giá. |
| Một cạnh giao cả basin bình thường và basin cần tránh | Cạnh bị loại theo policy của basin cần tránh. Kết quả có danh sách basin căn cứ. |
| Tuyến chỉ có thể đi qua đoạn ngoài vùng assessment | Trả trạng thái chưa xác minh, kèm đoạn thiếu thông tin. |
| Một cầu bị chặn làm bản ở basin khác mất đường tới nhóm đích | `AccessImpact` được ghi cho bản ở basin khác khi đủ dữ liệu. |
| Assessment thay đổi trong khi còn người đang xem một kết quả | Kết quả đang mở giữ một `impact_run_id`. Phiên bản mới chỉ xuất hiện sau khi công bố đầy đủ. |
| Bản ghi đóng đường đến muộn hoặc chỉ đóng một chiều | Live cập nhật đúng chiều và thời hiệu. Replay trước `available_at` dùng bằng chứng đã có lúc đó. |
| Chạy lại cùng input hoặc Airflow gửi lại event | Một kết quả đã công bố cho cùng `impact_run_id`, provenance đầy đủ. |
