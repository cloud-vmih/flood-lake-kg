# Kế hoạch chính thức cho Gold Impact, Knowledge Graph và định tuyến sơ tán

> Khi triển khai, dùng skill `executing-plans`, nghiệm thu từng task theo thứ tự và đánh dấu các ô kiểm thử sau khi có kết quả.

**Mục tiêu** — Mỗi khi Gold công bố assessment đã thay đổi, hệ thống tự truy vấn KG, tính tác động và kiểm tra khả năng tiếp cận. Dashboard đọc một release nhất quán. API tìm đường sơ tán qua toàn mạng đường trong phạm vi nghiên cứu, xét mọi vùng cần tránh trên tuyến.

**Kiến trúc** — Silver cung cấp dữ liệu địa không gian, trạng thái đường và topology có phiên bản. Neo4j lưu quan hệ và bằng chứng để truy vấn phơi nhiễm. Iceberg Gold lưu kết quả tác động và tiếp cận, Meta công bố release. Trino/FastAPI phục vụ dashboard, còn thuật toán Python tìm tuyến trên graph đường đã nạp từ Silver.

**Công nghệ** — Airflow, Neo4j, Iceberg/Polaris/MinIO, Trino, Spark/Sedona, FastAPI và bộ định tuyến Python hiện có.

**Căn cứ** — Hợp nhất [thiết kế Gold Impact](../../FloodLakeKG_Gold_Impact_Design_and_Implementation_Plan.md) với [quy tắc định tuyến đa basin](2026-12-06-kg-impact-evacuation-routing.vi.md). Dùng [schema hiện tại](../../schema_contract/data.md), [pipeline Gold](2026-12-04-gold-pipelines.vi.md) và [runbook định tuyến](../../runbooks/road_routing_accessibility.md) để đối chiếu tên bảng và hành vi đã triển khai.

## 1. Luồng chốt và phạm vi phát hành đầu

```mermaid
flowchart LR
    S[Silver · topology, dân số, công trình, tin đường] --> K[KG · quan hệ và bằng chứng có phiên bản]
    S --> N[Graph đường có hướng · nạp theo version]
    A[Gold · assessment set đã audit] --> I[DAG gold_impact_and_publish]
    K --> I
    S --> I
    N --> I
    I --> G[Gold · phơi nhiễm, tác động đoạn đường, khả năng tiếp cận]
    G --> M[Meta · release đã kiểm tra và công bố]
    M --> D[FastAPI/Trino · dashboard và replay]
    M --> R[API định tuyến · cùng release]
    N --> R
    R --> D
```

- Phát hành đầu dùng **CURRENT 3h**, AOI thủy văn Sơn La L12 và AOI routing riêng. Phiên bản đích của CURRENT có **1h, 3h và 6h**, cùng kết thúc tại một `target_time`. Ví dụ CURRENT lúc 10h đánh giá lượng mưa và tín hiệu tương ứng từ 9h, 7h và 4h đến 10h. **3h là mặc định cho dashboard và định tuyến trong giai đoạn đầu.** `basin_id` trên giao diện lọc đối tượng hiển thị và điểm xuất phát. Tập cấm cạnh khi tìm đường bao phủ **toàn AOI routing** tại mốc của release.
- Dùng `assessment_set_id` làm đầu vào. Ưu tiên bộ assessment đủ phạm vi đã audit. Chạy thử với một phần basin đi vào context thử nghiệm. Basin thiếu assessment, dữ liệu quá cũ hoặc không đủ coverage có trạng thái `UNKNOWN`.
- SCS–CN và lựa chọn mưa thuộc pipeline assessment. Giữ GSMaP NOW và fallback PDIR‑Now theo cấu hình đã có. Publisher hiện ghi `priority_level=null`. Nghiệm thu pipeline bằng lịch sử hoặc fixture có nhãn thử nghiệm và bằng chứng đường thật. Trước khi tự áp dụng cảnh báo mô hình trong live, chốt policy và ngưỡng đã được kiểm chứng. [Publisher assessment hiện tại](../../../src/flashflood_data/pipelines/gold_basin_flood_assessment/publish.py#L118)
- Sau khi nghiệm thu CURRENT 3h, mở rộng **CURRENT 1h và 6h**. PROJECTED IFS và OpenWeather provisional là các bước mở rộng riêng, có context, policy và tiêu chí nghiệm thu tương ứng. Downstream traversal dùng để chỉ ra đối tượng cần rà soát. Cảnh báo hạ lưu từ quan hệ topology mang ngữ nghĩa phơi nhiễm tiềm năng, còn vùng phải né cần căn cứ độc lập theo chính sách.

## 2. Quy tắc tính tác động và định tuyến

### Phơi nhiễm và độ phủ

1. Ghim `assessment_set_id`, snapshot Gold, `basin_version`, `graph_version`, `road_version`, `routing_aoi_version`, hồ sơ chi phí, điểm nối và snapshot trạng thái đường. Với operational replay, bằng chứng và release phải đã khả dụng tại `as_of_time`. Giữ riêng `target_time` của hazard, `road_status_time` dùng để chọn báo cáo hữu hiệu, và `published_at` dùng để truy lịch công bố.
2. KG truy vấn theo **lô basin** để lấy đường giao basin, cầu/ngầm, công trình và khu dân cư liên quan. Dùng `population_by_basin` cho dân số phơi nhiễm cấp basin, cùng coverage. Khi có footprint đã xác minh, dùng đối tượng và raster giao footprint để thu hẹp kết quả. Gộp geometry theo thực thể trước khi cộng chiều dài hoặc dân số toàn vùng. `silver.population_by_basin` thiếu basin nào thì giữ thiếu dữ liệu cho basin đó.
3. Kiểm mapping trên **toàn chiều dài cạnh đường**. `silver.road_basin` hiện chỉ mô tả phần giao với basin thủy văn đã publish. Nạp mapping theo `road_version` và kiểm phần chênh giữa chiều dài cạnh với hợp geometry phủ. Phần ngoài vùng đánh giá hoặc thiếu liên kết mang `UNKNOWN`, theo dung sai đo bằng mét đã định nghĩa trong policy. [Contract `road_basin`](../../schema_contract/data.md#silverroad_basin--road_edge_id-road_version-basin_id-basin_version-geometry_processing_version)

### Các truy vấn nhiều bước do KG đảm nhiệm

KG trực tiếp tạo tập đối tượng cần đánh giá, truy vết quan hệ giữa các miền dữ liệu và trả chuỗi bằng chứng cho mỗi kết quả. Dùng `graph_version` của release xuyên suốt truy vấn. Các bước mở rộng từ basin dùng quan hệ đã có hướng từ Silver, có giới hạn số bước theo policy. Kết quả từ nhiều đường dẫn được gộp theo nguồn tác động và đối tượng, kèm một đường dẫn đại diện có thứ tự chọn ổn định.

| Câu hỏi | Quan hệ sử dụng và ý nghĩa của kết quả |
| --- | --- |
| **Basin đang có cảnh báo liên quan đến những nơi nào ở hạ lưu?** | Duyệt `Basin → FLOWS_TO → Basin`, rồi tìm các đoạn đường, cầu/ngầm và cơ sở thiết yếu liên quan ở các basin hạ lưu. Kết quả là **đối tượng cần rà soát do liên hệ hạ lưu**, có chuỗi basin và số bước truy vết. Thời điểm và mức nguy cơ của basin đích lấy từ assessment của chính basin đó. |
| **Đoạn đường hoặc cây cầu này liên quan tới những basin và đoạn sông nào?** | Kết hợp quan hệ road–basin, basin–river và crossing–road/river để truy vết. Nếu một đoạn giao nhiều basin, trả toàn bộ basin đóng góp và phân biệt tác động trực tiếp từ assessment với liên hệ hạ lưu. Báo cáo đóng đường đã ghép được cung cấp đường dẫn bằng chứng riêng. |
| **Cầu bị gián đoạn có thể làm bản nào khó đến trạm y tế, kể cả bản ở basin khác?** | KG truy vết quan hệ `khu dân cư → điểm nối đường → mạng đường → điểm nối cơ sở → cơ sở y tế`, rồi dùng kết quả kiểm tra tiếp cận trên toàn mạng để xác định bản nào đi vòng hoặc mất kết nối. Căn cứ gồm assessment, cạnh/chiều bị loại và điểm đến trước/sau. Với nhiều cạnh bị chặn đồng thời, giải thích theo tập gián đoạn đã kiểm tra. |

Một ví dụ nghiệm thu xuyên miền là **assessment basin B → cầu X giao dòng sông liên quan → tuyến trước gián đoạn nối bản A đến trạm y tế Y → sau khi loại chiều bị chặn, bản A phải đến trạm Z**. KG giúp truy lại bản A, Y và Z từ các quan hệ đã ghim, dù chúng nằm ngoài basin B. Phép tìm đường trên mạng có hướng xác nhận tuyến còn đi được, ETA và điểm đến thay thế.

Pipeline Gold tự gọi các truy vấn này theo lô khi có assessment mới. Gold lưu kết quả tác động cùng `graph_version` và ID các quan hệ làm căn cứ. Khi mở chi tiết **Vì sao có cảnh báo?**, dashboard gọi KG theo release để mở rộng chuỗi liên quan. Luồng bản đồ thông thường đọc kết quả đã publish từ Gold. [Quan hệ KG trong schema hiện tại](../../schema_contract/data.md#5-knowledge-graph)

### Trạng thái đường và hai kiểu tìm tuyến

| Trạng thái | Căn cứ và cách áp dụng |
| --- | --- |
| `CONFIRMED_CLOSED` | Báo cáo ghép được với đoạn, đúng `road_version`, chiều và thời hiệu `[valid_from,valid_to)`. Loại chiều đó trong cả hai kiểu tìm tuyến. |
| `AVOID_BY_POLICY` | Giao vùng ngập đã xác minh hoặc vùng cần né theo policy đã chốt. Giữ lý do và ID basin/footprint. Loại cạnh trong tuyến sơ tán. |
| `POTENTIAL_EXPOSURE` | Quan hệ KG cho biết đoạn có khả năng phơi nhiễm. Dùng để tô bản đồ hoặc áp trọng số trong tuyến tham khảo theo policy. |
| `UNKNOWN` | Thiếu assessment, thiếu mapping, phần đường nằm ngoài coverage, trạng thái quá cũ hoặc quyền lưu thông chưa rõ. Giữ lý do cụ thể và loại cạnh trong tuyến sơ tán. |
| `HYPOTHETICAL_CLOSED` | Giả định người dùng áp lên một release để thử gián đoạn. Chỉ có hiệu lực trong kịch bản đó. |

Một cạnh có thể đồng thời có bằng chứng thực địa và nhiều căn cứ hazard. Báo `OPEN` mới thay trạng thái thực địa của chiều tương ứng. Tập vùng cần né vẫn có hiệu lực theo assessment đã chọn. Kiểu **sơ tán** chọn ngắn nhất theo mét hoặc nhanh nhất theo giây **sau khi lọc cạnh**. Kiểu **tham khảo** có thể dùng phạt phơi nhiễm, ghi rõ weighted cost và ETA riêng. Cả hai tôn trọng đường một chiều, hạn chế xe, trạng thái thật và nút giao theo topology, kể cả cầu vượt/tunnel khác cao độ.

Ví dụ đang mở **basin A**. Tuyến ngắn 2 km đi qua đoạn trong **basin B đang cần né lũ**. API lọc cạnh trong B trước khi chạy Dijkstra rồi trả tuyến 4 km qua C nếu đủ coverage. Nếu chỉ có đường đi qua vùng chưa đánh giá, API trả `UNVERIFIED_CORRIDOR`. Nếu kết nối có thể tiếp tục ngoài graph và chưa xác minh, trả `UNKNOWN_SCOPE`. Khi graph đủ chứng cứ và không tìm được tuyến cho request, trả `NO_ROUTE_IN_SCOPE`.

Đánh giá tiếp cận theo **nhóm đích** như y tế và điểm sơ tán đã xác minh. Chạy tìm đường ngược từ nhiều điểm đích cùng lúc để biết mỗi khu dân cư còn tới được đâu. So sánh với đường cơ sở trên cùng phiên bản graph và profile. Chỉ công bố suy giảm tiếp cận khi tuyến cơ sở có kết nối và mức độ bao phủ cho phép kết luận. Tuyến A → B cụ thể được tính khi người dùng yêu cầu. [Bộ duyệt mạng hiện có](../../../src/flashflood_data/serving/routing/graph.py#L141) · [Hàm đánh giá tiếp cận](../../../src/flashflood_data/pipelines/gold_road_accessibility/scenario.py#L92)

## 3. Contract dữ liệu và điểm công bố

| Dataset | Khóa logic và nội dung |
| --- | --- |
| `gold.basin_flood_assessment` | Giữ producer và `assessment_set_id` hiện tại. Dùng view cho summary 3 giờ khi cần. Phase đầu dùng trực tiếp assessment đã audit. |
| `gold.basin_impact` | `(release_id, target_time, basin_id, basin_version)`. Một dòng cho mỗi basin trong phạm vi release. Giữ `assessment_id`, nhãn tác động, dân số ước tính, coverage, số cơ sở/cầu, chiều dài đường giao theo phương pháp và ID bằng chứng. Chi tiết cơ sở đang phơi nhiễm có thể lưu danh sách ID đã dedup ở cấp basin. |
| `gold.road_segment_impact` | `(release_id, target_time, road_edge_id, road_version, direction, vehicle_profile_id)`. Lưu thưa các cạnh và chiều có tác động, báo cáo hữu hiệu hoặc lý do thiếu coverage cần hiển thị. Giữ flags tránh/đóng/không rõ, `contributing_basin_ids`, `closure_evidence_ids`, lý do, thời hiệu và policy. Geometry đọc từ Silver. |
| `gold.release_settlement_accessibility` | `(release_id, target_time, access_point_id, destination_group, vehicle_profile_id)`. Lưu kết quả tiếp cận cho điểm khu dân cư đã xét, gồm trạng thái, đích được chọn, khoảng cách, ETA nếu đủ dữ liệu, chênh lệch với đường cơ sở và coverage. Dùng cùng kernel với `gold.settlement_accessibility` cũ. |
| `meta.risk_release_manifest` | Một dòng cho `release_id`. Giữ `scope_id`, `run_mode`, `product_view`, `generation`, thời điểm, version graph/profile/access, input snapshot refs, output snapshot refs và số dòng, `policy_id`, `fact_digest`, số cạnh/hướng được kiểm tra, số đối tượng từng trạng thái và `freshness_deadline`. |

**Cách đọc trạng thái cạnh khi bảng lưu thưa.** Reader ghép release với graph nền, kiểm `road_version` và tập cạnh/hướng đã nghiệm thu. Một cạnh vắng mặt chỉ được coi là ở trạng thái nền khi có bằng chứng phần tuyến đã được kiểm tra đầy đủ, không có đóng đường hoặc policy né lũ. Mọi phần còn lại là `UNKNOWN`. DQ so tổng số cạnh/hướng đã đánh giá với denominator của graph và đối chiếu số dòng ngoại lệ đã commit. Dùng các refs từ `meta.table_snapshot_ref`, `meta.lineage_edges` và `meta.quality_results` hiện có cho provenance. Phần bằng chứng mức release giữ IDs và các quan hệ KG làm căn cứ. Chỉ bổ sung bảng contribution riêng nếu có nhu cầu audit hoặc truy vấn mà refs hiện tại chưa đáp ứng.

**Commit trước, publish sau.** Ghi các đầu ra theo `release_id` xác định từ input facts, scope và policy. Lưu timestamp thu nhận riêng. Hai lần đánh giá cùng bộ facts đã ghim dùng lại kết quả dù scheduler thức dậy lần nữa. Khi một báo cáo hết hạn hoặc đổi tập evidence có hiệu lực, tạo release mới. Một writer kiểm khóa, coverage và sự tương thích version trước khi append manifest cuối trạng thái `PUBLISHED`. Dashboard và API route dùng cùng một manifest, kể cả khi worker đang ghi phiên mới. Bản đến trễ được ghi đúng thời điểm/lịch sử. Con trỏ live chỉ chọn phiên hợp lệ mới nhất trong cùng context.

**Chiến lược lưu và cache.** Lưu assessment, evidence, kết quả tác động và tiếp cận theo release. KG giữ các quan hệ có version và bằng chứng cần để giải thích. Cache graph nền theo đường/profile/access version, cache tập cạnh phải tránh và kết quả tiếp cận theo tập facts thực dùng. Tuyến chi tiết tùy chọn lưu khi người dùng cần chia sẻ hoặc audit. Phục hồi cache bằng dữ liệu đã công bố. Giữ snapshots dùng cho replay theo retention nghiệp vụ của dự án.

## 4. Bản đồ file

| File | Trách nhiệm |
| --- | --- |
| `config/pipelines/gold/impact.yaml` **mới** | Scope, assessment mode, cửa sổ, nhóm đích, profile, policy đóng/né, ngưỡng coverage, TTL và cờ rollout. |
| `src/flashflood_data/pipelines/knowledge_graph/{projection,repository,airflow}.py` **mới** | Đọc Silver snapshots, tạo graph version có quan hệ phơi nhiễm, thượng/hạ lưu, cầu–đường–sông và điểm tiếp cận. Kiểm version `READY`, truy vấn theo lô và truy xuất chuỗi bằng chứng. Thêm `airflow/dags/kg_graph_sync.py` để bootstrap và sync khi đổi dữ liệu nền. |
| `src/flashflood_data/pipelines/gold_impact/{models,inputs,exposure,road_policy,accessibility,runtime,publish,airflow}.py` **mới** | Lần lượt định nghĩa release/work item, ghim dữ liệu, tính phơi nhiễm, compile trạng thái cạnh đa basin, tính tiếp cận, điều phối, commit/audit và DAG. Entrypoint `airflow/dags/gold_impact_and_publish.py`. |
| `src/flashflood_data/pipelines/gold_basin_flood_assessment/airflow.py` | Phát asset từ danh sách assessment set đã audit. |
| `src/flashflood_data/pipelines/gold_road_accessibility/{runtime,scenario}.py`, `src/flashflood_data/serving/routing/graph.py` | Dùng lại dựng graph, điểm nối, xác định bằng chứng đường, tìm tuyến và lượt duyệt ngược nhiều đích. Tách hàm I/O khỏi kernel nếu cần dùng chung. |
| `src/flashflood_data/shared/gold_impact_tables.py` **mới**, `src/flashflood_data/storage/iceberg_schemas.py`, `config/shared/metadata.yaml` | DDL Gold/Meta, registry và logic physical schema theo quy ước repo. |
| `src/flashflood_data/serving/impact/{repository,api}.py` **mới**, `src/flashflood_data/serving/routing/{api,release_inputs}.py` | API đọc release và impact qua Trino, truy xuất chuỗi giải thích từ KG theo version đã ghim và tạo input cho tìm tuyến. `release_inputs.py` là adapter mới. |
| `compose.yaml`, `requirements/lakehouse.txt`, `requirements.lock` | Bổ sung Neo4j và driver Graph ở các service cần dùng. Serving dựa trên Trino và FastAPI của project. |
| `docs/schema_contract/data.md`, `docs/FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md`, `README.md`, `docs/runbooks/gold_impact_routing.md` **mới** | Cập nhật cùng code để schema, dashboard và lệnh bootstrap/replay khớp nhau. |

## 5. Kế hoạch triển khai theo task

### Task 1 — Contract release và assessment event

- [ ] Viết `tests/contract/storage/test_gold_impact_schema.py` và mở rộng `tests/contract/infra/test_gold_flood_assessment_dag.py`. Kiểm grain gồm `direction`, mô phỏng một assessment đủ scope và một assessment con, xác nhận event mang đúng `assessment_set_id`, `snapshot_id`, `target_time`, `run_mode` và `row_count` sau khi audit.
- [ ] Định nghĩa `ImpactRequest`, `ReleaseInputs`, `ReleaseManifest` trong `gold_impact/models.py`. Đăng ký 3 bảng đầu ra và manifest. Giữ cùng hợp đồng `gold.basin_flood_assessment`. Phát asset `flood_assessment_published` với URI `iceberg://flood_lakehouse/gold/flood_assessment_published` và danh sách `sets[]`. Asset riêng giữ định dạng payload cũ của DAG Road Gold độc lập trong lúc chuyển đổi.
- [ ] Chạy `.venv/bin/pytest -q tests/contract/storage/test_gold_impact_schema.py tests/contract/infra/test_gold_flood_assessment_dag.py`. Nghiệm thu consumer đọc được một assessment set đã ghim theo snapshot và skip một subset trong context live.

### Task 2 — Đồng bộ quan hệ KG và kiểm coverage không gian

- [ ] Viết `tests/unit/pipelines/knowledge_graph/test_projection.py` và `tests/integration/pipelines/test_kg_graph_sync.py`. Fixture có cạnh đi qua hai basin, một phần ngoài AOI hazard, cầu vượt tách mức, điểm dân cư chưa nối và cơ sở y tế giao ranh basin.
- [ ] `projection.py` nạp quan hệ theo snapshot Silver. Dùng `basin_edge`, `road_basin`, `facility_basin`, `river_basin`, `river_crossing`, `road_access_point` và topology đường đã công bố. `repository.py` thực hiện `related_entities(graph_version, basin_keys)` và `downstream_entities(graph_version, basin_keys, max_hops)` theo lô, trả IDs, loại quan hệ và bằng chứng. Kiểm từng bước cùng version và giới hạn traversal. Dùng kiểm giao/hợp hình học trong CRS đo mét khi mapping hiện tại thiếu phần ngoài AOI thủy văn. Bảo toàn các liên kết của cạnh giao nhiều basin.
- [ ] DAG `kg_graph_sync` ghi graph version theo batch, chạy DQ rồi đánh dấu `READY` và phát `kg_graph_updated`. Trong fixture, thiếu mapping báo `UNKNOWN`; lỗi kết nối KG khiến lần chạy retry. Chạy `.venv/bin/pytest -q tests/unit/pipelines/knowledge_graph/test_projection.py tests/integration/pipelines/test_kg_graph_sync.py tests/integration/silver/test_road_overlay.py`.

### Task 3 — Tính tác động và khả năng tiếp cận đa basin

- [ ] Viết `tests/unit/pipelines/gold_impact/test_road_policy.py`, `test_exposure.py` và `test_accessibility.py`. Fixture tối thiểu có A và B giao cùng cạnh, C nằm trên đường vòng, một báo cáo đóng chiều thuận, một báo `OPEN` đến sau và một lần replay trước `available_at`. Tạo phép thử giảm hazard của A trong khi B vẫn cần né.
- [ ] `exposure.py` nhận kết quả truy vấn KG để tổng hợp phơi nhiễm trực tiếp và liên hệ hạ lưu theo hai loại bằng chứng riêng. Lưu ID đường dẫn đại diện, giữ số liệu dân số có coverage. `road_policy.py` trả tập `closed_arcs`, `avoid_arcs`, `unknown_arcs` và các reason codes cho toàn graph. Logic lựa chọn của một cạnh dùng đánh giá trực tiếp của toàn bộ basin nó giao và bằng chứng đóng đường đang hiệu lực.

  ```python
  hits_hazard = edge.intersects_verified_footprint or bool(edge.basins & avoid_basin_keys)
  unknown = edge.has_uncovered_length or bool(edge.basins & unknown_basin_keys)
  evacuation_blocked = live_confirmed_closed | avoid_arcs | unknown_arcs
  ```

- [ ] `accessibility.py` gọi hàm duyệt ngược nhiều điểm đích cho reference và trạng thái hiện tại. Thực hiện mỗi nhóm đích và profile một lần trên graph đã nạp cho mỗi tập cạnh cấm khác nhau. Ghi kết quả `REACHABLE`, `DETOUR`, `POTENTIAL_LOSS_OF_ACCESS` hoặc `UNKNOWN_SCOPE` theo coverage. Kiểm replay không suy từ absence thành không ảnh hưởng. Chạy `.venv/bin/pytest -q tests/unit/pipelines/gold_impact tests/unit/pipelines/gold_road_accessibility/test_accessibility.py`.

### Task 4 — DAG tự động và publish nguyên vẹn

- [ ] Viết `tests/integration/pipelines/test_gold_impact_publish.py` và `tests/contract/infra/test_gold_impact_dag.py`. Kiểm lặp event, crash sau commit một bảng, crash sau append manifest, graph đổi giữa lần tính, kết quả muộn và expiry theo `valid_to`.
- [ ] `gold_impact_and_publish` nghe assessment event, `road_status_updated`, `kg_graph_updated` và chạy reconcile. Tách task `plan_impact → query_kg_and_compute → commit_impacts → publish_release` để đo thời gian mỗi bước. Airflow chỉ truyền refs/small metadata. Plan chọn graph `READY`, một scope và snapshot road status thích hợp. Trigger đầu vào trùng facts dùng receipt cũ. Event lỗi không chặn reconcile thấy input đã commit.
- [ ] Dùng một writer publish, kiểm outputs đã audit và ghi manifest cuối. Sau khi commit manifest thành công, phát `impact_release_published`. DQ xác minh number of basins, đường/chiều, counts và coverage, khóa duy nhất và evidence refs. Phiên live cũ còn phục vụ khi build mới lỗi, kèm freshness. Chạy `.venv/bin/pytest -q tests/integration/pipelines/test_gold_impact_publish.py tests/contract/infra/test_gold_impact_dag.py`.

### Task 5 — Dashboard, Historical Replay và tìm tuyến chi tiết

- [ ] Viết `tests/integration/pipelines/test_release_routing.py`. Fixture tuyến ngắn 2 km của bản A cắt B có hazard, tuyến 4 km qua C phải được chọn trong mode sơ tán. Test khác giữ cùng release cho cả impact map lẫn route dù có release mới trong lúc request đang chạy. Kiểm cả hai lựa chọn shortest và fastest tôn trọng closure/avoid/unknown, và đóng một chiều chỉ tác động đúng chiều.
- [ ] API đọc release mới nhất theo `scope_id` và context, trả `release_id` cho các request sau. `GET /api/v1/impact/basins/{basin_id}?release_id=...` trả phơi nhiễm và mức tiếp cận đã lưu. `POST /api/v1/routes` nhận `release_id`, origin, destination hoặc nhóm đích, profile, mode sơ tán và metric. Reader thực hiện một lượt nạp trạng thái cạnh toàn graph theo release, sau đó gọi `Network.route()` với tập cạnh cấm. V1 áp một mốc trạng thái cho toàn tuyến và trả độ mới, chi phí, cạnh theo thứ tự và căn cứ tránh.
- [ ] Thêm `GET /api/v1/impact/explain?release_id=...&entity_id=...`. Dùng refs Gold để mở chuỗi liên quan trong đúng graph version. Trả từng bước quan hệ, basin nguồn, căn cứ và mốc thời gian. Với suy giảm tiếp cận, ghép kết quả trước/sau cùng phiên bản để người dùng xác định khu dân cư, cầu và cơ sở y tế liên quan. Nếu một graph version cũ chưa được dựng lại, endpoint trả evidence refs đã lưu và trạng thái chưa thể mở chi tiết.
- [ ] Trước khi trả tuyến sơ tán, kiểm lại từng `(road_edge_id, direction)` với tập cấm của release. Nếu release quá hạn, trả trạng thái không đủ dữ liệu cập nhật cho tuyến live. Dashboard có thể hiển thị lớp cũ kèm mốc và trạng thái đang cập nhật. Replay chọn release theo `published_at` và mốc lịch sử. Kịch bản người dùng tự chọn áp thêm giả định trên một release và có ID riêng khi lưu để mở lại.
- [ ] Chạy `.venv/bin/pytest -q tests/integration/pipelines/test_release_routing.py tests/integration/pipelines/test_road_access_status.py`. Nghiệm thu một bản ở ngoài basin bị lũ vẫn được cảnh báo mất tiếp cận khi cầu trên tuyến duy nhất đi qua basin đó bị chặn.

### Task 6 — Benchmark, rollout và mở rộng assessment

- [ ] Chạy một fixture và một đợt lịch sử đã chọn trên graph Sơn La. Ghi số cạnh **của `road_version` đang kiểm**, số basin, số điểm đích và phần đường chưa phủ. Đo riêng p50/p95 cho KG query, tính tiếp cận, Gold commit, assessment → release, dashboard read, route nguội/ấm, số dòng và byte mỗi release. Dùng một lượt query theo lô, cache graph và so sánh facts trước khi chạy lại. Tối ưu từ số liệu thực tế.
- [ ] So kết quả với DAG Road Gold cũ cho cùng graph, cùng closure và cùng metric. Kiểm tra khác biệt dự kiến do chế độ né lũ nghiêm ngặt và coverage. Bật consumer mới cho pilot. Khi dashboard và replay đọc cùng release ổn định, chuyển live sang luồng mới và pause producer Road Gold cũ. Giữ lịch sử và lệnh quay lại dashboard/route cũ trong runbook.
- [ ] Sau khi CURRENT 3h đạt nghiệm thu, mở rộng CURRENT thành 1h, 3h và 6h tại cùng `target_time`. Tính E/R, kiểm coverage và đối chiếu ngưỡng theo từng cửa sổ. Hiển thị đủ ba kết quả trên dashboard. Trong giai đoạn đầu, định tuyến vẫn dùng CURRENT 3h theo policy của release. Đổi cửa sổ trên biểu đồ chỉ đổi phần trình bày. Muốn dùng cửa sổ khác làm căn cứ tìm tuyến thì khai báo policy và công bố release tương ứng.
- [ ] Bổ sung riêng PROJECTED IFS theo mốc đủ coverage. Mỗi mốc có kết quả và policy riêng. Với định tuyến dự phóng, lấy hợp tập cạnh cần tránh ở các mốc phủ hành trình theo policy đã kiểm chứng. Nếu hành trình kéo dài ngoài phạm vi forecast hoặc có mốc thiếu, trả trạng thái thiếu coverage. OpenWeather provisional tiếp tục là luồng mở rộng riêng.

## 6. Điều kiện nghiệm thu trước khi bật live

| Bài thử | Điều kiện đạt |
| --- | --- |
| Assessment đổi mà dashboard đang đóng | Airflow tự query KG, tính impact và publish release mới. |
| Mở basin A, tuyến ngắn đi qua B đang cần né | Tuyến sơ tán loại cạnh ở B. Khi có tuyến hợp lệ qua C, trả tuyến C. |
| Một bản ở basin A mất đường tới trạm y tế vì cầu ở B đóng | Kết quả Gold có bản A và căn cứ cầu ở B. |
| Một đối tượng ở hạ lưu liên quan tới hai basin có cảnh báo | KG trả chuỗi truy vết theo từng basin nguồn. Gold gộp đối tượng khi đếm và giữ loại bằng chứng trực tiếp/hạ lưu. |
| Xem vì sao một bản ở basin A phải đổi trạm y tế do cầu ở basin B | Truy được assessment, cầu/chiều bị loại, quan hệ KG và kết quả tiếp cận trước/sau trong cùng `release_id`. |
| Một tuyến chỉ còn hành lang thiếu assessment | Trả `UNVERIFIED_CORRIDOR` hoặc `UNKNOWN_SCOPE` tùy bằng chứng biên và coverage. |
| A hết nguy cơ, B vẫn cần né, cùng giao một cạnh | Cạnh vẫn nằm trong tập phải tránh. Lý do từ A được thu hồi ở release mới. |
| Báo `OPEN`, đóng một chiều, hết hạn hoặc báo cáo đến muộn | Áp đúng chiều, thời hiệu, và thời điểm thông tin đã biết. Bằng chứng mở đường cập nhật phần thực địa cùng chiều. |
| Đổ lỗi giữa các bước commit hoặc event bị gửi lại | Chỉ release đủ đầu ra được đọc. Retry dùng cùng ID. Phiên lịch sử đến muộn không ghi đè live. |
| Dashboard đọc impact, API trả tuyến, replay tua lại | Kết quả trỏ cùng `release_id`, assessment, road version và policy. |
| CURRENT đa cửa sổ ở cùng mốc | Có kết quả 1h, 3h và 6h với coverage riêng. Cửa sổ thiếu có trạng thái thiếu tương ứng. Định tuyến mặc định tiếp tục dùng CURRENT 3h. |
| Đầu vào mô hình có ngưỡng chưa được chốt | Cảnh báo mô hình được giữ trong context thử nghiệm. Live áp quy tắc đã phê duyệt và báo đúng phần thiếu. |
