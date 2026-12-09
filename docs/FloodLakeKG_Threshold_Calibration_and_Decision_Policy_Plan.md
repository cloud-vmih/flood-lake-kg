# FloodLakeKG — Kế hoạch hiệu chỉnh ngưỡng và chính sách đánh giá nguy cơ, tác động, định tuyến

**Phiên bản:** 1.0 | **Ngày:** 08/12/2026 | **Trạng thái:** Đề xuất triển khai, chưa hiệu chỉnh trên dữ liệu thực tế.

**Phạm vi:** 179 lưu vực HydroBASINS L12 tại Sơn La; SCS–CN + antecedent soil moisture + runoff; current và dự phóng đến +6h; adaptive OpenWeather (P2); KG, Lakehouse và hard-exclusion routing. Tài liệu bổ sung cho bộ 4 plan đã đồng bộ ngày 08/12/2026, không thay thế công thức thủy văn hiện có.

## 1. Mục tiêu và quyết định kiến trúc

Giải quyết ba vấn đề độc lập: (1) xác định khi nào một basin có tín hiệu nguy cơ; (2) chọn phạm vi truy vấn KG tương ứng; (3) quyết định cạnh đường nào không được sử dụng trong tuyến ứng viên. Cho phép xây pipeline trước khi có ngưỡng số cuối cùng và thêm mô hình mới mà không thay đổi Impact Engine.

| Thành phần | Trách nhiệm |
|---|---|
| Assessment method | Tính các tín hiệu gốc, ví dụ E_w và R_w của SCS–CN |
| Hazard classification policy | Dùng ngưỡng riêng theo phương pháp để chuẩn hóa mức ưu tiên |
| Assessment resolver | Chọn model, window, source revision và provisional đủ điều kiện |
| Impact policy | Quyết định direct exposure, downstream traversal, accessibility |
| Routing policy | Hard exclusion theo trạng thái hiệu lực, chất lượng và evidence |
| Publication & serving | Gold + Meta manifest; Trino/FastAPI; dashboard không tính nghiệp vụ |

Không thêm PostgreSQL/Redis phục vụ dashboard. SQLite runtime cho quota/controller vẫn là tùy chọn P2 theo streaming plan, không lưu kết quả nghiệp vụ. Không dùng lại local inflow, upstream discharge routing hoặc B0–B3 cũ. Các mức cảnh báo trong tài liệu chỉ là mức sàng lọc nghiên cứu, không phải cấp cảnh báo thiên tai chính thức, xác suất lũ hoặc bản đồ ngập.

```mermaid
flowchart TD
    H[Historical weather and event evidence] --> C[Offline threshold calibration]
    C --> T[Versioned thresholds and classification policy]
    S[SCS-CN / future model] --> N[Model-specific signals]
    N --> A[Common classification adapter]
    T --> A
    A --> G[Gold common assessment and model detail]
    G --> R[Assessment resolver]
    R --> E[Gold effective assessment]
    E --> I[Automatic Impact Engine]
    K[Neo4j versioned KG] --> I
    P[Impact policy] --> I
    I --> O[Gold impact contributions and entity results]
    O --> X[Hard-exclusion policy and road status]
    X --> M[Meta published release manifest]
    E --> M
    M --> Q[Trino / FastAPI]
    Q --> U[Dashboard and routing]
    E --> W[Adaptive monitoring candidates]
```

## 2. Taxonomy chung và tương thích với bốn plan hiện tại

Giữ taxonomy đang có cho MVP. L0–L3 là mã thứ tự chuẩn hóa đề xuất, không phải thang xác suất. L3 là mở rộng thử nghiệm, không tự động kích hoạt khi thêm cột mới.

| Mã | Canonical level | Nhãn UI | Phạm vi |
|---|---|---|---|
| L0 | NOT_FLAGGED | Không gắn cờ | MVP |
| L1 | MONITOR | Theo dõi (WATCH) | MVP |
| L2 | PRIORITY_REVIEW | Ưu tiên rà soát (WARNING) | MVP |
| L3 | SEVERE | Ưu tiên đặc biệt (SEVERE) | Tùy chọn, sau calibration |
| null | NO_DATA | Chưa đánh giá | MVP |

`data_status` (OK/PARTIAL/STALE/NO_DATA), `quality_status` và `validation_status` độc lập với mức ưu tiên. UNKNOWN là trạng thái eligibility/routing khi không đủ bằng chứng, không phải mức thấp hơn L0. NOT_FLAGGED/PARTIAL không có nghĩa an toàn. Không dùng ordinal như probability. STALE không được chọn làm input live hợp lệ; giữ kết quả cũ cho lịch sử và UI có nhãn.

Trong phạm vi MVP, `PRIMARY_3H` là window resolution policy; `PRIMARY_ONLY` là model resolution policy. Đây là hai chính sách khác nhau. `MAX_PRIORITY` giữa các window và giữa các model chỉ bật sau kiểm chứng riêng, đặt tên lần lượt `MAX_WINDOW_PRIORITY` và `MAX_MODEL_PRIORITY` để tránh nhầm với nhau. Tên MAX_PRIORITY cũ có thể giữ alias cho window trong migration.

## 3. Chuẩn bị dữ liệu hiệu chỉnh ngưỡng

### 3.1. Tập đầu vào

- Chuỗi mưa lịch sử GSMaP Standard hoặc IMERG phù hợp nếu GSMaP không khả dụng; IFS archive cho thử nghiệm forecast, ERA5-Land cho retrospective riêng. Source fallback không coi là cùng phân phối; ghi `source_profile_id` gồm product, version, variable, aggregation và source mixing policy.
- Độ ẩm 0–7 cm trước đợt, CN nền/CN ARC, runoff đúng biến và đơn vị. Giữ nguyên phương pháp multi-window, CN cố định trong đợt, tích lũy ΔE không reset tại rolling window.
- Hồ sơ lũ Sơn La: event_id, event time hoặc khoảng thời gian, spatial evidence, basin candidates, độ chính xác thời gian/địa điểm, nguồn và trạng thái review. Không gán lũ cho mọi basin thuộc một xã chỉ vì báo cáo nêu tên xã.
- Road graph, facility, population và mapping có version; dùng để đo ảnh hưởng của chính sách, không dùng làm nhãn lũ. Nếu chỉ có hạ tầng hiện tại, ghi rõ kịch bản retrospective trên hạ tầng hiện tại.

Mục tiêu dữ liệu nhiều mùa mưa (ưu tiên 5–10 năm nếu khả dụng); không đặt 5 năm làm điều kiện cứng nếu dữ liệu ít hơn. Kiểm tra số đợt độc lập, coverage và tail samples trước khi sử dụng quantile cao.

### 3.2. Chia tập và tránh leakage

1. Xây timeline các đợt mưa liên tục, warm-up đầy đủ cho trạng thái đầu đợt và cửa sổ lớn nhất. Không coi missing là dry. Tất cả basin và target thuộc cùng một đợt/sự kiện liên quan phải cùng split.
2. Chia theo thời gian: reference/calibration trước, held-out test sau; ưu tiên nhiều năm hoặc mùa khác nhau. Reference period dùng tính CN moisture quantiles và threshold phải kết thúc trước test. Calibration chọn policy; không chọn lại sau khi xem test. Có thể dùng blocked cross-validation theo năm/đợt bên trong calibration nếu đủ mẫu.
3. Retrospective final products dùng để nghiên cứu, không suy ra lead time operational. Operational as-of dùng archive biết được tại thời điểm đó, pin run/revision và thời điểm ingest/publish; không dùng final revision được biết sau sự kiện.
4. Ghi rõ mẫu đủ điều kiện, mẫu bị loại, sample_count, independent storm_count, coverage và nguồn. Khoảng không có ghi nhận lũ là unlabeled, không phải true negative.

## 4. Phương pháp tính ngưỡng lịch sử

### 4.1. Tạo phân phối tín hiệu

Với basin b và window w ∈ {1h, 3h, 6h}, tính từ chuỗi interval hợp lệ:

```text
E_w(b,t) = sum(DeltaE_i trong [t-w,t))
R_w(b,t) = sum(R_i trong [t-w,t))
T_E(b,w,q) = quantile_q(E_w lịch sử)
T_R(b,w,q) = quantile_q(R_w lịch sử)
```

Mưa dư và runoff có đơn vị mm; không cộng hai tín hiệu và không dùng chúng như xác suất độc lập. Thử q ∈ {0.90, 0.95, 0.975, 0.99}. Tính threshold riêng theo signal, basin, basin_version, window, model/config, source profile, reference cohort và mùa nếu đủ mẫu. Forecast thresholds phân biệt assessment type/lead group; không tự dùng threshold ERA5 cho IFS, threshold current cho mixed OpenWeather forecast. Nếu thiếu archive phù hợp, dự phóng chỉ experimental.

So sánh hai reference cohort: (A) toàn bộ window hợp lệ, gồm cả dry windows; (B) window thuộc đợt mưa đủ điều kiện, định nghĩa bằng precipitation/dry-gap policy nhất quán, không chọn dựa trên nhãn lũ. Chốt một cohort trên calibration; ghi rõ P95 là phân vị của cohort nào. Không so sánh tần suất vượt ngưỡng giữa hai cohort mà bỏ qua denominator. Nếu nhiều cửa sổ chồng lấn, tail samples tương quan; dùng số đợt độc lập và block bootstrap theo đợt/năm nếu đủ dữ liệu để kiểm tra độ ổn định, không coi mọi row là độc lập.

### 4.2. Điều kiện chất lượng ngưỡng

- Threshold phải hữu hạn, dương, đúng unit, P99 ≥ P95; nếu hai ngưỡng trùng nhau thì không dùng để phân biệt L2/L3 cho signal đó. Ghi cờ ties và tail sample count. Không thay threshold bằng epsilon để tạo cảnh báo.
- Thiếu sample/đợt hoặc coverage → `INSUFFICIENT_REFERENCE`. Không tự mặc định P99 của basin khác. Có thể thử pooling theo nhóm basin tương đồng về khí hậu/diện tích/địa hình và cùng source profile, có `fallback_scope` rõ và kiểm chứng ngoài tập calibration. Nếu chưa kiểm chứng → UNKNOWN/experimental.
- Tính thống kê theo batch (Spark/Trino phù hợp stack), lưu thuật toán quantile, precision/accuracy, reference period và input snapshots. Kiểm tra approximate quantile với exact quantile trên mẫu nhỏ; khóa phương pháp tính trước test.
- Không tự cập nhật percentile sau mỗi trận mưa live; refresh có lịch và tạo threshold_version mới, chạy validation trước khi promote. Giữ phiên bản cũ cho replay.

## 5. Hai classification policy cần thực nghiệm

### 5.1. Policy A — hai tín hiệu, ba cấp (MVP)

Thử các cặp q_E, q_R trong tập quantile ứng viên, ưu tiên 3h. Không bắt buộc hai tín hiệu dùng cùng phân vị. Với hai tín hiệu hợp lệ và threshold đủ điều kiện:

| E_w so với T_E | R_w so với T_R | Mức |
|---|---|---|
| Dưới | Dưới | L0 / NOT_FLAGGED |
| Đạt | Dưới | L1 / MONITOR |
| Dưới | Đạt | L1 / MONITOR |
| Đạt | Đạt | L2 / PRIORITY_REVIEW |

Đạt nghĩa ≥. Ranking trong một nhóm dùng max(E_w/T_E, R_w/T_R) của tín hiệu hợp lệ, tie theo basin_id. Không so ratio/rank giữa model hoặc cohort khác nhau như cùng một thang đo.

Khi thiếu một tín hiệu: nếu còn lại đạt threshold thì L1/PARTIAL; nếu dưới threshold thì L0/PARTIAL; cả hai thiếu thì NO_DATA. PARTIAL không cho routing xác nhận eligible. Threshold thiếu khiến tín hiệu tương ứng chưa phân loại được, dù numeric signal vẫn hiển thị. Data status và lý do thiếu tách biệt với classification. Giữ logic này như baseline hiện tại.

### 5.2. Policy B — bốn cấp (candidate, chưa promote)

Thử cặp lower quantile P95 và upper quantile P99 (không phải ngưỡng đã xác thực). So sánh bằng threshold mm cụ thể của từng basin, không dùng percentile rank suy diễn nếu ties.

| Thứ tự xét | Điều kiện đủ dữ liệu | Kết quả |
|---|---|---|
| 1 | E ≥ T_E99 và R ≥ T_R99 | L3 / SEVERE |
| 2 | Cả hai ≥ T_95 tương ứng, hoặc một trong hai ≥ T_99 tương ứng | L2 / PRIORITY_REVIEW |
| 3 | Ít nhất một tín hiệu ≥ T_95 tương ứng | L1 / MONITOR |
| 4 | Cả hai dưới T_95 | L0 / NOT_FLAGGED |

Xét từ trên xuống. Với một tín hiệu hợp lệ và đủ cả hai ngưỡng của chính nó: ≥ T99 → L2/PARTIAL; ≥ T95 → L1/PARTIAL; dưới → L0/PARTIAL. Không suy ra L3 khi thiếu một tín hiệu. Nếu thiếu bộ ngưỡng thì không chạy policy B chính thức; fallback về policy A chỉ nếu đã cấu hình, kiểm chứng và ghi provenance, nếu không là UNKNOWN. Hai tín hiệu thiếu → NO_DATA. Chưa có validation thì chỉ xuất kết quả trong scenario EXPERIMENTAL, không sửa live routing.

Ví dụ minh họa (không phải threshold Sơn La): E95=15, E99=28, R95=10, R99=19 mm. E=30/R=7 → L2; E=30/R=20 → L3; E=16/R=7 → L1. Policy A có thể cho kết quả khác vì nó dùng một cặp threshold duy nhất.

### 5.3. Multi-window và forecast

Tính từng window độc lập. Ban đầu dùng 3h cho effective priority; 1h/6h hiển thị phân tích, 12h/24h chỉ bối cảnh. Sau validation có thể chọn mức cao nhất trong 1/3/6h, lưu trigger_window và child IDs. Không ghép E_1h với R_6h. Nếu window bị thiếu, lưu coverage và reason; policy yêu cầu cả ba mà thiếu thì không coi kết quả thấp là chắc chắn. Lưới CURRENT theo target thật và forecast +1…+6h khi đủ coverage; không nội suy thành mốc đã xác minh.

## 6. Impact policy: mức nào thì KG chạy truy vấn gì?

| Operation | L0 | L1 | L2 | L3 | UNKNOWN |
|---|---|---|---|---|---|
| Thu hồi contribution cũ không còn hiệu lực | Có | Có | Có | Có | Có, thay bằng unknown nếu cần |
| Direct road mapping (đủ coverage cho routing) | Kiểm tra mapping | Có | Có | Có | Có để loại unknown |
| Direct facility, population exposure | Không gắn cờ | Có | Có | Có | Chỉ kiểm tra coverage |
| Downstream traversal | Không | Không | 1 hop | Tối đa 3 hop | Không suy diễn |
| Accessibility analysis | Không | Không | P1 | P1 | Nếu thiếu graph → unknown |
| Network connectivity / khu dân cư mất tiếp cận | Không | Không | Tùy scenario | P1 | Không kết luận từ missing |
| OpenWeather candidate | Không mặc định | Có điều kiện | Ưu tiên | Ưu tiên cao | Chỉ nếu policy giám sát dự phòng cho phép |

Số hop 1/3 là đề xuất giới hạn traversal, không phải mô hình lan truyền vật lý. Đây là thay đổi policy scope so với traversal tối đa 3 hop của Gold plan trước; triển khai dưới `impact_policy_id` mới. Có thể chỉ bật direct và 1-hop cho MVP; L3 và accessibility mở rộng sau. Downstream potential không nâng hazard level của basin đích, không gán thời gian lũ đến, không chạy lan truyền đệ quy từ một potential flag. Road hạ lưu chỉ bị loại nếu có cờ trực tiếp của basin chứa/giao edge hoặc closure evidence đủ điều kiện; mô hình lan truyền đã kiểm chứng có thể bổ sung policy sau.

KG query theo tập basin IDs và graph_version, cache/mapping tĩnh theo (graph_version, source_basin_id, traversal_policy_id). Không query từng road/từng target. Dùng relation IDs/evidence paths, min hops, giới hạn path và dedupe. Truncation phải được báo; direct road mapping bắt buộc đầy đủ, không truncate rồi coi đường còn lại eligible. Spatial intersections theo contract Silver; đường giao nhiều basin giữ mọi contribution. Population không cộng trùng theo geometry/ID. Accessibility dùng graph đã lọc, so với baseline graph; tránh gọi một hospital bị mất tiếp cận là bị ngập.

## 7. Routing policy: hard exclusion, không penalty

Giữ `strict_basin_exclusion_v1` cho taxonomy A; nếu promote L3, version policy mới phải liệt kê L3 là excluded. Không loại đường bằng việc tăng lambda. Điều kiện theo thứ tự:

| Điều kiện trên edge và target | routing_status |
|---|---|
| Có evidence đóng đường còn hiệu lực | EXCLUDED_CONFIRMED_CLOSURE |
| Có ít nhất một direct basin mang effective L1/L2/L3 đủ điều kiện | EXCLUDED_RISK |
| Không có cờ đủ điều kiện nhưng mapping thiếu, STALE/NO_DATA/PARTIAL, config chưa kiểm chứng hoặc ngoài scope | EXCLUDED_UNKNOWN |
| Mọi direct basin L0, đầy đủ dữ liệu, mapping đã kiểm chứng, không closure | ELIGIBLE |

`is_routing_excluded = routing_status != ELIGIBLE`. Giữ các reason codes phụ nếu nhiều điều kiện cùng đúng. Nếu mapping thiếu, không mặc định empty = safe. Không tự loại chỉ vì downstream potential. Edge giao dù đoạn ngắn vẫn loại toàn bộ edge theo spatial policy; có thể split tại boundary trong static graph build sau. Khi A hết cờ nhưng B còn cờ trên cùng edge, edge vẫn bị loại. Chỉ khôi phục eligibility khi mọi điều kiện loại hết trong release mới và coverage đầy đủ.

Routing backend đọc bulk `gold.road_segment_impact` theo release_id/target_time/road_version qua Trino. Dijkstra/A* chạy trên filtered graph với base_cost length/travel time, tôn trọng direction/access/closure. Baseline chỉ để đối chiếu, không đề xuất sơ tán. Không snap qua cạnh bị loại để tạo đường giả. Origin nằm trong vùng bị loại có thể không tìm được lối ra: trả NO_ROUTE (hoặc NO_RELIABLE_ROUTE nếu thiếu coverage), không fallback sang đường bị loại. Đích chưa xác nhận là shelter thì chỉ là điểm ứng viên.

CURRENT dùng một target; CONSERVATIVE loại hợp các edge bị loại tại các mốc cần thiết trong lookahead đã chọn (bao gồm current anchor), tối đa horizon +6h. Mốc giờ không bảo đảm điều kiện giữa hai mốc. Nếu ETA vượt lookahead phải mở rộng và tính lại khi có đủ dữ liệu, nếu không trả NO_RELIABLE_ROUTE. Không coi route tính được là tuyến an toàn thực tế.

## 8. Kế hoạch calibration và đánh giá end-to-end

### 8.1. Experiment matrix

| Experiment | So sánh | Gate |
|---|---|---|
| T0 | Reference cohort all valid vs wet-event; sample/coverage theo basin | Có thống kê tail, threshold hợp lệ |
| T1 | Policy A, q_E × q_R trên 3h (4 × 4 = 16 tổ hợp mỗi cohort) | Recall, alert workload, road exclusions |
| T2 | Policy B lower/upper quantiles, so với A | L3 đủ mẫu và phân biệt được, không chỉ đẹp legend |
| T3 | 3h vs 1/3/6h window resolver | Đo thêm flags/missed events, giữ cùng sample |
| T4 | KG scope L1/L2/L3, strict exclusion | Coverage, network connectivity và latency |
| T5 | IFS-only vs validated OpenWeather refinement | Chỉ khi có archive/pilot đủ điều kiện |

Các tổ hợp dùng chung rule xử lý missing và same held-out scope khi so sánh; phân tích toàn bộ scope như báo cáo bổ sung. T4 đo effects của policy, không lấy số đường còn mở làm bằng chứng mô hình đúng. Với policy A và B có thể giữ cùng lớp cấm L1+ để so tác động việc thay đổi classifier, không đổi nhiều yếu tố cùng lúc.

### 8.2. Metrics

- Event detection recall = số sự kiện có basin tương thích được gắn cờ trong evaluation window đã định / số sự kiện có nhãn vị trí-thời gian đủ điều kiện. Báo số mẫu không đánh giá được và lý do. Top-k recall/rank trên tập basin cùng context; event location mơ hồ phải đánh giá theo tập candidate hoặc loại có ghi lý do.
- Lead time = thời điểm xảy ra sự kiện tin cậy − thời điểm release cảnh báo đầu tiên đủ điều kiện, chỉ với operational as-of thực sự. Retrospective chỉ báo temporal association, không tuyên bố lead time thực.
- Alert workload = số basin-target bị flag / số basin-target đủ điều kiện, và số basin-event duy nhất. Báo L1/L2/L3, thời gian duy trì, số lần chuyển mức; không gọi tỷ lệ flagged là false positive rate.
- Road exclusion ratio = tổng chiều dài physical road segment bị loại / tổng chiều dài road segment trong scope; dedupe hai directed edges, ghi policy gộp physical segment (ít nhất một chiều bị loại), đồng thời báo directed-edge exclusion ratio riêng. Tách risk, unknown, closure theo reason; không đếm trùng tổng.
- Connectivity: tập OD đại diện cố định (khu dân cư → điểm sơ tán ứng viên). So baseline và filtered graph; báo tỷ lệ có route, NO_ROUTE, NO_RELIABLE_ROUTE, baseline-disconnected riêng. Tỷ lệ mất kết nối do policy tính trên OD có baseline route; không coi là số dân thực tế bị cô lập. Báo distance/time detour trên OD có cả hai route.
- KG workload: unique related entities, contribution rows, traversal truncation, p50/p95 query/build/publish latency; DQ coverage, missing, CN fallback, stale, threshold fallback. Streaming thêm quota/forecast error và expiry.

### 8.3. Chọn policy

Trước khi xem test, thống nhất với người hướng dẫn tiêu chí recall tối thiểu hoặc ưu tiên recall cao hơn, workload và constraints vận hành. Nếu chưa đủ nhãn để đặt target, báo bảng Pareto trade-off và lựa chọn research candidate có lý do; không tự bịa target đạt chuẩn. Chọn trong calibration, ưu tiên policy đơn giản khi hiệu quả tương đương. Không giảm ngưỡng/cấm đường hay nới policy chỉ để làm đẹp tỷ lệ có route. Nếu mọi phương án recall kém hoặc tail không ổn định, giữ EXPERIMENTAL và tập trung hoàn thiện dữ liệu. Test độc lập sau khi freeze; không chọn lại ngưỡng theo test. Báo uncertainty/limitations và sự khác biệt nguồn.

## 9. Thiết kế Gold model-agnostic và Meta registry

Tái sử dụng Gold Impact plan v1.1: `release_id`, `assessment_run_id`, `scenario_id`, `graph_version`, `basin_version`, `road_version`, `target_time`, `iceberg_snapshot_id` có semantics hiện tại. Các tên mới dưới đây là logical schema đề xuất, cần migration mapping trước khi implement.

| Table | Grain / key | Nội dung |
|---|---|---|
| `gold.basin_historical_statistics` | basin/version × method/config × source profile × signal × window × cohort × reference version × quantile | value/unit, sample/independent storm counts, coverage, algorithm |
| `gold.basin_assessment_threshold` | threshold_id | threshold set/version, basin, signal, quantile, value, applicability, validation |
| `gold.basin_flood_assessment` | assessment_id | common output của tất cả method, CURRENT/PROJECTED/PROVISIONAL |
| `gold.scs_cn_assessment_detail` | assessment_id | CN, SM, P/E/DeltaE/R, thresholds, ratios, event state, provenance |
| `gold.basin_assessment_summary` | summary_id | method/window policy, child IDs, selected level/rank |
| `gold.basin_effective_assessment` | release_id × basin/version × target_time | effective level, model/policy và evidence IDs |
| `gold.basin_streaming_assessment` | assessment_id | extension provisional: base ID, forecast revisions, expiry, session ID |
| `gold.impact_contribution`, `gold.basin_impact`, `gold.road_segment_impact`, `gold.facility_impact` | như Gold Impact v1.1 | thêm policy refs; không thêm cột đặc thù từng model |
| `meta.assessment_model_registry` | method_id × model_version × configuration_id | input/output contracts, artifact URI, role, validation |
| `meta.assessment_classification_policy` | classification_policy_id/version | threshold set, rules, taxonomy version |
| `meta.impact_policy`, `meta.routing_policy`, `meta.assessment_resolution_policy` | policy_id/version | config bất biến, trạng thái validation, activation refs |
| `meta.calibration_runs` | calibration_run_id | input/split refs, experiment config, metrics, result/report URI, selected version |
| `meta.risk_release_manifest` | release_id | input/output refs, policy IDs, digest, DQ, generation và PUBLISHED |

Common assessment giữ các fields: assessment_id/run_id/revision, basin_id/version, scenario_id, method_id/model_version/configuration_id, assessment_type, as_of_time/target_time, window_hours nullable nếu model không dùng rolling window (thêm input_window_minutes nếu cần sub-hour; không tạo hai giá trị mâu thuẫn), forecast_lead_minutes, priority_level, taxonomy_version, severity_ordinal nullable, native_score nullable, score_type/unit, priority_rank theo method/context, reason_codes, threshold_version, classification_policy_id, source refs, coverage, data_status, quality_status, validation_status, expires_at, published_at. Giữ deterministic ID từ natural key + input versions + policy versions. Model-specific detail join 1:1 theo assessment_id; thêm method mới tạo detail riêng. Provisional extension phải có common parent; nếu schema hiện có lưu provisional độc lập thì adapter chuẩn hóa trước resolver, tránh double count.

Ví dụ threshold record (schema rút gọn, giá trị DEMO):

```yaml
threshold_id: demo-E-3h-p95
threshold_version: demo-threshold-set-v1
basin_id: DEMO-A
basin_version: demo-basin-v1
method_id: SCS_CN_SM_RUNOFF
model_version: '1.0'
configuration_id: demo-config
signal_name: excess_rainfall_mm
source_profile_id: demo-gsmap-era5-retrospective
window_hours: 3
assessment_type: CURRENT
forecast_lead_group: null
cohort_id: wet_event_v1
season: ALL
quantile: 0.95
threshold_value: 15.0
unit: mm
reference_start: null # demo only; required for eligible records
reference_end: null
sample_count: null
independent_storm_count: null
calibration_run_id: demo-run
validation_status: EXPERIMENTAL
```

Migration đề xuất: nếu bảng SCS-CN rộng đã implement, giữ immutable legacy rows, tạo projection common và detail (table/view tùy workload), backfill theo assessment_id, kiểm tra count/key/unit và compatibility view cho API cũ. Không cần tạo physical table ML khi chưa có model. Tất cả downstream chỉ consume effective common contract, không import công thức SCS–CN.

## 10. Policy configuration và model extension

```yaml
# config/assessment/policies.yaml — đề xuất, không phải production config đã kiểm chứng
classification:
  policy_id: scs_cn_two_signal_v1
  status: EXPERIMENTAL
  taxonomy_version: research_priority_v1
  threshold_set_id: null # chọn sau calibration; null => chưa đủ điều kiện LIVE
  candidate_quantiles: [0.90, 0.95, 0.975, 0.99]
  candidate_four_level:
    enabled: false
    lower_quantile: 0.95
    upper_quantile: 0.99
model_resolution:
  policy_id: primary_only_v1
  method_id: SCS_CN_SM_RUNOFF
  allow_challenger_in_live: false
window_resolution:
  policy_id: PRIMARY_3H
  window_hours: 3
impact:
  policy_id: kg_level_scope_v1
  levels:
    NOT_FLAGGED: {direct_exposure: false, downstream_hops: 0}
    MONITOR: {direct_exposure: true, downstream_hops: 0}
    PRIORITY_REVIEW: {direct_exposure: true, downstream_hops: 1}
    SEVERE: {direct_exposure: true, downstream_hops: 3}
  accessibility_enabled: false # P1
  require_complete_direct_road_mapping: true
routing:
  policy_id: strict_basin_exclusion_v1
  excluded_levels: [MONITOR, PRIORITY_REVIEW]
  # nếu taxonomy có SEVERE: version mới, thêm SEVERE trước activation
  exclude_unknown: true
  exclude_confirmed_closure: true
  exclude_downstream_potential_only: false
  allow_risky_fallback: false
```

Mỗi model có adapter `prepare_inputs → evaluate → classify → normalize_output`. Registry chỉ cho PRIMARY đã qua validation tham gia LIVE; CHALLENGER chạy riêng hoặc lưu chung bảng với scenario/config được phân biệt. ML probability, FFG ratio và SCS-CN ratio có ý nghĩa khác nhau: không average native scores. `MODEL_SELECTION` dành cho scenario; `MAX_MODEL_PRIORITY` hoặc ensemble chỉ sau khi chứng minh taxonomy tương thích và validation. Mô hình không hỗ trợ minutely refinement thì không gọi OpenWeather refinement của SCS-CN cho model đó. Registry mô tả capability và eligible refinement policy.

Policy activation phải pin cả model, threshold set, taxonomy, window/model resolver, impact/routing policy versions và coverage rule. Validate không có level mới chưa được map. Chỉ một publisher promote LIVE; khi rollback tạo release mới theo bộ config được chấp thuận, không chỉnh lịch sử hoặc trộn model cũ với impact mới.

## 11. Tích hợp pipeline tự động và dashboard

### 11.1. Offline calibration vs operational assessment

```text
calibrate_thresholds (offline, Airflow)
  prepare_reference -> compute_statistics -> build_candidate_thresholds
  -> evaluate_event_replay -> evaluate_road_network -> record_metrics
  -> freeze_candidate -> held_out_test -> review/approve version

assessment pipeline (mỗi dữ liệu/revision đủ điều kiện)
  compute_model_signals -> classify_by_pinned_thresholds
  -> commit common/detail/summary -> DQ -> assessment event

gold_impact_and_publish (DAG hiện có)
  discover_pending -> pin_inputs -> resolve_assessment
  -> query_kg_relations -> calculate_contributions -> aggregate_impacts
  -> commit_gold -> validate_and_audit -> publish_release -> notify
```

Thresholds không được fit lại trong live DAG. Khi chưa có bộ threshold đã kiểm chứng, vẫn chạy raw signals, statistics và demo/replay có nhãn EXPERIMENTAL; LIVE không gán cờ chính thức từ threshold giả, và strict routing không cung cấp candidate nếu không đủ điều kiện. Fixtures có scope DEMO riêng.

### 11.2. Trigger và invalidation

Trigger khi primary/provisional committed revision mới, expiry, freshness/coverage transition, policy activation, graph/version hoặc closure evidence thay đổi. Event là wake-up; reconcile theo committed refs. `impact_input_digest` gồm effective priority/data status từng target, coverage, evidence/closure, graph/road versions và policy versions, cùng thông tin lineage có ý nghĩa. Nếu impact inputs thực sự không đổi, có thể reuse kết quả còn hiệu lực với explicit refs trong manifest; MVP full recompute để đơn giản. Không skip chỉ vì priority không đổi nếu target, coverage, reason/evidence hoặc policy thay đổi. Không để challenger update live.

Một basin giảm L3→L1 phải thu hồi downstream contributions không còn thuộc scope; L1→L0 thu hồi direct flag, nhưng dense road state vẫn tính đủ coverage. Unknown thay thế trạng thái hết hạn, không coi là unflag. Aggregate direct flags theo OR; giữ contribution từ basin khác. Neo4j lỗi là operational failure, không trả danh sách rỗng giả. Giữ release cũ có nhãn freshness, chặn candidate nếu hết hạn hoặc không còn đáng tin cậy. Single publisher tránh out-of-order rollback, publish manifest sau DQ; không emit UI update trước commit.

### 11.3. Streaming

Controller đọc candidate từ published assessment input theo policy hiện có; xét CURRENT/PROJECTED, target gần, quota/coverage, không phải tất cả L1 đều active. Giữ OpenWeather cho forecast mưa, IFS cho runoff/SM, CN cố định trong đợt. Provisional chỉ nâng effective priority khi có config mixed-source được kiểm chứng, khớp base/target, đủ coverage và chưa expiry; chưa đạt thì overlay experimental. Khi hết hạn hoặc rebase, resolver tính lại và trigger impact/release; không hạ primary dựa trên forecast giảm. Chỉ cho mở lại edge sau khi đủ coverage và không còn cờ/closure trong release mới. Controller quota không được quyết định hazard severity.

### 11.4. API/UI

FastAPI query Gold qua Trino bằng release_id, target_time và scenario. Dashboard poll manifest 30–60s (mục tiêu thử nghiệm) hoặc nhận SSE notification sau publish; không tự chạy KG impact khi click. KG explorer on-demand chỉ giải thích evidence theo graph version ghim. Historical replay precompute impact theo slot cùng policy/version và dùng chung routing engine; thử nghiệm threshold tạo replay/scenario mới.

Hiển thị model, threshold_version, classification policy, window, target, source/coverage, validation badge/label, lý do classification. Cho chọn policy thử nghiệm trong scenario riêng; không để selector UI đổi policy LIVE. Map hiển thị excluded roads, blocking basin IDs, unknown/closure reasons; compare baseline với candidate, NO_ROUTE/NO_RELIABLE_ROUTE và release mới. Không còn slider lambda. Threshold calibration page/ops view có thể làm sau; SQL report đủ cho MVP.

## 12. Roadmap và acceptance gates

| Phase | Công việc | Deliverable / gate |
|---|---|---|
| P0 — Contract | Audit schema; tách common/detail, chuẩn hóa taxonomy, policy interfaces | Fixture A/B/missing chạy; chưa cần ngưỡng thật |
| P1 — Historical signals | Chuẩn hóa source, tính E/R 1/3/6h, xây event labels | Coverage/split/evidence report, no leakage |
| P2 — Threshold stats | Quantile/cohort, tail stability, version registry | Candidate thresholds có unit, lineage, reference quality |
| P3 — Calibration | T0–T3, freeze candidate, chuẩn bị OD set | Báo cáo trade-off và policy chọn có lý do |
| P4 — Impact & routing | Tự trigger KG, materialize Gold, hard exclusion, T4 | Không edge bị loại trong candidate; dense coverage; retraction |
| P5 — Held-out & publish | Test policy đã freeze; review; activate chỉ nếu đủ evidence | Independent report, manifest/DQ và experimental fallback |
| P6 — Dashboard/replay | UI đọc release, scenario comparison, event replay | Cùng release/slot cho map, impact, route; labels rõ |
| P7 — Optional | Adaptive OpenWeather T5, L3/accessibility, model mới | Pilot, validation và model registry; không chặn core |

P0 và phần hạ tầng P4/P6 có thể làm song song với chuẩn bị dữ liệu bằng fixture DEMO. Không chờ có ngưỡng cuối cùng để build interface, nhưng không promote policy trước validation.

### Test matrix tối thiểu

| Test | Kết quả kỳ vọng |
|---|---|
| E/R đúng bằng threshold; P95/P99 tie/zero | ≥ đúng; threshold suy biến không promote |
| Một tín hiệu thiếu; cả hai thiếu; stale | PARTIAL/NO_DATA/STALE đúng, không eligible giả |
| Threshold sai source/window/model/version | Reject config hoặc experimental/unknown |
| Train/test cùng event; archive future revision | DQ/evaluation gate chặn leakage |
| L1→L2→L3→L1→L0 | Scope mở rộng/thu hồi đúng, không sót downstream contribution |
| L2→unknown | Unknown road state, không mở đường |
| Hai basin giao một edge; A clear, B flagged | Edge vẫn excluded; chỉ mở khi cả hai hết cờ và đủ coverage |
| Downstream-only; road closure có evidence | Downstream không tự block, closure block |
| Neo4j lỗi/truncated direct mapping | Không publish kết quả giả đầy đủ |
| Không còn tuyến; origin trong basin bị loại | NO_ROUTE/NO_RELIABLE_ROUTE, không fallback |
| Conservative route thiếu target hoặc ETA > 6h | Không cung cấp candidate đáng tin cậy giả |
| Challenger high, primary L0 | Không đổi live nếu PRIMARY_ONLY; scenario tách riêng |
| Provisional expiry/rebase, duplicate/out-of-order event | Recompute đúng, không rollback hay downgrade primary |
| Publish lỗi giữa các bảng | Release cũ giữ nguyên; stale guard; retry idempotent |
| Policy L3 chưa mapping routing | Activation bị chặn |

## 13. Tổ chức code đề xuất

```text
config/assessment/policies.yaml
assessment/
  contracts.py
  registry.py
  methods/scs_cn/{model,adapter}.py
  classification/{threshold_store,policy}.py
  resolver.py
calibration/
  historical_features.py
  reference_statistics.py
  split_events.py
  evaluate_detection.py
  evaluate_network.py
  report.py
impact/{service,traversal,contribution,aggregation,policy}.py
routing/{exclusion_policy,graph,service}.py
serving/{release_repository,publisher}.py
orchestration/dags/{calibrate_thresholds,gold_impact_and_publish}.py
tests/{calibration,classification,impact,routing,integration}/
```

Paths minh họa, map với repo thật. `impact` và `routing` chỉ phụ thuộc common assessment/effective contract và policy; không import model-specific features. Chính sách immutable/versioned, không hard-code percentile hoặc depth trong Cypher/frontend.

## 14. Đồng bộ với bộ tài liệu hiện có và Definition of Done

| Tài liệu ngày 08/12/2026 | Phần cần bổ sung/migration khi implement |
|---|---|
| FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md | Reference cohort, quantile candidates, classification A/B; common vs SCS-CN detail; source-specific thresholds |
| FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md | Model capability, candidate policy, threshold eligibility, rebase/expiry trigger; không auto-promote experimental |
| FloodLakeKG_Gold_Impact_Design_and_Implementation_Plan.md | Model/threshold registry, common contract, impact scope version, hard exclusion, release refs; giữ DAG và physical design |
| FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md | Taxonomy/model selector trong scenario, threshold provenance, impact scope, no lambda, release-based UI |

Tài liệu này là addendum, không sửa nội dung vật lý bốn file cũ. Trong phần threshold chưa chốt của bốn plan, ưu tiên contract/policy tại đây khi triển khai; các thay đổi taxonomy L3 và model-specific schema phải có migration, không mặc định đã bật. Hard exclusion và direct Trino serving là quyết định đã chốt.

**DoD:** (1) có reference statistics và candidate threshold version có provenance; (2) classification A chạy được trên đủ trường hợp và B có fixture; (3) report calibration/held-out nêu coverage, detection và network trade-off hoặc ghi blocker nếu thiếu dữ liệu; (4) KG tự tính theo level, lưu contribution/road state Gold và thu hồi đúng; (5) routing không chứa excluded edges; (6) dashboard/replay cùng release; (7) thêm mock challenger không cần sửa Impact Engine; (8) experimental không được promote live.

**Giới hạn và quyết định chưa xác minh:** P90/P95/P97.5/P99, P95/P99 hai tầng, reference period 5–10 năm, hop 1/3 và lịch refresh là ứng viên, chưa phải ngưỡng lũ Sơn La. Chưa đọc source code repo mới nhất, chưa chạy tính toán lịch sử, chưa xác minh đủ archive forecast hay nhãn lũ, chưa benchmark Neo4j/Trino. Không có mô hình inundation/lan truyền dòng lũ đã kiểm chứng. Policy conservative có thể khiến không còn tuyến ứng viên, nhất là origin trong basin nguy cơ; không tự nới để có tuyến. Kết quả phục vụ nghiên cứu, không phải khuyến cáo sơ tán thực tế.

**Cơ sở nội bộ:** bốn plan đã đồng bộ ngày 08/12/2026 (đặc biệt Gold Impact v1.1 mục 3–8, 11 và Multi-window v2.1 mục 4–7); trao đổi về model-agnostic architecture, threshold calibration và policy separation. Tài liệu này không thực hiện khảo sát tài liệu khoa học mới; các ngưỡng thống kê và quy tắc L3 là giả thuyết cần thực nghiệm, không gán cho một nghiên cứu cụ thể.
