# FloodLakeKG — Kế hoạch thiết kế và triển khai Web GIS

> Luồng Live đã chốt Kafka và Redis riêng cho bản tạm. PDIR/GSMaP NOW dùng
> worker Python. Pilot hiện tại dùng Tomorrow.io và Spark Structured Streaming
> để đưa dự báo từng phút tại điểm vào Redis. Thiết kế theo
> [plan adaptive hiện hành](FloodLakeKG_Adaptive_Streaming_Implementation_Plan%20%281%29.md).
> FastAPI gửi SSE cho cả bản tạm và release mới đã công bố. Áp dụng thứ tự
> triển khai và API Live trong [kế hoạch cập nhật](superpowers/plans/2026-12-12-dashboard-live-replay.vi.md#8-nhánh-e--streaming-cho-live).

**Phiên bản thiết kế:** 2.1 (SCS–CN đa cửa sổ + adaptive streaming + Gold impact)

## Đối chiếu triển khai

| Phạm vi | Trạng thái hiện tại |
|---|---|
| Bố cục | React, CSS, Inter và Lucide. Thanh chế độ và giờ hiệu lực, menu thu gọn, bản đồ trung tâm, khung phải cuộn riêng và thanh thời gian. Màn hình hẹp xếp bản đồ, thời gian rồi đến chi tiết. |
| P0 Tổng quan, bản đồ và lưu vực | Lọc bản đồ và bảng thứ hạng bằng KPI, tìm địa danh hoặc mã, bật địa hình, sông, đường chính và xã/phường. Xem chỉ số 1/3/6 giờ, nguồn, độ phủ, CN, ngưỡng và lý do. Địa danh là mốc tham khảo trong vùng. |
| P0 Phơi nhiễm và KG | Đọc tác động từ Gold, truy vấn Neo4j theo phiên bản của release, tối đa hai bước. Phóng to, lọc đối tượng, xem bằng chứng và định vị hình học có trong lớp tác động. |
| P0 Định tuyến | Chọn điểm nối A/B trên bản đồ hoặc danh sách. So sánh tuyến đối chứng, chính và phụ nếu có. Mặc định ưu tiên giảm chiều dài qua vùng cảnh báo, tùy chọn bảo thủ loại cạnh theo cờ. Khi đổi mốc, tính lại nếu cả hai điểm đã gửi còn hợp lệ. Báo thiếu căn cứ khi thiếu giờ cần xét trước. |
| P0 Danh mục sự kiện và Replay | Lọc theo năm, loại và phiên phát lại trong tối đa 50 hồ sơ gần nhất. Đọc bằng chứng Silver, lưu vực liên quan và mở phiên tương ứng. Biểu đồ ECharts, tác động và tuyến dùng release ghim từng mốc. Khoảng thiếu số liệu để trống. |
| Live | Phân biệt thời tiết tạm, Silver và đánh giá Gold. Ẩn số đo tạm hết hạn, hiển thị giờ khả dụng, kỳ dự báo và độ phủ nếu có. Cần ngưỡng Live đủ điều kiện và release operational/projected để điền phần đánh giá Gold. |
| P1/P2 | Replay as-of cần archive đủ thời điểm khả dụng. Theo dõi tại điểm đang có pilot Tomorrow.io riêng. Reconciliation vào Gold Live, console DataOps và kiểm thử tải theo SLO thuộc phần nghiệm thu sau. |

[Cách mở và kiểm tra dashboard](../web/dashboard/README.md).

Trong bản hiện hành, các cửa sổ 1 và 6 giờ phục vụ đối chiếu. Tác động và định tuyến dùng đánh giá chính 3 giờ. Với một tín hiệu hợp lệ dưới ngưỡng, giao diện giữ nhóm **Thiếu dữ liệu** và trình bày trạng thái PARTIAL trong chi tiết. Các mục dưới đây mô tả thiết kế đích, bao gồm cả phần chưa nghiệm thu.

**Đề tài:** Phân tích, đánh giá ảnh hưởng lũ quét tại Sơn La và hỗ trợ định tuyến, kết hợp Lakehouse và Knowledge Graph.

**Contract liên tài liệu:** `FloodLakeKG_Gold_Impact_Design_and_Implementation_Plan.md` là đặc tả chuẩn về impact, Gold schema, release và routing. Dashboard và định tuyến đọc release chính thức qua Trino/FastAPI. Redis giữ kết quả tạm của luồng Live. Quan hệ KG có version; kết quả impact được materialize tự động, không phụ thuộc thao tác UI. `flood.assessment.updated` thông báo assessment đã commit/DQ, đánh thức impact DAG và controller (controller chỉ nhận primary LIVE). `flood.risk_release.published` chỉ phát sau khi Gold effective assessment, impact, DQ/lineage và `meta.risk_release_manifest` đã hoàn chỉnh. Dashboard/routing pin cùng `release_id` + `target_time` + graph/road/basin versions; không tự chọn latest từng bảng. LIVE/REPLAY/WHAT_IF tách scope và không promote nhầm. Mọi thời điểm lưu UTC.

## 1. Mục tiêu và phạm vi

Xây dựng một Geospatial Decision Support System (GDSS) cho 179 lưu vực HydroBASINS L12 thuộc phạm vi nghiên cứu, sử dụng dữ liệu từ FloodLakeKG để:

- Theo dõi mưa, độ ẩm đất trước đợt, Curve Number (CN), mưa dư SCS–CN và runoff; xếp hạng lưu vực cần rà soát theo hai tín hiệu ở các cửa sổ 1h, 3h, 6h; 3h là cấu hình chính ban đầu.
- Phân tích đặc trưng lưu vực, quan hệ thượng nguồn – hạ lưu và diễn biến nguy cơ.
- Xác định dân cư, công trình và đoạn đường có khả năng phơi nhiễm; giải thích quan hệ bằng Knowledge Graph (KG).
- So sánh tuyến ngắn nhất (đối chứng) với tuyến loại hoàn toàn cạnh đường giao lưu vực được gắn cờ nguy cơ.
- Chọn một trận lũ lịch sử ở Sơn La và phát lại theo từng mốc. Bản đồ, mức ưu tiên, tác động tiềm tàng và tuyến đường cùng thay đổi theo thời gian mô phỏng.
- Hiển thị CURRENT, PROJECTED (IFS) và STREAMING_PROVISIONAL (Tomorrow.io); quan sát monitoring sessions, freshness và DataOps.

### 1.1. Phạm vi ưu tiên

| Nhóm | Nội dung | Ưu tiên |
|---|---|---|
| Core GIS | Bản đồ, 179 lưu vực, sông, layer control, basin detail | P0 |
| Flood analytics | Mưa, độ ẩm đầu đợt, CN, mưa dư/runoff 1h–3h–6h, mức ưu tiên, projected horizon, timeline | P0 |
| Impact & KG | Quan hệ lưu vực, dân cư, công trình, đường, truy vấn graph | P0 |
| Routing | Shortest route, risk-aware route, so sánh kết quả | P0 |
| Historical events | Chọn một sự kiện có bằng chứng và đủ dữ liệu cho demo. Mở rộng danh sách và lọc nâng cao sau. | P0 cho một sự kiện, P1 cho catalog mở rộng |
| Historical Replay | Chế độ riêng dùng chung GIS, phân tích, impact và routing. Tái dựng một đợt theo slot cho demo. | P0 cho retrospective, P1 cho as-of có archive |
| Streaming Live | Mưa tạm theo basin, Kafka, Redis và SSE | Giai đoạn Live theo kế hoạch cập nhật |
| Theo dõi tăng cường | Tomorrow.io, minutely forecast, phiên theo dõi và quota | Sau khi luồng Live chính hoạt động |
| DataOps UI | Giám sát nguồn, pipeline, DQ, quarantine | P2 |

P0 là phạm vi demo cốt lõi; P1 mở rộng khi dữ liệu sẵn sàng; P2 không chặn nghiệm thu P0. Phần mô hình thủy văn có thể giữ ở mức phù hợp tiểu luận, không yêu cầu xây dựng thêm mô hình dự báo phức tạp chỉ để hoàn thiện giao diện.

### 1.2. Giới hạn sử dụng

- Đây là hệ thống hỗ trợ phân tích nghiên cứu, không phải hệ thống cảnh báo hoặc chỉ dẫn sơ tán chính thức.
- Mức ưu tiên và tỷ số vượt ngưỡng là chỉ báo sàng lọc lưu vực cần rà soát, không phải xác suất xảy ra lũ, lưu lượng tại outlet hoặc dự báo phạm vi ngập. Không dùng local inflow, routing thủy văn hoặc B0–B3 cũ làm mô hình đánh giá chính.
- Đối tượng nằm trong vùng nguy cơ là đối tượng có khả năng phơi nhiễm, không đồng nghĩa đã ngập hoặc thiệt hại.
- Tuyến risk-aware loại cạnh theo chính sách bảo thủ và coverage hiện có, không bảo đảm đường thông hoặc an toàn; cờ mô hình không phải xác nhận đóng đường.
- Tomorrow.io đã được thử nghiệm cho giám sát tăng cường. Phần đánh giá độ phủ và hiệu năng theo nhiều điểm thuộc giai đoạn mở rộng. Streaming không phải dependency của P0.

## 2. Kiến trúc hệ thống

### 2.1. Kiến trúc logic

```mermaid
flowchart TD
    A[Airflow batch ingestion / SCS-CN / IFS] --> B[Gold primary assessment]
    B --> M[Adaptive monitoring controller - SQLite local control]
    M --> S[Tomorrow.io / Kafka / Spark]
    S --> C[Gold provisional assessment]
    B --> E[Assessment updated event / reconcile]
    C --> E
    E --> I[Airflow gold_impact_and_publish]
    REF[Silver static mapping / topology] --> KG[Neo4j versioned KG]
    KG --> I
    I --> G[Gold effective + contribution + basin/road/facility impact]
    G --> P[Meta risk_release_manifest - DQ / publish]
    P --> T[Trino read published release]
    T --> API[FastAPI]
    REF --> T
    KG --> X[On-demand graph explanation]
    X --> API
    API --> R[Routing - filter excluded edges / Dijkstra or A-star]
    API --> U[Web GIS / React]
    R --> U
    H[Historical replay batch] --> I
```

Iceberg lưu dữ liệu nghiệp vụ và release đã công bố. Redis giữ kết quả tạm Live có thời hạn. SQLite phục vụ quota và phiên theo dõi Tomorrow.io. KG tự động được query trong pipeline impact, lưu kết quả Gold, không chờ click. Trino đọc Gold + Silver geometry/road graph đúng versions; FastAPI đọc manifest, pin một release và trả API. Neo4j on-demand chỉ giải thích/truy vết quan hệ; không quyết định lại trạng thái đường đã publish. Không truy cập trực tiếp Trino, MinIO hoặc Neo4j từ browser. Replay có scenario/release riêng.

### 2.2. Công nghệ

| Thành phần | Đề xuất | Ghi chú |
|---|---|---|
| Frontend | React + TypeScript + Vite | Desktop-first |
| UI | Tailwind CSS + shadcn/ui | Component tái sử dụng |
| GIS | MapLibre GL JS | GeoJSON trước, vector tiles khi cần |
| Advanced layers | deck.gl | Chỉ khi raster/đối tượng lớn cần tăng tốc |
| Charts | Apache ECharts | Time series, bar, threshold charts |
| Graph UI | Cytoscape.js | Hiển thị subgraph có giới hạn |
| Backend | FastAPI + Pydantic | REST API và schema validation |
| Lakehouse query | Trino | Truy vấn bảng đã publish |
| KG | Neo4j | Truy vấn quan hệ, topology, exposure |
| Routing | Python graph service (NetworkX hoặc tương đương) | Dijkstra/A*, graph có hướng, kết quả tái lập |
| Data serving | Trino query trực tiếp Gold + Silver | Không thêm database serving |
| Live | SSE qua FastAPI | Báo ID bản tạm và release mới để frontend tải đúng bản |
| Cache | Geometry tĩnh theo version trong RAM/HTTP. Redis riêng giữ kết quả tạm Live có TTL | Release chính thức và Replay đọc từ Iceberg qua Trino |

MVP: React, MapLibre, ECharts, FastAPI, Trino, Neo4j (khi tới phase KG), graph routing service. Bản đồ 179 polygon dùng GeoJSON trước. Luồng Live dùng Kafka và Redis theo kế hoạch cập nhật.

## 3. Information architecture và UI/UX

### 3.1. Sitemap

```text
/                         Overview
/map                      Flood Risk Map
/basins/:basinId          Basin Analytics
/impact                   Impact & Knowledge Graph
/routing                  Emergency Routing
/events                   Historical Flood Events
/events/:eventId          Event Detail
/replay/:replayRunId      Historical Replay workspace
/ops                      Data Operations (optional/admin)
```

### 3.2. Design system

| Token | Giá trị đề xuất |
|---|---|
| Background | #0B1220 |
| Surface | #152237 |
| Primary | #38BDF8 |
| Secondary | #0D9488 |
| Text | #E2E8F0 |
| Muted text | #94A3B8 |
| Danger | #DC2626 |
| Font | Inter / Be Vietnam Pro |

Desktop-first, sidebar thu gọn được, top bar chứa thời điểm dữ liệu và chế độ Live/Replay, map trung tâm, panel chi tiết bên phải. Ưu tiên bản đồ chiếm 65–80% không gian nội dung ở trang GIS. Hỗ trợ dark theme trước, light theme sau; nhãn tiếng Việt là mặc định đề xuất, tên biến kỹ thuật giữ tiếng Anh. Không chỉ dùng màu để truyền đạt trạng thái: bổ sung nhãn, legend, pattern hoặc icon.

### 3.3. Wireframe tổng quan

```text
┌────────────────────────────────────────────────────────────────────────────┐
│ FloodLakeKG                  Live / Replay   As-of time   Freshness       │
├─────────────┬──────────────────────────────────────────────────────────────┤
│ Overview    │ 179 basins | Priority | Monitor | No data | Active monitoring │
│ Risk Map    ├─────────────────────────────────────────┬────────────────────┤
│ Basin       │                                         │ Selected basin     │
│ Impact/KG   │  Map: basin boundaries + priority fill  │ Priority + quality│
│ Routing     │  rivers / roads / population / POIs     │ E_w / R_w          │
│ Events      │  Layers ▾                     Zoom +/- │ CN / exposure      │
│             │  Legend + monitoring overlay           │ Current / outlook   │
│ DataOps     ├─────────────────────────────────────────┴────────────────────┤
│ (admin)     │  ◀ ▶  Timeline / play / valid time / horizon                 │
└─────────────┴──────────────────────────────────────────────────────────────┘
```

Các layout dưới đây là đặc tả giao diện, không phải ảnh bản đồ hoặc kết quả thật.

## 4. Đặc tả màn hình

### 4.1. Overview — Tổng quan

**Mục tiêu:** Nhìn nhanh nguy cơ theo không gian và biết khu vực nào cần phân tích tiếp.

- KPI: tổng 179 basin trong scope cấu hình; số basin ưu tiên rà soát, theo dõi, không gắn cờ, chưa đánh giá; thêm số basin thiếu một tín hiệu hoặc dùng CN fallback (chỉ số phụ, có thể chồng lấn).
- Mini map mức ưu tiên, recent signals, bảng lưu vực cần rà soát sắp xếp theo nhóm và tỷ số vượt ngưỡng giảm dần. Cột: basin ID, hạng, E_w/T_E, R_w/T_R, CN/ARC, lý do, độ đầy đủ. KPI và danh sách phải cùng `release_id`/`target_time`/filter và cấu hình.
- Source freshness: thời điểm cập nhật, trạng thái stale/no-data, nguồn đang dùng. Không gắn nhãn Live chỉ vì UI còn chạy.
- Click KPI lọc map/danh sách; click basin mở detail panel; click signal mở giải thích nguồn và thời gian hiệu lực.

**Nghiệm thu:** tổng các nhóm ưu tiên bao gồm NO_DATA khớp phạm vi đang lọc; refresh không làm mất basin đang chọn; lỗi API hiển thị rõ, không hiện số 0 thay cho thiếu dữ liệu.

**Bổ sung v2:** filter `assessment_type` (CURRENT / PROJECTED / STREAMING_PROVISIONAL), `window_hours` (1/3/6; mặc định 3) hoặc summary policy đã hiệu chỉnh, target horizon +1h…+6h theo mốc hourly đã publish và `as_of_time`. KPI primary lấy tất cả 179 basin, nhóm provisional chỉ tính basin có session/forecast hợp lệ và ghi denominator. Không so sánh rank provisional subset với primary 179 basin. Thẻ monitoring: active/queued/waiting quota/degraded, số basin và điểm đang poll, last update, forecast expiry. Bảng upcoming priority hiển thị thời điểm dự kiến đạt ngưỡng, trigger window và lý do activation. Nếu chưa có dữ liệu streaming, hiển thị Not configured thay vì 0 cảnh báo.

### 4.2. Flood Risk Map — Bản đồ nghiệp vụ

**Mục tiêu:** Tương tác với lưu vực, nhiều lớp dữ liệu và thời gian.

**Layout:** toolbar + layer control + map canvas + detail drawer + time slider.

| Nhóm layer | Layer | Kiểu hiển thị |
|---|---|---|
| Hydrology | Mức ưu tiên, CN nền/CN theo đợt, mưa dư E_w, runoff R_w, tỷ số vượt ngưỡng, early warning | Choropleth theo basin; warning overlay riêng |
| Meteorology | Rainfall intensity, accumulated rainfall, soil moisture, forecast precipitation | Basin choropleth hoặc raster nếu có |
| Geography | Basin boundaries, river network, roads, terrain | Polygon, line, raster/hillshade |
| Exposure | Population, residential areas, hospitals, schools, exposed roads | Polygon, line, point; cluster khi zoom thấp |
| Evidence | Historical flood events | Point/polygon theo độ chính xác geocoding |

- Một thematic fill chính tại một thời điểm (priority, CN, E_w, R_w, rainfall...); overlay đường/sông/công trình có thể bật đồng thời. Tránh trộn nhiều polygon fill khiến màu vô nghĩa.
- Legend tự đổi theo layer, có đơn vị và ngưỡng. Hover tooltip; click chọn basin; zoom-to-feature; reset extent; tìm kiếm theo ID/địa danh.
- Time slider chọn valid/assessment time; chế độ replay chọn `as_of_time`; forecast có horizon riêng. Không tạo timestep giả nếu nguồn không có dữ liệu.
- Chọn basemap có attribution và điều khoản sử dụng phù hợp; dữ liệu ranh giới 179 basin lấy từ project, không vẽ tay thay thế.

**Màu mức ưu tiên đề xuất** (taxonomy UI ánh xạ từ quy tắc hai tín hiệu trong tài liệu phương pháp):

| Level | Màu | Ý nghĩa |
|---|---|---|
| PRIORITY_REVIEW | #DC2626 | Cả E_w và R_w đạt ngưỡng; ưu tiên rà soát trước |
| MONITOR | #EAB308 | Một tín hiệu hợp lệ đạt ngưỡng; nêu tín hiệu và trạng thái thiếu nếu có |
| NOT_FLAGGED | #22A06B | Các tín hiệu hợp lệ dưới ngưỡng; không đồng nghĩa an toàn |
| NO_DATA | #94A3B8 | Không có cả hai tín hiệu hợp lệ; chưa đánh giá |

Thiếu một tín hiệu: dùng tín hiệu còn lại, kèm pattern/nhãn PARTIAL; nếu chỉ số còn lại dưới ngưỡng, hiển thị “Không gắn cờ – thiếu dữ liệu”, không suy ra nguy cơ thấp. `STALE` là trạng thái freshness riêng. Thiếu độ ẩm đầu đợt hoặc quá cũ: CN fallback về CN nền và gắn cờ. Không tự thêm cấp LOW/HIGH/SEVERE hoặc xác suất lũ. Legend phải ghi cấu hình, cửa sổ đã chọn (1h/3h/6h), nguồn runoff và ngưỡng đang dùng.

**Overlay adaptive monitoring:** fill theo primary hoặc projected assessment được chọn; viền cyan/biểu tượng radar cho ACTIVE, nét đứt cho QUEUED/WAITING_FOR_QUOTA, icon stale cho DEGRADED. Màu viền không thay thế legend nguy cơ. Cho bật monitoring points (sampling locations + coverage/weight), provisional escalation marker và forecast revision layer riêng. Chọn layer projected theo horizon; 12h/24h chỉ layer bối cảnh khi có coverage. Time slider hiển thị observation cutoff, thời điểm hiện tại, vùng forecast (nét đứt), expiry; không vẽ timestep 1 phút thành quan trắc. Legend ghi nguồn, window, horizon, config, timestamp và experimental status.

**Nghiệm thu:** click chọn được 179 basin, filter và legend đúng; map/timeline/detail đồng bộ; layer thiếu dữ liệu báo NO_DATA; polygon GeoJSON hợp lệ (EPSG:4326, lon/lat).

### 4.3. Basin Analytics — Chi tiết lưu vực

**Detail drawer:** basin ID, mức ưu tiên, thứ hạng, lý do gắn cờ, freshness, assessment time, cửa sổ đã chọn (1h/3h/6h), E_w và R_w (mm), ngưỡng riêng, CN nền/CN chọn, ARC, độ ẩm đầu đợt và link mở trang chi tiết.

**Trang chi tiết:**

| Tab | Nội dung |
|---|---|
| Overview | Mức ưu tiên, thứ hạng, hai tín hiệu, ngưỡng, đặc trưng địa hình, lý do đánh giá |
| Weather | GSMaP rainfall intensity/accumulation, độ ẩm 0–7 cm, runoff nguồn khí tượng, provenance |
| Hydrology | Mã đợt mưa, CN nền/CN chọn, ARC, P tích lũy, S, Iₐ, E tích lũy, ΔE, E_w, R_w, tỷ số vượt ngưỡng |
| Upstream | Danh sách basin thượng/hạ lưu, topology và travel time nếu có; chỉ là quan hệ không gian, không dùng để cộng lưu lượng vào mô hình mới |
| Exposure | Dân cư, công trình, đường có khả năng phơi nhiễm |
| History | Sự kiện liên quan và evidence |
| Intensive monitoring | Session, lý do trigger, điểm sampling, minutely forecast revisions, forecast expiry, provisional outlook (P2) |

**Wireframe nội dung phân tích (desktop):**

```text
┌─────────────────────────────────────────────────────────────────┐
│ Basin ID | Mức ưu tiên | Hạng | Cửa sổ w | Nguồn / Freshness   │
├───────────────────────────────┬─────────────────────────────────┤
│ Mưa dư E_w / ngưỡng T_E       │ Runoff R_w / ngưỡng T_R         │
│ Ratio E_w/T_E                 │ Ratio R_w/T_R                   │
├───────────────────────────────┴─────────────────────────────────┤
│ CN nền | ARC I/II/III | CN chọn | Độ ẩm đầu đợt | Fallback    │
│ Đợt mưa: event ID / start | CN giữ cố định trong đợt             │
├─────────────────────────────────────────────────────────────────┤
│ Chart 1: mưa từng khoảng + mưa tích lũy P từ đầu đợt             │
│ Chart 2: độ ẩm 0–7 cm + marker giá trị dùng ở đầu đợt             │
│ Chart 3: E tích lũy + ΔE từng khoảng                            │
│ Chart 4: E_w và R_w với ngưỡng riêng (hai panel cùng trục time)   │
├─────────────────────────────────────────────────────────────────┤
│ Giải thích gắn cờ | Coverage / DQ / nguồn / revision            │
│ Kịch bản thay đổi mưa (optional) | Xem địa điểm cần rà soát (KG) │
└─────────────────────────────────────────────────────────────────┘
```

Charts dùng ECharts. Đơn vị tách rõ mm, mm/h và m³/m³; CN không có đơn vị. E_w và R_w là hai tín hiệu riêng, không cộng chúng hoặc chuyển thành lưu lượng m³/s. Forecast nên vẽ nét đứt và đánh dấu thời điểm phát hành/thu nhận. Marker đầu đợt giải thích tại sao CN không thay đổi khi độ ẩm cập nhật giữa đợt.

Risk explanation sinh từ kết quả Gold và reason codes, ví dụ cả hai tín hiệu vượt ngưỡng hoặc chỉ E_w vượt ngưỡng, R_w thiếu. Hiển thị CN fallback, coverage và quality; không thay null thành 0.

**What-if (tùy chọn):** thay đổi lượng mưa đầu vào của đợt, chạy lại SCS–CN phía backend với CN đã chọn, tính lại E và E_w; giữ R_w từ bản chạy khí tượng làm tham chiếu. Gắn nhãn kịch bản, không ghi đè assessment chính. Không mô phỏng lại runoff khí tượng hoặc tuyên bố dự báo ngập.

**Nghiệm thu:** series khớp Gold/Silver đã publish, tooltip có timestamp/đơn vị/nguồn; CN cố định trong một đợt; hiển thị đúng hai tín hiệu/ngưỡng, missing/fallback và lý do xếp hạng; upstream list khớp topology; không hiển thị chỉ số chưa tính như số liệu thật.

**Bổ sung v2 — panel Current / Projected / Intensive monitoring:**

```text
┌─────────────────────────────────────────────────────────────────┐
│ Basin ID | Current: MONITOR | Outlook +1h: PRIORITY_REVIEW        │
│ Window [1h] [3h*] [6h] | target time | as-of | config             │
├─────────────────────────────────────────────────────────────────┤
│ 1h / 3h / 6h comparison: E/threshold | R/threshold | group      │
│ Context 12h/24h | CN nền/chọn | ARC | storm start | soil moisture │
├─────────────────────────────────────────────────────────────────┤
│ Rainfall: GSMaP | estimated gap (if any) | IFS | Tomorrow.io     │
│ Forecast horizon [15m] [30m] [60m] | latest vs prior revision    │
│ Projected excess rainfall | E_w / R_w at target | provenance     │
├─────────────────────────────────────────────────────────────────┤
│ Session ACTIVE | 3 points (demo) | last poll | expiry | quota    │
│ Primary priority remains; provisional signal / coverage / reason │
└─────────────────────────────────────────────────────────────────┘
```

Rainfall chart dùng timestamp thật, GSMaP phần đã thu nhận, bridge có pattern, forecast IFS/Tomorrow.io nét đứt và vùng nền phân biệt. Cường độ mm/h và lượng tích lũy mm ở panel/axis riêng; forecast minutes không được nối bằng nét observed. Hiển thị model run/issued time nếu có, retrieved_at, target/valid interval, last primary assessment, revision ID, expiry. Không giả định 60 giá trị là 60 lần model update. Forecast comparison phải căn cùng valid_time. Multi-window threshold chart tách hai tín hiệu, null hiển thị “Thiếu dữ liệu”; threshold chưa khóa hiển thị experimental. Session tab chỉ mở khi có session hoặc lịch sử, hiển thị point coverage, `WAITING_FOR_QUOTA`, `DEGRADED`, `COOLDOWN`, `CLOSED`. Forecast hết hạn chuyển stale, không giảm primary; khi primary rebase, cả summary/chart cùng snapshot version mới. What-if giữ runoff nguồn làm tham chiếu, không thay đổi session hoặc production assessment.

### 4.4. Impact & Knowledge Graph

**Mục tiêu:** Giải thích quan hệ và khả năng lan truyền/phơi nhiễm.

Layout gồm map bên trái, graph explorer hoặc bảng kết quả bên phải; đồng bộ node được chọn với feature trên map.

Node đề xuất: `Basin`, `RiverReach`, `RoadSegment`, `Facility`, `Settlement`/`AdminArea`, `FloodEvent`. Tên cụ thể theo KG contract khi triển khai.

| Quan hệ khái niệm | Mục đích |
|---|---|
| Basin FLOWS_TO Basin | Truy vết thượng/hạ lưu |
| Basin DRAINS_VIA RiverReach | Liên kết mạng sông |
| RoadSegment INTERSECTS Basin | Xác định đoạn đường phơi nhiễm |
| Basin CONTAINS/INTERSECTS Facility | Công trình nằm trong/giao vùng đánh giá |
| RoadSegment CONNECTS_TO RoadSegment | Hỗ trợ road topology (hoặc graph node/edge riêng) |
| FloodEvent AFFECTS/RELATED_TO Basin | Liên kết sự kiện, cần evidence và confidence |

Truy vấn mẫu: downstream của basin nguy cơ cao; các công trình nằm trong vùng nguy cơ; đoạn đường giao basin; cơ sở y tế có thể bị ảnh hưởng tiếp cận. Cho phép giới hạn hop (mặc định 1–2), node count (ví dụ 100), filter loại node/edge để tránh hairball graph. Phân biệt quan hệ không gian tĩnh với kết luận tác động động theo thời điểm.

**Luồng nghiệp vụ tự động:** assessment đổi (kể cả giảm/hết cờ, provisional expiry, graph/policy đổi) → Airflow `gold_impact_and_publish` → Neo4j versioned traversal → materialize `gold.impact_contribution`, `gold.basin_impact`, `gold.road_segment_impact`, `gold.facility_impact` → DQ/lineage → `meta.risk_release_manifest`. Dashboard lấy impact đã tính từ Gold, không query KG mới để quyết định road status. Khi chọn basin/road/facility, đọc contribution đã publish; query Neo4j đúng graph_version chỉ để mở rộng explanation. Nếu graph version unavailable, hiển thị evidence Gold và báo không mở rộng graph, không thay bằng graph khác. Downstream potential không tự biến thành hazard/closure. Road layer phân biệt EXCLUDED_RISK, EXCLUDED_UNKNOWN, EXCLUDED_CONFIRMED_CLOSURE, ELIGIBLE bằng màu và label; ELIGIBLE không phải confirmed open.

**Exposure output:** dân số ước tính, số công trình, chiều dài đường giao vùng nguy cơ, nguồn/phương pháp tính. Dedupe theo ID; không cộng lặp dân số khi nhiều basin/đối tượng giao nhau. Chiều dài tính bằng CRS metric phù hợp.

**Nghiệm thu:** graph có provenance/snapshot tương ứng map; truy vấn giới hạn; node click highlight đúng; không gọi exposure là thiệt hại xác nhận.

### 4.5. Emergency Routing — loại cạnh đường nguy cơ

**Mục tiêu:** so sánh shortest/fastest baseline (chỉ để đối chiếu) với tuyến ứng viên không đi qua cạnh bị loại theo nguy cơ đã đánh giá.

```text
┌────────────────────┬───────────────────────────────────────────────┐
│ Origin / click map │ Map: road network + hazard overlay           │
│ Destination / POI  │ Baseline (reference only)                    │
│ Release / target   │ Candidate — avoid flagged basins             │
│ Current/Lookahead  │ Excluded roads + reasons                     │
│ [Compare routes]   │ NO_ROUTE / NO_RELIABLE_ROUTE if necessary     │
├────────────────────┴───────────────────────────────────────────────┤
│ Distance | Travel estimate | Excluded edges | Coverage | Caveat   │
└────────────────────────────────────────────────────────────────────┘
```

**Routing policy — `strict_basin_exclusion_v1`:** Hard exclusion là yêu cầu đã chốt; lựa chọn bảo thủ cho MVP là ánh xạ “basin có nguy cơ” thành `MONITOR` hoặc `PRIORITY_REVIEW` trong `effective_priority` (3h mặc định, MAX_PRIORITY chỉ sau hiệu chỉnh). Mọi directed road edge có giao cắt không gian hợp lệ với ít nhất một basin như vậy bị loại khỏi graph ứng viên, không tăng trọng số rồi vẫn cho phép đi qua. `NOT_FLAGGED` chỉ đủ điều kiện khi dữ liệu/mapping đầy đủ và còn hiệu lực; `NO_DATA`, `STALE`, `PARTIAL` không đủ để xác nhận không có cờ thì loại theo chính sách strict. Bằng chứng đóng đường còn hiệu lực cũng loại cạnh. Downstream potential đơn thuần không phải hazard của basin đích, không tự loại road hạ lưu nếu basin đích chưa được gắn cờ và không có bằng chứng đóng đường. Đây là chính sách tránh vùng nguy cơ của đồ án, không phải xác nhận ngập/đường bị đóng ngoài thực tế. Không tự mở lại cạnh vì thiếu dữ liệu hoặc forecast giảm. Không có đường hợp lệ thì trả `NO_ROUTE`/`NO_RELIABLE_ROUTE`, không fallback sang đường bị loại. Baseline không áp dụng lớp cấm do mô hình, chỉ để đối chiếu và vẫn tôn trọng đóng đường xác nhận, hướng đi/access.

Road graph directed, tôn trọng one-way/access/closure evidence; snap origin/destination trong tolerance và không bypass vùng bị loại. Join Gold `road_segment_impact` bằng `release_id`, `target_time`, `road_edge_id`, `road_version`; bulk load states, loại mọi cạnh `is_routing_excluded=true`, sau đó Dijkstra/A* với `base_cost(e)=length_m` hoặc estimated travel time. Không còn lambda slider, weighted cost hoặc penalty. Baseline vẫn loại confirmed closure; hiển thị đường nguy cơ nếu đi qua để so sánh, không gắn nhãn sơ tán. Candidate không chứa edge bị loại. Nếu origin/destination không thể nối vào graph hợp lệ, trả reason code, không snap xuyên vùng nguy cơ.

- Current/snapshot mode: dùng trạng thái tại target được chọn trong release.
- Conservative mode: dùng hợp các edge bị loại ở mọi target cần thiết trong lookahead đã chọn, tối đa +6h. Nếu thiếu coverage hoặc quá horizon, `NO_RELIABLE_ROUTE` hoặc tính lại trong horizon hợp lệ; không nội suy trạng thái an toàn giữa các mốc. Nếu dự kiến đi lâu hơn lookahead thì mở rộng và tính lại nếu có dữ liệu. Time-dependent routing không thuộc MVP.
- Freeze release và policy cho cả hai tuyến. Chart selector 1h/3h/6h không tự đổi policy route. Provisional đã đủ điều kiện có thể nâng effective và tạo exclusion ở release mới; experimental chỉ overlay. Khi release mới, route cũ đánh dấu outdated, cho tính lại; không trộn risk của release mới vào tuyến cũ.
- UI hiển thị road status, blocking basin IDs, evidence, distance/ETA ước tính, coverage, target, lý do không có candidate; phân biệt mạng disconnected với thiếu dữ liệu. Không tự fallback sang baseline khi candidate không tồn tại. Không coi POI là nơi sơ tán xác nhận.

**Nghiệm thu:** đồ thị nhỏ có đường ngắn đi qua MONITOR/PRIORITY_REVIEW phải bị loại tuyệt đối; chọn đường vòng hoặc NO_ROUTE; nhiều basin giao edge chỉ mở lại khi tất cả hết cờ và coverage OK. Test unknown/stale, future target trong lookahead, confirmed closure, one-way, origin mắc trong vùng bị loại, reproducibility theo release. Không tuyên bố tuyến an toàn.

### 4.6. Historical Replay — chế độ phát lại trận lũ

Danh sách sự kiện lọc theo ngày, địa danh, hazard type, confidence/review status. Event detail hiển thị thời gian xảy ra (khác published_at), vị trí, basin liên quan, tác động được trích xuất, nguồn URL, evidence và độ chính xác geocoding. Nhiều bài báo về cùng sự kiện không đếm thành nhiều trận lũ.

#### 4.6.1. Live và Replay dùng cùng màn hình nghiệp vụ

| | Live | Historical Replay |
|---|---|---|
| Đồng hồ | Theo dữ liệu hiện hành và mốc cập nhật mới nhất. | Theo trận lũ và slot đã chọn, điều khiển bằng Play/Pause, tua, đổi tốc độ, bước trước/sau. |
| Phân tích | Mưa đã thu nhận, CURRENT và PROJECTED khi nguồn sẵn sàng. | Mưa và CURRENT được tái tính tại từng slot. Có thể xem PROJECTED từ forecast đã archive đúng as-of. |
| Tác động và tuyến đường | Đọc effective/impact đã materialize trong release công bố, dùng road graph cùng version. | Cùng impact engine, lưu Gold release cho mỗi slot với graph/version ghim; routing on-demand trên edge state của slot. |
| Cập nhật | Refresh theo lần publish. Live có thể kích hoạt controller giám sát. | Chỉ đổi frame khi đồng hồ mô phỏng di chuyển. Replay chỉ đọc và tính trong phạm vi kịch bản. |

Dùng chung Overview, Map, Basin Analytics, Impact/KG, Routing và trạng thái chọn basin/layers. Khi vào Replay, top bar hiện tên sự kiện, chế độ tái dựng, giờ mô phỏng và phiên bản dữ liệu. Timeline có marker khoảng thời gian được ghi nhận, nguồn/coverage và những slot bị thiếu. Giữ basin, điểm xuất phát/đích và policy routing khi tua. Khi đổi slot, map, KPI, chart, impact và route cùng nhận context mới. Trả lời API đến muộn cho slot trước bị bỏ qua. Khi trở về Live, đọc lại assessment hiện hành.

#### 4.6.2. Chuẩn bị một đợt và chạy theo slot

1. **Chọn sự kiện Sơn La** và revision bằng chứng. Dùng mốc sự kiện theo độ chính xác thực có. Chọn khoảng hiển thị trước, trong và sau sự kiện, rồi đọc thêm đoạn warm-up đủ để khởi tạo đợt mưa, độ ẩm tiền kỳ và cửa sổ dài nhất được hiển thị. Giữ riêng giờ xảy ra mưa, giờ sự kiện được báo cáo và giờ phát lại.
2. **Chuẩn bị run một lần.** Kiểm tra coverage theo basin và thời gian. Ghim snapshot khí tượng, CN, geometry, road graph, mapping, dân số, công trình và cấu hình đánh giá. Job batch tính tiến theo thứ tự slot, cập nhật P/E từ đầu đợt. Khoảng khô chỉ được xác nhận bằng dữ liệu đủ đến slot đang tính. Nhịp demo mặc định một giờ theo dữ liệu lịch sử. Cửa sổ đánh giá mặc định 3 giờ. Ví dụ slot 10:00 đọc lượng tích lũy trong `[07:00,10:00)` và trạng thái SCS–CN từ đầu đợt.
3. **Công bố timeline.** Mỗi slot trỏ tới `release_id` của assessment + impact đã lưu tại Gold; chỉ đọc slot có manifest PUBLISHED. Slot thiếu vẫn xuất hiện với `PARTIAL` hoặc `NO_DATA`. Khi Play hoặc tua, API đọc đúng kết quả slot, có thể tải trước vài frame theo release_id. Chạy lại với dữ liệu hoặc tham số mới tạo run mới. SCS–CN và ingestion không chạy lại theo từng lần bấm.
4. **Tính tác động và tuyến theo slot.** Batch replay gọi chung Impact Engine/KG, materialize contribution và impact Gold trước publish từng slot; không tính lại impact khi tua. Dedupe đối tượng giao nhiều basin. Giữ hai tuyến cùng release/graph, origin, destination và policy tại slot. Candidate lọc cạnh giao basin được gắn cờ; chỉ route được tính on-demand. Hiển thị cạnh bị loại, độ phủ, thay đổi chiều dài hoặc `NO_ROUTE`/`NO_RELIABLE_ROUTE`. Khi thiếu graph hay assessment đủ điều kiện, báo thiếu dữ liệu. Các tuyến là kịch bản theo từng mốc, không mô phỏng một chuyến xe đang di chuyển qua nhiều mốc.

#### 4.6.3. Quy tắc chọn dữ liệu quá khứ

- **Retrospective reconstruction — mặc định demo.** Dùng GSMaP Standard và ERA5-Land theo snapshot cố định. Có thể dùng revision final được công bố sau sự kiện. Tại slot `t`, mưa/runoff dùng phần interval kết thúc đến `t`. Độ ẩm tiền kỳ chọn trước đầu đợt. UI ghi “Tái dựng từ dữ liệu lịch sử”. Nếu chỉ có road graph, dân số hay công trình hiện có, UI ghi rõ năm hoặc phiên bản và “Tác động/tuyến giả định trên dữ liệu hạ tầng hiện có”.
- **Operational as-of replay — khi có archive.** Tại slot `t`, nguồn và revision phải khả dụng, được hệ thống tiếp nhận và đủ điều kiện công bố đến `t`. Bản tái tính có thời điểm công bố mới, giữ bằng chứng đầu vào đủ điều kiện tại `t`. Forecast có thể có target sau `t` nếu run đã được phát hành và tiếp nhận đúng hạn. Thành phần hạ tầng/phơi nhiễm thiếu lịch sử hiện diện thì báo thiếu dữ liệu cho chế độ này. Bằng chứng sự kiện tìm được sau đó hiển thị như lớp đối chiếu có nhãn, tách khỏi thông tin tại `t`.
- Forecast IFS, Tomorrow.io và trạng thái monitoring trong Replay chỉ có khi archive phù hợp. Run Replay dùng tập kết quả riêng và không kích hoạt poll, quota, cảnh báo Live hay ghi đè cache Live.

**Nghiệm thu.** Chọn được một sự kiện thật đã rà coverage. Qua nhiều mốc, bản đồ mưa, nguy cơ, tác động và hai tuyến dùng cùng context. Tua về một mốc trả đúng set/graph cũ. Giao diện hiển thị thiếu dữ liệu, độ chính xác sự kiện và năm hạ tầng. [Contract run và slot](schema_contract/data.md#historical-replay--run-và-slot)

### 4.7. Data Operations (P2)

Chỉ dành cho admin: source freshness, provider outage, pipeline run status, missing slot, acquisition watermark, DQ pass/warning/reject/fatal, quarantine, snapshot lineage. Streaming thêm Kafka lag, state size, checkpoint, late-event count, watermark-dropped count nếu triển khai.

Streaming DataOps bổ sung: candidate/active/deferred, points, quota reserved/used/remaining, provider reset, HTTP 429, actual forecast cadence, freshness, base version mismatch và reconciliation status.

MVP DataOps dùng Airflow UI + Trino saved queries/ops views, CLI/reprocess và MinIO console. Khi làm custom UI, ưu tiên read-only. Retry/reprocess phải có quyền, confirmation, audit log và idempotency; không cho sửa trực tiếp Gold hay bypass quarantine tùy ý.

## 5. Data serving và hợp đồng dữ liệu

### 5.1. Logical datasets cần phục vụ frontend

Tên dưới đây là **đề xuất logical views**, không xác nhận đã tồn tại trong schema. Đối chiếu data contract của repo trước khi tạo bảng; ưu tiên view hoặc projection nếu không cần materialize.

| Logical dataset | Grain / key | Nội dung |
|---|---|---|
| `serving.basin_geometry` | basin_id | geometry, bbox, area, topology key |
| `serving.basin_static_features` | basin_id, feature_version | elevation, slope, relief, soil, land cover, CN nền ARC II, CN ARC I/III, valid area coverage, mapping version |
| `serving.basin_weather_series` | basin_id, variable, valid_time, revision/source | value, unit, source, available_at, quality |
| `serving.basin_hydrology_series` | basin_id, rain_event_id, interval, configuration_id, revision (window_hours nếu chứa rolling metrics) | P tích lũy, CN chọn, ARC, độ ẩm đầu đợt, S, Iₐ, E tích lũy, ΔE, E_w, R_w, source/version |
| `serving.basin_hazard_assessment` | basin_id, assessment_type, as_of_time, target_time, window_hours, configuration_id, revision | rain_event_id, window, CN/ARC, E_w/R_w, ngưỡng, ratios, priority_level, priority_rank, reason codes, quality/coverage, source/version |
| `serving.basin_exposure` | basin_id, exposure_snapshot_id | population, facility count, exposed road length |
| `serving.road_basin_mapping` | road_edge_id, road_version, basin_id, basin_version | overlap length, mapping version |
| `gold.basin_effective_assessment` | release_id × basin/version × target_time | Primary/provisional/effective state |
| `gold.impact_contribution` | release_id × source basin/version × target entity/version × impact_type × target_time | Evidence, eligible_for_exclusion |
| `gold.basin_impact` | release_id × target basin/version × target_time | Downstream potential |
| `gold.road_segment_impact` | release_id × road_edge_id/road_version × target_time | Dense road state, routing_status, is_routing_excluded, blocking_basin_ids |
| `gold.facility_impact` | release_id × facility/version × target_time | Exposure state |
| `meta.risk_release_manifest` | release_id | Published generation, target grid, graph/road/basin versions, snapshot refs, coverage |
| `serving.flood_event_evidence` | event_id, evidence_id | event time, location, source URL, confidence |
| `serving.basin_assessment_summary` | basin_id, type, as_of, target, policy, revision | summary priority, rank, trigger window, child IDs |
| `serving.basin_early_warning_signal` | basin_id, as_of, target, window, config, revision | provisional signal, base ID, source mix, coverage, expiry (P2) |
| `serving.basin_minutely_forecast` | basin_id, forecast_set_id, valid interval, mapping_version | estimated rainfall, point coverage, revisions (P2) |
| `serving.monitoring_sessions` | session_id, state_revision | trigger, status, points, quota/last poll, freshness (P2) |
| `ops.*` | tùy metric | views từ Meta, quarantine, source inventory |

Không tạo namespace `serving` vật lý bắt buộc; các tên `serving.*` phía trên chỉ là logical API projection/SQL view nếu cần, không copy data. FastAPI query trực tiếp Silver/Gold qua Trino và manifest. Không tạo thêm bản sao vô điều kiện. Dữ liệu hình học tĩnh có thể cache theo version; dynamic metrics trả riêng theo ID để giảm payload.

### 5.1.1. Release publication và cập nhật dashboard

Trong giai đoạn dựng API, frontend kiểm tra `GET /api/v1/impact/releases/latest` theo chu kỳ. Khi nối Live, SSE báo `provisional.updated` và `release.published`. Chỉ đổi tác động và trạng thái đường sau khi đọc được manifest `PUBLISHED` và đầu ra của release mới. Frontend tải dữ liệu của release mới trước khi swap context; ignore response cũ về muộn; keep selected basin/target nếu còn hợp lệ. Tất cả endpoint nghiệp vụ nhận `release_id` + `target_time`, echo versions. Chart window chỉ là detail filter; route dùng effective policy của release. Nếu BUILDING/FAILED, giữ release cũ với freshness warning; nếu stale/expired không cung cấp live candidate dựa trên dữ liệu cũ, yêu cầu rebuild. Chưa có manifest trả NO_DATA/503. Không join latest từng bảng, không query Neo4j mỗi refresh. Static geometry từ Silver cùng version có thể cache. Gold plan là nguồn chuẩn cho grain/SQL/DQ và retention.

### 5.2. Temporal contract

| Trường | Ý nghĩa |
|---|---|
| `release_id` / `generation` | Phiên công bố nhiều bảng / thứ tự công bố LIVE, khác Iceberg snapshot_id |
| `graph_version`, `road_version`, `basin_version` | Phiên thực thể pin theo manifest |
| `valid_time` | Thời điểm giá trị khí tượng/thủy văn mô tả |
| `assessment_time` / `target_time` | Cuối cửa sổ đánh giá, có thể ở tương lai; assessment_time chỉ là alias nếu giữ tương thích |
| `window_hours` | Độ dài cửa sổ, khác forecast lead |
| `observation_cutoff` | Cuối phần mưa vệ tinh hợp lệ liên tục; không mặc định bằng now |
| `forecast_lead_minutes`, `expires_at` | Horizon và thời điểm provisional không còn đủ điều kiện |
| `model_run_time` / `issued_at` | Thời điểm chạy/phát hành nếu nguồn cung cấp |
| `available_at` | Thời điểm dữ liệu được biết là khả dụng, theo policy nguồn |
| `retrieved_at` | Thời điểm project thu nhận nguồn |
| `published_at` | Thời điểm output đủ điều kiện phục vụ |
| `as_of_time` | Mốc giới hạn thông tin được phép sử dụng |
| `window_start`, `window_end` | Cửa sổ aggregation, quy ước [start, end) |
| `slot_time`, `slot_index` | Đồng hồ mô phỏng và thứ tự frame của Replay. Với CURRENT retrospective, slot là cuối cửa sổ. Với as-of, slot là mốc giới hạn thông tin và target đến từ assessment được chọn. |

API timestamps ISO 8601 UTC; UI hiển thị Asia/Ho_Chi_Minh (UTC+7). Đối với operational replay, kiểm tra cả availability và system visibility/publish; không dùng timestamp giả thay cho unknown. Dữ liệu interval-based phải giữ window/đơn vị đúng, không cộng dồn các forecast revision chồng lấn.

### 5.3. Quality và provenance

Mỗi dynamic response cần có `data_status` (OK/STALE/NO_DATA/PARTIAL), `source`, `quality_status`, `release_id` và `snapshot_id`/versions phù hợp, thời điểm đánh giá/thu nhận, và coverage nếu có. Khi không đủ dữ liệu: value null, reason code rõ ràng. Không bỏ qua reject/fatal policy của lakehouse. Chỉ đọc output đã publish và được phép sử dụng downstream; không ghép snapshot không tương thích mà không ghi rõ.

### 5.4. Phương pháp đánh giá và contract đa cửa sổ

**Nguồn đặc tả:** `FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md` là nguồn chính cho thuật toán, temporal contract, ngưỡng, ranking, kiểm chứng; `FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md` là nguồn chính cho adaptive controller, sampling, quota, revision và reconciliation. Web chỉ consume kết quả đã publish, không triển khai lại công thức trong browser.

```mermaid
flowchart TD
    A[HYSOGs250m + Land cover + TR-55] --> B[CN nền ARC I II III]
    C[SM trước đợt] --> D[Chọn CN cố định theo đợt]
    B --> D
    E[GSMaP NOW / Standard] --> F[Storm state + SCS-CN delta E]
    D --> F
    F --> G[Rolling 1h 3h 6h]
    H[IFS runoff] --> G
    G --> I[CURRENT assessment]
    J[IFS rainfall forecast] --> K[Clone state + PROJECTED assessment]
    F --> K
    H --> K
    I --> L[Adaptive monitoring controller]
    K --> L
    L --> M[Tomorrow.io minutely forecast]
    M --> N[STREAMING PROVISIONAL]
    F --> N
    H --> N
    I --> O[Gold impact DAG + versioned KG]
    K --> O
    N --> O
    O --> P[Gold effective and impacts + manifest]
    P --> Q[Trino / Web GIS / Routing]
```

CN nền theo diện tích, ARC chọn từ độ ẩm 0–7 cm trước đợt, thiếu/cũ fallback CN nền có cờ. P tích lũy từ đầu đợt, S = 25400/CN − 254, Ia = 0.2S, E=0 nếu P≤Ia, nếu không E=(P−Ia)^2/(P−Ia+S). ΔE tính từ hiệu E tại hai đầu interval trong cùng đợt. Tổng hợp ΔE và runoff mm trên cùng interval không chồng lấn; không reset P theo window. GSMaP NOW cập nhật 30p không mặc định có lượng mưa 30p độc lập; UI hiển thị cadence và interval thực. 12h/24h là bối cảnh. IFS projected và Tomorrow.io provisional clone trạng thái, không sửa actual state. Tomorrow.io chỉ cập nhật mưa forecast, runoff và độ ẩm từ các nguồn khí tượng do cấu hình chọn, CN giữ cố định. Không chuyển mưa dư thành lưu lượng hoặc cộng E với R.

| E_w | R_w | priority_level | data_status |
|---|---|---|---|
| Đạt | Đạt | PRIORITY_REVIEW | OK nếu hợp lệ |
| Đạt | Dưới | MONITOR | OK |
| Dưới | Đạt | MONITOR | OK |
| Dưới | Dưới | NOT_FLAGGED | OK |
| Đạt | Thiếu (hoặc ngược lại) | MONITOR | PARTIAL |
| Dưới | Thiếu (hoặc ngược lại) | NOT_FLAGGED | PARTIAL |
| Thiếu | Thiếu | NO_DATA | NO_DATA |

Ngưỡng dương riêng theo window, nguồn, config và assessment type; đạt nghĩa ≥. Ranking ratio = max tỷ số hợp lệ; sort nhóm, ratio giảm dần rồi basin_id. 3h mặc định trước hiệu chỉnh; `MAX_PRIORITY` sau validation chọn nhóm cao nhất trong các window 1/3/6h, không trộn E và R khác window. Summary phải ghi trigger window và policy. Thiếu/stale không đồng nghĩa safe. Không hiển thị probability; nếu threshold chưa hiệu chỉnh chỉ gắn EXPERIMENTAL. Streaming provisional không ghi đè/hạ mức primary; nếu đủ điều kiện escalation có thể nâng effective và hard exclusion qua impact release; experimental chỉ hiển thị signal riêng. Khi GSMaP cập nhật, rebase và reconcile bằng source priority, giữ forecast history.

| Field | Ý nghĩa |
|---|---|
| `assessment_id`, `assessment_type`, `configuration_id`, `threshold_version` | ID/version; CURRENT, PROJECTED hoặc STREAMING_PROVISIONAL |
| `rain_event_id`, `event_start`, `event_end` | Đợt mưa; end nullable |
| `cn_base`, `cn_selected`, `arc_class`, `cn_fallback` | CN và provenance |
| `soil_moisture_at_event_start`, `soil_moisture_valid_time` | SM đầu đợt (m³/m³) |
| `rain_event_accum_mm`, `retention_s_mm`, `initial_abstraction_mm`, `excess_event_accum_mm`, `excess_increment_mm` | P, S, Ia, E, ΔE |
| `as_of_time`, `target_time`, `window_start/end`, `window_hours`, `observation_cutoff`, `forecast_lead_minutes` | Temporal contract; `assessment_time` nếu giữ API cũ phải là alias rõ của target_time |
| `rainfall_mm`, `excess_rainfall_mm`, `runoff_mm` | Tín hiệu theo window, nullable độc lập |
| `excess_threshold_mm`, `runoff_threshold_mm`, `excess_ratio`, `runoff_ratio`, `ranking_ratio` | Ngưỡng và tỷ số |
| `priority_level`, `priority_rank`, `reason_codes`, `aggregation_policy_id`, `trigger_window_hours` | Nhóm/xếp hạng/giải thích; summary hoặc từng window |
| `rain_source`, `soil_moisture_source`, `runoff_source`, `runoff_variable`, `source_revisions` | Provenance |
| `coverage`, `data_status`, `quality_status`, `published_at`, `snapshot_id` | Chất lượng, version; coverage riêng từng tín hiệu |
| `base_assessment_id`, `forecast_revision_ids`, `expires_at`, `monitoring_session_id` | Chỉ với provisional |

Kiểm chứng theo file phương pháp: bốn cấu hình gốc (mưa 3h/P99 chỉ là baseline nghiên cứu, không phải B0–B3 cũ), thêm multi-window và adaptive refinement. Calibration/test chia theo đợt; giữ coverage, top-5 recall, rank, workload và lead time khi có giờ tin cậy. Không tạo forecast Tomorrow.io quá khứ giả, phân biệt ERA5-Land retrospective với IFS operational replay.

## 6. REST API đề xuất

Prefix `/api/v1`; typed schemas bằng Pydantic; OpenAPI docs; HTTP error nhất quán. Endpoint dưới đây là contract dự kiến.

| Method & endpoint | Params chính | Response |
|---|---|---|
| GET `/api/v1/impact/releases/latest` | scope_id, run_mode, product_view | PUBLISHED manifest, release_id, generation, target grid, versions, freshness |
| GET `/overview` | release_id, target_time, window_hours, assessment_type, policy | KPI, signals, freshness, version |
| GET `/basins/geometry` | release_id hoặc basin_version, bbox, simplify | GeoJSON FeatureCollection, geometry_version |
| GET `/basins/assessment` | release_id, as_of_time, target_time, window_hours, assessment_type, layer, policy | metrics keyed by basin_id, legend |
| GET `/basins/{id}` | release_id, as_of_time, target_time, window_hours, assessment_type | static + effective/primary/provisional thuộc release |
| GET `/basins/{id}/series` | release_id, target_time, variable, start, end, as_of_time, window_hours, assessment_type | ordered time series + units/provenance |
| GET `/basins/{id}/network` | release_id, direction, max_hops | upstream/downstream nodes and edges |
| GET `/layers/{layer}` | release_id, target_time, bbox, zoom, time, limit | feature collection hoặc tile metadata |
| GET `/impact/basins/{id}` | release_id, target_time | Gold exposure counts + contribution/feature refs |
| GET `/map/basin-risk` | release_id, target_time, bbox | Effective priority + downstream potential + basin geometry |
| GET `/map/road-risk` | release_id, target_time, bbox | Gold road state + geometry/version, excluded status/reasons |
| GET `/map/facility-risk` | release_id, target_time, bbox | Gold facility exposure + geometry/version |
| GET `/impact/{type}/{id}` | release_id, target_time | Gold contribution/impact/evidence |
| GET `/graph/subgraph` | release_id, target_time, basin_id, depth, types | version-pinned explanation, nodes/edges, truncated flag |
| POST `/routing/compare` | release_id, target_time, origin, destination, mode, cost_mode, departure_time, lookahead_minutes, routing_policy_id | baseline + candidate or NO_ROUTE/NO_RELIABLE_ROUTE, exclusion reasons, coverage, warnings |
| GET `/events` | from, to, location, type, cursor | event list, pagination |
| GET `/events/{id}` | — | event + evidence + linked basins |
| GET `/events/{id}/replay` | event revision (optional) | Run đã công bố, coverage, kiểu tái dựng, cấu hình và phiên bản dữ liệu. |
| POST `/events/{id}/replay-runs` | event revision, replay kind, range, slot cadence, configuration ID | Tùy chọn sau demo. Chuẩn bị bất đồng bộ một run hoặc trả run trùng cấu hình và snapshot. |
| GET `/replay-runs/{runId}` | — | Metadata, trạng thái run và timeline gồm slot index, timestamp, coverage, published release_id refs. |
| GET `/basins/{id}/outlook` | release_id, as_of_time, horizons, windows | IFS projected series, eligible assessment IDs |
| GET `/basins/{id}/forecast/minutely` | release_id, as_of_time, revision_id | forecast 0–60m, points/coverage/expiry (P2) |
| GET `/monitoring/sessions` | basin_id, status, cursor, as_of_time | sessions/trigger/points/last poll (P2) |
| GET `/monitoring/quota` | budget_day | cap, used/reserved/remaining, reset (P2/admin) |
| GET `/api/v1/live/events` | SSE | Thông báo bản tạm Live và release đã công bố |
| GET `/ops/health` | source, scope | freshness/run status (P2/admin) |
| GET `/ops/quality` | dataset, time range | DQ/quarantine summary (P2/admin) |

Các API dùng chung cho map, chart, overview, impact, graph và routing nhận
`view_mode`. Với `view_mode=replay`, client gửi `replay_run_id` và
`slot_index` để backend tra published release của slot. `view_mode=live`
dùng release_id đã chọn từ manifest; `view_mode=replay` resolve slot thành release_id đã publish. Mọi dynamic endpoint pin cùng release_id/target_time và versions, kể cả các params as_of_time ở bảng trên (chỉ lọc trong release, không tự chọn latest). API echo context trong response. Cache
Replay theo run, slot, bộ lọc và tham số routing. Các đường dẫn Live giữ cache
riêng. Series nghiệp vụ cắt theo slot đang xem, còn timeline tổng thể có thể
hiện marker của toàn sự kiện. Route dùng `cost_mode` để chọn DISTANCE hoặc TRAVEL_TIME; `mode` là CURRENT hoặc CONSERVATIVE (SNAPSHOT là alias nếu cần).

Ví dụ response giả lập (không phải dữ liệu thật; CN và ngưỡng chỉ để minh họa schema, không phải thông số đã hiệu chỉnh):

```json
{
  "basin_id": "DEMO-082",
  "assessment_type": "CURRENT",
  "assessment_id": "demo-assessment",
  "target_time": "2026-12-02T09:00:00Z",
  "observation_cutoff": "2026-12-02T09:00:00Z",
  "window_hours": 3,
  "threshold_version": "demo-thresholds",
  "as_of_time": "2026-12-02T09:10:00Z",
  "configuration_id": "DEMO_SCS_CN_SM_IFS",
  "rain_event_id": "DEMO-RAIN-001",
  "window_start": "2026-12-02T06:00:00Z",
  "window_end": "2026-12-02T09:00:00Z",
  "cn_base": 72,
  "cn_selected": 85,
  "arc_class": "III",
  "soil_moisture_at_event_start": 0.38,
  "cn_fallback": false,
  "excess_rainfall_mm": 24,
  "runoff_mm": 12,
  "excess_threshold_mm": 20,
  "runoff_threshold_mm": 10,
  "excess_ratio": 1.2,
  "runoff_ratio": 1.2,
  "ranking_ratio": 1.2,
  "priority_level": "PRIORITY_REVIEW",
  "priority_rank": 1,
  "data_status": "OK",
  "quality_status": "passed",
  "reason_codes": ["EXCESS_THRESHOLD_MET", "RUNOFF_THRESHOLD_MET"],
  "snapshot_id": "demo-snapshot",
  "release_id": "demo-release",
  "graph_version": "demo-graph",
  "road_version": "demo-road",
  "rain_source": "mock_gsmap",
  "runoff_source": "mock_ifs",
  "is_demo": true
}
```

Validate bbox, time range, graph depth, route parameters; parameterize Trino/Cypher queries. Không expose query tùy ý, token, S3 credentials hoặc raw log chứa secrets. CORS giới hạn origin; admin endpoint cần auth nếu deploy. Cache geometry/static theo version; dynamic cache key gồm scope/time/as-of/model/quality policy. Có loading, empty, stale, partial và error states.

Streaming response dùng contract chung nhưng `assessment_type=STREAMING_PROVISIONAL`, target có thể ở tương lai, thêm `base_assessment_id`, `forecast_revision_ids`, `monitoring_session_id`, `expires_at`; không trả level chính thức khi chưa có config ngưỡng phù hợp. SSE báo ID và context của bản tạm hoặc release đã công bố. Client gọi API discovery khi reconnect để lấy đúng phiên bản đang xem. REST polling phục vụ giai đoạn dựng API và dự phòng khi mất SSE. Cache key thêm release_id, graph/road versions, assessment type, window, target, config, policy; latest provisional không có quyền overwrite cache primary.

## 7. Cấu trúc thư mục đề xuất

Giữ web tách khỏi orchestration/data pipeline hiện có. Điều chỉnh theo conventions của repository trước khi implement.

```text
web/
  frontend/
    src/
      app/                  # router, app shell
      pages/                # Overview, Map, Basin, Impact, Routing, Events, Ops
      features/
        map/                # layers, legend, selection, timeline
        basin/              # detail drawer, hydrology charts
        impact/             # exposure, graph explorer
        routing/            # route form, comparison, map overlays
        events/             # list, evidence
        replay/             # event context, timeline, playback controls
        ops/                # optional
      components/           # common UI, freshness, empty/error states
      api/                  # typed clients
      hooks/
      types/
      styles/
      mocks/                # deterministic clearly-labeled demo fixtures
    tests/
  backend/
    app/
      main.py
      api/v1/               # routers
      schemas/              # Pydantic request/response models
      services/             # basin, impact, graph, routing, replay, ops
      repositories/         # Trino, Neo4j, release manifest
      core/                 # config, auth, logging, errors
    tests/
  docs/
    ui_design.md
    api_contract.md
    serving_contract.md
    runbook.md
  docker-compose.web.yml    # optional overlay for current infrastructure
```

Frontend không chứa công thức thủy văn/graph routing chính thức; backend trả kết quả nghiệp vụ đã tính hoặc chạy routing service. Dùng một global selection state cho selected basin, time, replay mode, layers; không giữ các bản sao state không đồng bộ ở nhiều component. Replay dùng chung các feature nghiệp vụ, bổ sung điều khiển thời gian và context run/slot ở cấp app.

Bổ sung module theo cấu trúc hiện có: `features/monitoring/` (session badges, points, forecast revision chart, quota panel), `features/basins/MultiWindowComparison` và `ProjectedOutlook`; backend router/service/schema cho monitoring và outlook. Dùng chung query keys theo type/window/target/as_of/policy; không duplicate thuật toán SCS–CN. Tên path là đề xuất, đối chiếu repo.

## 8. Implementation roadmap

Tất cả checkbox là công việc dự kiến, không phải hạng mục đã hoàn thành. Không gán ngày hoàn thành khi chưa biết tiến độ thực tế của data/model/KG.

### Phase 0 — Contract audit & setup (P0 prerequisite)

- [ ] Rà schema contract thật trong repo: basin IDs, geometry/CRS, weather/SCS–CN/runoff fields, timestamps, source priority, DQ, published snapshots.
- [ ] Chốt taxonomy mức ưu tiên, NO_DATA/STALE/PARTIAL, CN fallback, data contract đợt mưa, window 1h/3h/6h, threshold/configuration version và đơn vị từng layer.
- [ ] Kiểm tra dữ liệu 179 basin, topology, static/dynamic coverage; ghi blocker nếu chưa có Silver/Gold.
- [ ] Chốt API contract, response envelopes, snapshot consistency và mock fixtures.
- [ ] Setup frontend/backend, environment config, CI lint/typecheck/tests và run instructions.

**Deliverable:** contract mapping + app shell chạy local. **Gate:** mock và thật tách rõ, không invent bảng/field trong production adapter.

### Phase 1 — Core GIS (P0)

- [ ] App shell/sidebar/router, dark theme, common status components.
- [ ] Backend geometry endpoint, geometry validation, version/hash, bounds.
- [ ] MapLibre basemap có attribution; render 179 basin, river network, layer toggles.
- [ ] Hover/click, selected basin drawer, zoom/search, legend và loading/error states.
- [ ] Test browser và map selection; đo payload/initial load.

**Deliverable:** bản đồ tương tác bằng geometry thật, static basin detail. **Gate:** không dùng hình học minh họa thay dữ liệu thật ở demo nghiệm thu.

### Phase 2 — Flood Analytics (P0)

- [ ] Đối chiếu Silver CN nền/ARC, độ ẩm đầu đợt, mưa GSMaP và runoff IFS/ERA5-Land; kiểm tra cửa sổ, đơn vị, coverage và availability.
- [ ] Tích hợp Gold CURRENT/PROJECTED theo file phương pháp: event ID, CN cố định theo đợt, P/S/Ia/E/ΔE, E_w/R_w cho 1h/3h/6h, hai ngưỡng, mức ưu tiên, rank, reason codes.
- [ ] Chạy đối chứng theo mục 5.4; khóa cấu hình/ngưỡng trước kiểm tra, báo cáo coverage và kết quả; không dùng B0–B3 cũ làm logic nghiệp vụ.
- [ ] Query adapter cho weather/SCS–CN/priority outputs đủ điều kiện publish.
- [ ] Endpoint overview, assessment, series; mapping metric → legend/units.
- [ ] Time slider, dynamic choropleth theo mức ưu tiên/CN/E_w/R_w; window selector, projected horizon và context 12h/24h; basin charts theo đợt, source freshness và bảng xếp hạng.
- [ ] Risk explanation từ reason codes; forecast/estimate labels; null/NO_DATA.
- [ ] Test time filters, CN fallback, cửa sổ cắt qua đợt, revision không cộng lặp, các tổ hợp ngưỡng/thiếu tín hiệu, ranking tie, as-of selection và snapshot consistency.

**Deliverable:** risk map, overview, basin analytics. **Gate:** hiển thị đúng outputs thật hoặc ghi rõ phần chưa có; không tự tính SCS–CN hoặc xếp hạng nguy cơ trong browser.

### Phase 3 — Exposure & Knowledge Graph (P0)

- [ ] Chốt KG schema/IDs và mapping giữa graph với lakehouse feature IDs.
- [ ] Publish topology, river, facility, settlement/admin, road và các quan hệ cần thiết.
- [ ] Implement `gold_impact_and_publish` theo Gold plan: resolver, query KG tự động, contribution/aggregate, Gold commit, DQ, manifest, retry/reconcile.
- [ ] Xây subgraph/upstream/downstream API có giới hạn; impact API query published Gold; test không cần người dùng click.
- [ ] Map overlays và Cytoscape graph explorer, node selection liên kết map.
- [ ] Kiểm tra exposure aggregation, overlap/dedup và provenance.

**Deliverable:** impact DAG tự chạy, Gold release và impact page với 3–5 truy vấn giải thích. **Gate:** query Gold trả road/facility state ngay cả khi chưa mở UI; KG và map cùng version, impact là exposure.

### Phase 4 — Routing (P0)

- [ ] Chuẩn bị road graph có hướng, graph connectivity và snapping.
- [ ] Build/version road–basin mapping và `strict_basin_exclusion_v1`; dense road states từ Gold, unknown/blocked edges.
- [ ] Implement baseline và hard-exclusion candidate, Dijkstra/A* trên filtered graph, compare endpoint; current/conservative lookahead, không lambda.
- [ ] Origin/destination selection, route overlay, comparison panel và caveat.
- [ ] Unit/integration tests với graph nhỏ, sau đó kiểm tra tuyến trên dữ liệu thật.

**Deliverable:** demo so sánh 2 tuyến theo một assessment snapshot. **Gate:** NO_ROUTE được xử lý, cost đúng, không tuyên bố tuyến an toàn.

### Phase 5 — Historical Replay (P0 cho một sự kiện, P1 mở rộng)

- [ ] Chọn một sự kiện Sơn La có evidence, kiểm tra coverage Silver, dữ liệu warm-up, độ chính xác sự kiện và năm hạ tầng. Làm rà soát này song song với Phase 1.
- [ ] Dùng job SCS–CN của Phase 2 để tính một đợt theo slot. Publish run/slot và các release assessment + impact (KG batch trước publish). MVP dùng một run đã chuẩn bị sẵn.
- [ ] Nối timeline với map, basin analytics, impact và routing của Phase 1–4 qua một context. Hiển thị source, coverage, thay đổi exposure, tuyến theo giờ và độ chính xác sự kiện.
- [ ] Kiểm tra play/tua, NO_DATA, route theo cùng graph/set, tái chạy cùng input, cache isolation và chuyển lại Live.
- [ ] P1 mở rộng catalog, tự chuẩn bị run mới và hỗ trợ operational as-of nếu có đủ bằng chứng lịch sử.

**Deliverable:** một trận lũ lịch sử có thể phát lại trên cùng giao diện nghiệp vụ. **Gate:** mỗi slot đồng bộ mưa, đánh giá, tác động và tuyến đường. Giao diện ghi rõ loại tái dựng, nguồn và năm dữ liệu hạ tầng.

### Phase 6 — Theo dõi tăng cường và DataOps (P2)

Luồng streaming mưa Live phục vụ giai đoạn Live theo kế hoạch cập nhật. Phần dưới mở rộng giám sát theo nhu cầu bằng Tomorrow.io.

- [ ] Thực hiện pilot Tomorrow.io theo file adaptive streaming: coverage, sampling, actual refresh, precipitation semantics, quota/hard cap và chất lượng.
- [ ] Tích hợp assessment event → adaptive controller → session → forecast → Spark provisional → impact DAG/KG → Gold impact/manifest → reconciliation; UI chỉ nhận release đã publish.
- [ ] Thêm monitoring overlay, session tab, point coverage, minutely forecast/revision charts, expiry, quota waiting/degraded; primary và provisional tách riêng.
- [ ] Kiểm tra API/UI khi 179 basin cùng trigger, quota cạn, source stale, forecast V1/V2 out of order, primary rebase; không ghi đè primary.
- [ ] Tích hợp provisional signal tách hazard chính; latest state/freshness/expiry.
- [ ] Chọn polling/SSE/WebSocket theo nhu cầu thực tế; không cập nhật giá trị giả mỗi phút khi nguồn không đổi.
- [ ] Tạo ops SQL views và CLI trước; nếu cần UI mới thêm admin read-only.
- [ ] Thêm source health, DQ, quarantine drill-down, lag và watermark metric nếu pipeline có.
- [ ] Kiểm thử outage, stale signal, out-of-order revision, recovery và quyền thao tác.

**Deliverable:** adaptive monitoring overlay và basin session detail; DataOps console tùy chọn. **Gate:** không ghi đè primary hazard bằng provisional signal; không phát sinh phụ thuộc làm hỏng P0.

## 9. Testing và tiêu chí nghiệm thu chung

| Nhóm test | Nội dung |
|---|---|
| Unit | Legend mapping, time conversion, schema validation, CN cố định/fallback, SCS–CN P <= Ia và P > Ia, ΔE/multi-window, threshold cases, ranking tie, routing cost, missing/unknown policy |
| Contract | Pydantic/TS shape, unit, nullable fields, bbox, pagination, temporal filtering |
| Integration | Trino published outputs, Neo4j queries, graph/geometry version alignment |
| GIS | Valid geometry, ID uniqueness, CRS, overlay, click/zoom/filter |
| Replay | Kiểm event revision, warm-up, cut-off theo mode, slot PARTIAL/NO_DATA, tua đúng set và graph, tách response Live/Replay |
| Routing | Known optimal graph, hard exclusion MONITOR/PRIORITY_REVIEW, unreachable, unknown/closure, no fallback, deterministic release, future lookahead |
| DQ/failure | API timeout, provider outage, NO_DATA, partial/stale, retry không nhân bản |
| E2E | Live overview → map → basin → impact → compare routes. Replay → chọn sự kiện → play → tua → xem route theo slot → trở lại Live. |
| Security | Auth admin, no secrets, parameterized queries, giới hạn request/depth |
| Accessibility | Contrast, label/pattern cho hazard, keyboard controls cơ bản |

Mục tiêu hiệu năng thử nghiệm, chưa benchmark: map geometry load dưới 3 giây với local stack warm; dynamic layer refresh dưới 2 giây; graph subquery giới hạn 100 node dưới 3 giây; route compare dưới 5 giây trên phạm vi nghiên cứu. Đo p50/p95, kích thước dữ liệu và cấu hình máy; điều chỉnh mục tiêu sau benchmark, không báo cáo PASS nếu chưa chạy. Khi chậm, ưu tiên cache/static GeoJSON, query pushdown và simplification; vector tiles nếu có bằng chứng cần thiết; không thêm DB serving trong phạm vi plan.

Test bổ sung v2: window/horizon selection không trộn rank/threshold; CURRENT vs PROJECTED vs STREAMING_PROVISIONAL cache keys; 30p refresh nhưng interval 1h không double count; forecast gap và overlap; session lifecycle/429/expiry; forecast revision chart căn valid_time; rebase cập nhật nhất quán; route freeze snapshot; không render speculative forecast như observation. Kiểm tra UI streaming-disabled vẫn chạy đầy đủ P0.

## 10. Demo scenario và Definition of Done

Kịch bản demo P0:

1. Mở Overview, kiểm tra thời điểm dữ liệu và phân bố nguy cơ.
2. Chuyển Risk Map, chọn một basin có assessment, thay đổi layer và thời gian.
3. Mở Basin Analytics: xem mưa, độ ẩm đầu đợt, CN/ARC, E_w/R_w, ngưỡng, thứ hạng và lý do gắn cờ.
4. Mở Impact/KG: truy vết thượng/hạ lưu, công trình và đoạn đường phơi nhiễm.
5. Chọn origin/destination và so sánh hai tuyến, giải thích đường bị loại, trade-off khoảng cách và trường hợp không có candidate.
6. Kiểm tra một basin NO_DATA hoặc nguồn stale để chứng minh hệ thống không nhầm missing với safe.
7. Chuyển sang Historical Replay, chọn một trận lũ Sơn La, giữ nguyên basin và một cặp điểm định tuyến khi tua qua hai slot. Giải thích lượng mưa, mức ưu tiên, phơi nhiễm tiềm tàng và tập cạnh được phép và tuyến thay đổi theo slot. Tua lại để đối chiếu kết quả.

Nếu dữ liệu thật không đủ cho một bước, dùng fixture có nhãn DEMO để trình diễn interaction và báo cáo rõ hạng mục chưa kiểm chứng; không xem đó là nghiệm thu nghiệp vụ thật.

Kịch bản demo P2: primary/IFS đánh giá một basin dự kiến vượt ngưỡng → monitoring session ACTIVE (hoặc WAITING_FOR_QUOTA) → Tomorrow.io forecast mới → panel provisional 15/30/60p và multi-window projection → GSMaP update/rebase → cooldown/stop. Hiển thị quota, source/target times, coverage và expiry; nếu provider chưa kiểm chứng chỉ dùng fixture DEMO và ghi limitation. Không tự tạo cảnh báo thật hoặc tuyên bố tuyến an toàn.

Definition of Done P0:

- [ ] 179 basin geometry thật render được; selection/layer/time controls hoạt động.
- [ ] Mức ưu tiên, rank và charts đọc từ Gold SCS–CN + độ ẩm + runoff, có ngưỡng, unit, timestamps, provenance, fallback và missing states.
- [ ] Assessment thay đổi tự chạy KG/impact và lưu Gold; manifest bảo đảm cùng release; KG explanation có version, exposure có giới hạn.
- [ ] Routing trả baseline/candidate có geometry, base cost, coverage, warnings; candidate không chứa bất kỳ edge bị loại, NO_ROUTE/NO_RELIABLE_ROUTE không fallback.
- [ ] Replay retrospective một sự kiện thật chạy được theo timeline. Cùng slot cho mưa, đánh giá, phơi nhiễm và hai tuyến. Ghi nguồn/năm hạ tầng và trạng thái thiếu dữ liệu.
- [ ] Có hướng dẫn chạy, API docs, environment mẫu không chứa secret, test results và danh sách limitation.
- [ ] Không có kết quả giả được gắn nhãn dữ liệu thật hoặc cảnh báo chính thức.

Definition of Done P2 (không chặn P0):

- [ ] Monitoring session/quota và forecast revision thật hoặc fixture có nhãn rõ; source pilot là điều kiện nghiệm thu thật.
- [ ] Provisional overlay tách primary, stale/expiry và partial xử lý đúng; updated forecast không tự hạ priority chính.
- [ ] Reconciliation với GSMaP và base assessment version được kiểm chứng; source outage/quota không làm primary unavailable.
- [ ] Có test UI/API và documentation về sampling, forecast semantics, quota, thresholds và limitations.

## 11. Quyết định thiết kế và các điểm cần xác minh

| Vấn đề | Quyết định đề xuất / blocker |
|---|---|
| UI framework | React desktop-first, dark theme; lựa chọn thiết kế chưa được benchmark |
| Data serving | GeoJSON, Trino cho Gold/Silver, Redis cho bản tạm Live. Cân nhắc vector tiles sau benchmark |
| Geometry và table names | 179 basin L12 theo phạm vi đã trao đổi; chưa kiểm tra repo/schema/geometry hiện tại |
| Hazard model | SCS–CN + độ ẩm đầu đợt + runoff 1h/3h/6h (3h primary trước hiệu chỉnh); ngưỡng, khoảng khô, giới hạn tuổi độ ẩm, mapping CN, coverage và cấu hình nguồn cần hiệu chỉnh/kiểm chứng. Không dùng local inflow/outflow hoặc B0–B3 cũ. |
| KG/routing | Hard exclusion MONITOR/PRIORITY_REVIEW, strict unknown; base cost trên graph còn lại; cần kiểm tra graph, road attributes, mapping và coverage thật |
| Exposure | Chỉ là khả năng phơi nhiễm; không có mô hình inundation/thiệt hại đã được xác thực trong phạm vi plan |
| Historical Replay | Retrospective theo slot một giờ và cửa sổ 3 giờ cho demo. Chọn event qua coverage và provenance. Operational as-of bổ sung khi có archive thời gian tiếp nhận/công bố và version lịch sử. |
| Streaming | PDIR và GSMaP NOW đưa mưa tạm lên web qua Kafka, Redis và SSE. GFS dùng luồng này cho runoff dự báo. Tomorrow.io dùng chung hạ tầng khi có phiên theo dõi |
| DataOps | Không build admin UI sớm; dùng Airflow/SQL/CLI trước |
| Lịch triển khai | Theo phase và gate, chưa ước lượng ngày hoặc nhân lực |

**Cơ sở tài liệu:** Bản v1.1 `FloodLakeKG_Web_Dashboard_Implementation_Plan_SCS_CN.md` là thiết kế web gốc. `Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx` là phương pháp gốc. Hai plan đi kèm xác định phương pháp đa cửa sổ, projected assessment và adaptive streaming. Contract dashboard và Replay vẫn là thiết kế đề xuất. Coverage cần kiểm tra theo sự kiện được chọn.
