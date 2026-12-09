# FloodLakeKG — Kế hoạch bổ sung luồng Adaptive Streaming

**Phiên bản:** 1.1 | **Ngày:** 08/12/2026 | **Trạng thái:** Đề xuất triển khai, chưa chạy thử.

**Phụ thuộc:** `FloodLakeKG_Multi_Window_Flood_Assessment_Plan.md` (phương pháp, ngưỡng, temporal contract) và `FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md` (serving/UI). Không thay thế batch lakehouse hiện có.

**Contract liên tài liệu:** `FloodLakeKG_Gold_Impact_Design_and_Implementation_Plan.md` là đặc tả chuẩn về impact, Gold schema, release và routing. Không triển khai PostgreSQL/PostGIS/Redis serving; dashboard/routing query Gold qua Trino/FastAPI. Quan hệ KG có version; kết quả impact được materialize tự động, không phụ thuộc thao tác UI. `flood.assessment.updated` thông báo assessment đã commit/DQ, đánh thức impact DAG và controller (controller chỉ nhận primary LIVE). `flood.risk_release.published` chỉ phát sau khi Gold effective assessment, impact, DQ/lineage và `meta.risk_release_manifest` đã hoàn chỉnh. Dashboard/routing pin cùng `release_id` + `target_time` + graph/road/basin versions; không tự chọn latest từng bảng. LIVE/REPLAY/WHAT_IF tách scope và không promote nhầm. Mọi thời điểm lưu UTC.

## 1. Mục tiêu, phạm vi và điều kiện đầu vào

Giám sát 179 basin bằng GSMaP NOW + IFS và SCS–CN đa cửa sổ. Khi CURRENT hoặc PROJECTED assessment chỉ ra lưu vực cần chú ý, tự kích hoạt OpenWeather tại một số điểm sampling, nhận forecast từng phút trong 60 phút tới, tinh chỉnh projected excess rainfall và đưa tín hiệu provisional lên dashboard. Dừng khi nguy cơ giảm hoặc nguồn/quota không đáp ứng. Không yêu cầu OpenWeather có historical archive, không dùng local inflow hoặc B0–B3 cũ.

- OpenWeather One Call 4.0 là nguồn chọn để thử nghiệm, chưa xác minh API bằng tài khoản thật. Forecast resolution 1 phút không phải cập nhật model mỗi phút; cadence công bố khoảng 10 phút. Polling mặc định 10 phút, chỉ emit revision thực sự mới. Không phát 60 dự báo thành 60 quan trắc thực.
- One Call không có soil moisture và runoff trong contract đang xét; giữ IFS cho hai biến này. CN cố định theo đợt.
- Free quota giả định 1.000 calls/ngày cho One Call subscription; xác nhận pricing, reset timezone, daily hard limit và các endpoint tính quota trước chạy. Không dựa vào nhiều API key để vượt giới hạn. Link kiểm tra: https://openweathermap.org/api/one-call-4 ; https://openweathermap.org/full-price ; https://openweathermap.org/faq .
- Streaming là P2 so với core GIS/assessment/KG/routing; nếu nguồn lỗi, primary vẫn chạy. Chỉ publish nhãn đánh giá dự phóng đã qua kiểm tra; chưa hiệu chỉnh thì experimental.

## 2. Kiến trúc và phân công thành phần

```mermaid
flowchart TD
    A[Airflow GSMaP NOW / IFS] --> B[Iceberg Silver + Gold primary]
    B --> C[Publish assessment event / outbox]
    C --> D[Kafka flood.assessment.updated]
    D --> E[Adaptive Monitoring Controller]
    E --> F[(SQLite persistent volume: single writer)]
    E --> G[Monitoring plan / command topic]
    G --> H[Python async OpenWeather producer]
    H --> F
    H --> I[OpenWeather One Call]
    I --> H
    H --> J[MinIO raw response + Kafka raw event]
    J --> K[Spark validation and Bronze archive]
    K --> L[Validated forecast topic]
    L --> M[Spark revision handling + basin aggregation]
    B --> M
    M --> N[Silver forecast / Gold provisional]
    N --> O[Assessment updated event / Airflow impact DAG]
    B --> O
    KG[Neo4j versioned] --> O
    O --> R[Gold effective and impact + release manifest]
    R --> P[Trino / FastAPI / Web GIS and routing]
    N --> Q[Reconciliation and evaluation]
    B --> Q
```

| Component | Trách nhiệm |
|---|---|
| Airflow | Batch ingestion, primary assessment, publish events, reconciliation và compaction; không trigger DAG theo phút |
| Controller (Python service) | Candidate selection, priority scheduling, session state, quota, commands |
| SQLite control state (local persistent file) | Controller/producer cùng một service single-writer, transaction quota/lease/job/outbox; không thêm DB server, không dùng làm serving |
| Producer (Python asyncio/httpx) | Poll theo monitoring plan, rate limiter, retry có quota, fetch/DQ sơ bộ, Raw archive và event publish |
| Kafka/Redpanda | Durable event transport; partition by location/basin tùy topic, consumer groups, retention |
| Spark Structured Streaming | Validation, dedup, forecast revision, aggregate, state, checkpoint |
| Iceberg + MinIO + Polaris | Raw lineage, Bronze/Silver/Gold, audit lịch sử; không dùng làm khóa quota realtime |
| Airflow impact DAG / Neo4j | Tự chạy sau primary/provisional commit, resolve effective và ghi impact Gold, một publisher chung |
| Trino/FastAPI | Query Gold đã publish qua manifest; UI/routing không đọc control DB |
| DataOps | SQL/CLI trước; metrics, logs, alert; Grafana/admin UI tùy chọn |

MVP chốt SQLite file cục bộ trên persistent volume cho atomic quota/session; controller và producer chạy cùng một service hoặc cùng host với một writer, producer reserve qua controller. Dùng transaction `BEGIN IMMEDIATE`, UNIQUE request/job IDs, WAL trên local filesystem hỗ trợ locking, busy timeout và durable commit trước HTTP send. Không chạy nhiều replica writer hoặc chia sẻ file qua network FS. Nếu mất ledger thì pause polling, đối chiếu usage provider hoặc chờ reset đã xác minh trước khi chạy lại. Audit append vào Meta Iceberg theo batch; không dùng Iceberg để reserve từng request. Không PostgreSQL/PostGIS/Redis; SQLite chỉ là runtime control file, không phục vụ dashboard/routing. Nếu không muốn SQLite, phải có durable single-writer ledger tương đương trước khi bật API thật.

## 3. Trigger và Adaptive Monitoring Controller

### 3.1. Candidate selection

Consume `flood.assessment.updated` sau Gold assessment commit + DQ; controller chỉ xử lý CURRENT/PROJECTED LIVE, không tự kích hoạt lại từ provisional/replay. Impact DAG nhận cả primary và provisional. Event là pointer tới immutable assessment, không dùng payload chưa qua DQ. Reconcile định kỳ từ latest eligible Gold để bù event bị mất. Xét 3h primary trước khi multi-window policy được hiệu chỉnh; sau đó dùng summary 1/3/6h đã khóa.

Điều kiện đề xuất (config, chưa hiệu chỉnh): CURRENT PRIORITY_REVIEW; PROJECTED PRIORITY_REVIEW trong horizon theo dõi (ưu tiên target gần, ví dụ ≤ 1h, chuẩn bị trước cho 1–3h); MONITOR có ratio gần ngưỡng hoặc forecast tăng; exposure chỉ dùng sắp xếp ứng viên, không đổi hazard taxonomy. NO_DATA/STALE không đồng nghĩa safe; có thể cho vào hàng chờ kiểm tra nếu policy dự phòng cho phép nhưng không tạo high risk giả.

Sort theo nhóm ưu tiên, thời gian dự kiến vượt ngưỡng, tỷ số của window kích hoạt, exposure, rồi basin_id. Các tiêu chí phải có fallback khi thiếu dữ liệu. Giữ reason codes, trigger assessment ID, version, chosen window, target và lý do bị hoãn. Không dùng candidate mới làm đổi primary result.

### 3.2. State machine

| State | Ý nghĩa / chuyển trạng thái |
|---|---|
| NORMAL | Theo dõi batch; khi đạt trigger → QUEUED |
| QUEUED | Đủ điều kiện, chờ sampling/quota; đủ budget → ACTIVE |
| ACTIVE | Poll các điểm được phân bổ; điều kiện giảm → COOLDOWN |
| COOLDOWN | Giảm/ngừng poll theo policy; nếu risk tăng lại → ACTIVE, nếu dưới ngưỡng đủ số chu kỳ → NORMAL |
| WAITING_FOR_QUOTA | Không đủ budget; primary tiếp tục, đánh giá lại khi quota reset/giải phóng |
| DEGRADED | Provider lỗi/stale/coverage thấp; backoff, hiển thị trạng thái; phục hồi → ACTIVE hoặc dừng theo primary |
| CLOSED | Session đã kết thúc (audit); basin trở lại NORMAL/QUEUED tùy trigger |

Chỉ một session active cho mỗi basin/config; lease/heartbeat, session_id deterministic theo activation sequence, command version tăng dần; discard command cũ. Hysteresis thử 2–3 **primary cycles đủ dữ liệu** dưới điều kiện thoát, không dùng missing/stale như bằng chứng giảm. Nếu quota cạn, đóng/hoãn lịch polling nhưng không hạ priority. TTL cho assessment trigger; không giữ active vô hạn vì dữ liệu stale. Cooldown, min active duration, max session duration và preemption là config đề xuất cần thử nghiệm.

## 4. Spatial sampling và quota

Không lấy mặc định một centroid cho basin. Tạo monitoring grid hoặc nhiều điểm theo diện tích/địa hình, ánh xạ điểm → basin với weight (sum=1 trên tập hợp lệ; coverage tuyệt đối lưu riêng). Dùng `sampling_version`, `location_id`, geometry/weight versions. Nếu các basin dùng chung location thì poll một lần, fan-out theo mapping. Không tự coi điểm API là raster native grid. Pilot 1–2 basin, so forecast spatial variability, kiểm tra overlap/correlation và đối chiếu GSMaP/trạm nếu có. Chỉ tính basin mean khi đủ coverage; nếu chưa đủ, hiển thị point-based signal chứ không gọi basin mean.

### 4.1. Budget

`calls = unique active points × số lần poll + retry + calls khác trong subscription`. Poll 10p = 6 lần/giờ/điểm. 179 basin × 1 điểm × 144 lần/ngày = 25.776 requests/ngày (không phù hợp free quota). 10 basin × 3 điểm × 3h × 6 = 540 calls, chưa retry. 10 basin × 3 điểm × 5h × 6 = 900 calls, còn 100 nếu quota là 1.000. 5 basin × 3 điểm × 3h × 6 = 270 calls. Không cố định số điểm/basin; kiểm soát bằng unique point budget.

Đề xuất daily cap 1.000 trên provider account (nếu hỗ trợ), application budget 900 + 100 safety reserve; không coi safety reserve là quota riêng. Reserve request bằng transaction trước send, tính retry như request mới. Ledger `budget_day` theo timezone/reset provider, count all relevant endpoints; nếu không biết request timeout có bị tính hay không, tính bảo thủ. Reconcile billing stats khi có. Giới hạn concurrency/rate, stagger polling; không vượt cap dù restart hoặc chạy nhiều worker. Khi quota giảm, ưu tiên basin theo ranking, không silently giảm coverage rồi gắn nhãn đầy đủ. Không retry HTTP 429 liên tục; respect Retry-After, quota reset, circuit breaker.

## 5. API acquisition, revision và thời gian

### 5.1. Polling producer

1. Consume plan, load current commands/lease, schedule mỗi unique location (10 phút mặc định); lần đầu activation có thể fetch ngay nếu còn quota.
2. Reserve quota atomically, call One Call endpoint theo docs/account version; timeout, retry backoff có giới hạn, không retry auth/validation errors mù quáng.
3. Lưu raw JSON response immutable + checksum + location + retrieved_at + API product/version, HTTP status, request_id, sanitized metadata. Không lưu API key/query chứa secret. Raw retention chốt theo policy; nếu expire phải có Bronze, DQ, lineage evidence.
4. Tạo forecast revision từ provider run/issued ID nếu có; nếu không có, hash canonical minutely payload gồm valid times và values, giữ retrieved_at đầu tiên của revision, lưu poll observation riêng. Rolling forecast mới có thể chỉ dịch timestamp, không chứng minh model run mới. Payload unchanged: không emit revision mới nhưng audit poll và freshness; không reset issued_at giả.
5. Publish một forecast envelope/point/revision, chứa tất cả phút (mảng records), event ID deterministic. Dùng durable outbox hoặc inventory reconcile để sửa trường hợp Raw commit nhưng Kafka send fail. Retry gửi cùng ID.

### 5.2. Time contract

| Field | Ý nghĩa |
|---|---|
| `issued_at`, `model_run_time` | nullable nếu provider không có |
| `retrieved_at` | hệ thống thu nhận response thành công, dùng làm event-time proxy khi thiếu issued_at |
| `valid_start`, `valid_end` | interval forecast minute UTC, không dùng làm revision event time |
| `ingested_at`, `processed_at`, `published_at` | broker receive (nếu xác định), Spark processing, output publish |
| `as_of_time`, `target_time`, `window_hours` | mốc ra quyết định, cuối window, độ dài window |
| `expires_at` | cutoff sử dụng provisional theo forecast horizon và freshness policy |

Không gọi revision mới mỗi phút nếu không có dữ liệu nguồn mới. Optional minute tick chỉ chọn lại phần forecast còn hiệu lực và cập nhật clock/freshness hoặc rolling projection; phải ghi `forecast_revision_id` cũ, không phát nhãn new observation. Nếu forecast hết hạn hoặc thiếu đoạn, trả STALE/PARTIAL/NO_DATA.

## 6. Kafka topics, schema và delivery

| Topic | Partition key | Producer → Consumer |
|---|---|---|
| `flood.assessment.updated` | scope_id + scenario_id (assessment run envelope) | primary/provisional publisher → impact trigger; primary LIVE → controller, rebase service |
| `monitoring.plan.updated` | location_id | controller → producer; command version + active sessions |
| `openweather.forecast.raw` | location_id | producer → Bronze validator |
| `openweather.forecast.validated` | location_id | Bronze publisher → aggregation |
| `flood.assessment.provisional` | basin_id | optional internal refinement event; không phát trực tiếp web, output phải commit Gold rồi emit assessment.updated |
| `flood.risk_release.published` | scope_id | single impact publisher → notification/API; sau manifest |
| `monitoring.session.updated` | basin_id | controller → Meta audit writer |
| `flood.alert.updated` | basin_id | optional alert adapter sau risk release publish → UI |

Schema envelope JSON/Pydantic cho MVP (Avro/schema registry khi cần):

```json
{
  "schema_version": 1,
  "event_id": "demo-event",
  "event_type": "forecast_revision",
  "source": "openweather_onecall",
  "location_id": "DEMO-P01",
  "forecast_revision_id": "demo-revision",
  "issued_at": null,
  "retrieved_at": "2026-12-02T07:00:00Z",
  "raw_object_id": "demo-object",
  "minutes": [{"valid_start": "2026-12-02T07:01:00Z", "valid_end": "2026-12-02T07:02:00Z", "rain_rate_mm_h": 12.0}],
  "is_demo": true
}
```

Ví dụ rút gọn; thực tế validate số phút, timestamp alignment, semantics và coverage. Retention Kafka đủ cho expected outage/replay (thử 7 ngày, benchmark dung lượng), Raw/Iceberg archive cho dài hạn. Producer idempotence + acks phù hợp; at-least-once end-to-end, deterministic upsert/idempotent sinks. Không tuyên bố exactly-once xuyên Kafka/MinIO/Iceberg/DB khi chưa chứng minh. Outbox/reconcile cho cross-system failure; consumer commit/checkpoint sau sink thành công, retry repair evidence.

## 7. Spark processing, late data và state

### 7.1. Jobs

- **Job A — Archive/validate:** read raw topic; schema, IDs, nonnegative finite rate, interval length, unique valid_time, timezone, coverage; DQ policy. Lưu Bronze accepted/warning trước/độc lập với bất kỳ stateful watermark drop; quarantine malformed object/row thật sự, không quarantine chỉ vì late. Publish validated event sau Bronze commit hoặc repair bằng reconciliation.
- **Job B — Basin forecast:** explode minute arrays; mapping versioned location → basin; chọn snapshot đúng as-of; chọn revision mới nhất theo location, không mix revisions chồng nhau tùy tiện. Aggregate theo valid interval/target, track sample weights, missing points, temporal skew. Nếu điểm thu nhận lệch quá tolerance thì PARTIAL; nếu không đủ coverage không đánh giá basin mean.
- **Job C — Refinement:** consume forecast và primary updates; chọn base state phù hợp; clone & recompute projected excess rainfall, 5/15/30/60p features, 1/3/6h projected windows phù hợp horizon; giữ IFS runoff. Commit provisional Gold, expiry và evidence; emit assessment.updated cho impact DAG; không publish web state trực tiếp. Rebase khi primary mới, kể cả không có forecast revision mới; không overwrite latest bằng output dựa trên base cũ. Có thể gộp B/C lúc MVP bằng foreachBatch với explicit deterministic merge và state repository thay vì phức tạp hóa stream–stream join.

### 7.2. Watermark

Dùng `revision_event_time = issued_at` nếu reliable và cùng semantics; nếu không, `retrieved_at` (proxy) cố định khi first received. Không dùng `valid_time` tương lai để watermark revision. Watermark minh họa = max event time observed − delay (Spark cập nhật qua micro-batch, theo operator). Delay thử 20 phút, đo out-of-order distribution; không phải polling interval. Watermark không sửa provider delay hoặc missing slots và không tự đảm bảo freshness. Nếu chỉ dùng latest-state upsert, không cần watermark cho mọi bước; dùng khi stateful dedup/window/join hỗ trợ, state TTL/expiry riêng. Persist archive trước phép drop. Validate clock skew, future issued_at, monotonic watermark; một timestamp lỗi không được đẩy watermark đi xa.

```python
# Pseudocode; xác minh Spark/Iceberg versions trước khi dùng API cụ thể.
validated = read_validated_stream()
revision_stream = validated.withWatermark("revision_event_time", "20 minutes")
# Stateful dedup theo event_id/revision key bằng operator tương thích phiên bản.
# Window aggregation dự báo dùng valid interval, chọn revision trước khi tính.
# foreachBatch: merge idempotent, check base version/as_of, publish audit.
```

Late arrival trong ngưỡng vẫn phải kiểm tra ordering và freshness; revision cũ lưu history nhưng không thay latest; quá watermark archive còn nguyên, operational state không retroactively đổi. Replay/reconcile riêng khi cần, không tự emit lại cảnh báo cũ. Checkpoint persistent, mỗi query một path, không xóa checkpoint để recover mặc định. Micro-batch trigger thử 30s; Iceberg writes gom theo volume/time 5–10p nếu SLA cho phép, không có fast path serving DB; publish web chỉ sau Iceberg commit và risk release manifest thật. Coalesce forecast revisions nếu cần, đo end-to-end latency. Compaction/snapshot expiry định kỳ có retention/replay policy; benchmark small files/state size.

## 8. Tính toán nghiệp vụ và reconciliation

Áp dụng mục 6 file phương pháp. Forecast intensity r_i (mm/h) → p_i=r_i/60 nếu đã xác minh semantics. Lấy observation_cutoff từ primary, bridge gap bằng IFS/nguồn đủ điều kiện hoặc báo thiếu, không coi forecast quá hạn là observed. Mỗi interval chọn đúng một nguồn; OpenWeather thay phần forecast tương ứng chứ không cộng lên IFS. SCS–CN tính từ storm state cloned, không reset CN hoặc tích lũy, không sửa actual state. R_w giữ runoff IFS cùng window và version; không tạo runoff/soil moisture từng phút. Dự phóng có thể thay đổi khi forecast mới hoặc base state mới.

Nếu forecast chưa được kiểm chứng, publish rainfall/excess signal experimental. Nếu đã có config ngưỡng projected/mixed source, áp quy tắc hai tín hiệu cùng window; mức provisional độc lập. Primary thấp + provisional tăng → tín hiệu cần chú ý; primary cao + provisional giảm → giữ primary đến khi primary update. Expiry/outage → bỏ overlay hoặc gắn stale, không hạ primary. Khi GSMaP mới tới, compare đúng interval/availability và sampling footprint, thay thế estimate, rebuild affected state, rebase; lưu comparison error, không chỉnh sửa quá khứ operational replay.

### 8.1. Tích hợp impact, release và routing

Sau khi provisional hợp lệ commit + DQ, emit `flood.assessment.updated` cùng logical contract của primary. Airflow `gold_impact_and_publish` discover input refs, pin graph/version, resolve effective, query Neo4j (hoặc relation cache đúng graph_version), tính contribution/aggregated impact, commit Gold, validate và publish manifest. Một publisher serialize primary/provisional; event đến trễ không rollback LIVE. Streaming không viết trực tiếp road risk hay thay đổi graph định tuyến, không cần UI mở. Reconcile theo committed inputs khi event mất, và theo deadline để rebuild khi expiry/freshness chuyển trạng thái dù không có forecast mới. Full recompute MVP; incremental sau benchmark. Provisional chưa kiểm chứng chỉ là overlay; đã kiểm chứng có thể nâng effective tại target phù hợp, không hạ primary. Không mở lại edge từ forecast giảm/expiry nếu primary còn cờ hoặc chưa có release thay thế đủ điều kiện. Nếu release cũ expired, API không trả live candidate dựa trên trạng thái hết hiệu lực.

**Routing policy — `strict_basin_exclusion_v1`:** Hard exclusion là yêu cầu đã chốt; lựa chọn bảo thủ cho MVP là ánh xạ “basin có nguy cơ” thành `MONITOR` hoặc `PRIORITY_REVIEW` trong `effective_priority` (3h mặc định, MAX_PRIORITY chỉ sau hiệu chỉnh). Mọi directed road edge có giao cắt không gian hợp lệ với ít nhất một basin như vậy bị loại khỏi graph ứng viên, không tăng trọng số rồi vẫn cho phép đi qua. `NOT_FLAGGED` chỉ đủ điều kiện khi dữ liệu/mapping đầy đủ và còn hiệu lực; `NO_DATA`, `STALE`, `PARTIAL` không đủ để xác nhận không có cờ thì loại theo chính sách strict. Bằng chứng đóng đường còn hiệu lực cũng loại cạnh. Downstream potential đơn thuần không phải hazard của basin đích, không tự loại road hạ lưu nếu basin đích chưa được gắn cờ và không có bằng chứng đóng đường. Đây là chính sách tránh vùng nguy cơ của đồ án, không phải xác nhận ngập/đường bị đóng ngoài thực tế. Không tự mở lại cạnh vì thiếu dữ liệu hoặc forecast giảm. Không có đường hợp lệ thì trả `NO_ROUTE`/`NO_RELIABLE_ROUTE`, không fallback sang đường bị loại. Baseline không áp dụng lớp cấm do mô hình, chỉ để đối chiếu và vẫn tôn trọng đóng đường xác nhận, hướng đi/access.

Provisional forecast minute không tạo 60 release bắt buộc. Gold release grid hourly tới +6h, chỉ dùng target thực có đủ coverage; 5/15/30/60p series bổ sung ở UI không tự sinh road state từng phút. Dashboard poll manifest 30–60s hoặc SSE chỉ notify release đã publish; query Gold trực tiếp. Replay không gọi provider, không tiêu quota, không promote LIVE.

## 9. Schema lakehouse và control state

Không tạo schema `streaming` riêng. Dùng Medallion + meta/quarantine chung. Names là đề xuất, map schema repo trước khi implement.

| Table | Grain | Fields chính |
|---|---|---|
| `bronze.openweather_minutely_forecast` | location × revision × valid interval | rain_raw, units, rate, retrieved/issued, object_id, DQ |
| `silver.basin_monitoring_point` | basin × location × sampling_version | lat/lon, weight, mapping, coverage |
| `silver.basin_minutely_forecast` | basin × forecast_set_id × interval × mapping_version | weighted rate, amount, point coverage, component revisions |
| `gold.basin_streaming_assessment` | basin/version × as_of × target × window × config × revision | base ID, forecast IDs, E/R, thresholds, level, expiry, quality |
| `gold.basin_effective_assessment`, `gold.impact_contribution`, `gold.basin_impact`, `gold.road_segment_impact`, `gold.facility_impact` | release × entity/source/target theo Gold plan | Impact DAG sở hữu, không ghi trực tiếp từ Spark |
| `meta.risk_release_manifest` | release_id | Published generation và refs, chỉ single publisher ghi |
| `meta.monitoring_sessions` | session_id × state_revision | trigger, status, active points, timestamps, reason, close |
| `meta.api_usage` | request_id | provider, budget_day, reservation/sent/status, retry_of, cost estimate |
| `meta.monitoring_decisions` | decision_id | candidate rank, source assessment, selected/deferred reason, budget snapshot |
| `meta.pipeline_runs`, `meta.quality_results`, `meta.lineage_edges` | theo contract hiện có | audit micro-batch/build, lineage, DQ |
| `quarantine.rejected_objects/rows` | theo contract hiện có | DQ fatal/reject evidence, không dùng làm late-data table |

SQLite control tables (transactional, không phải data serving): `monitoring_session_current`, `monitoring_plan`, `poll_job`, `api_budget`, `api_reservation`, `event_outbox`. Unique constraints cho active lease/job/request IDs. Audit copy vào Iceberg theo batch; dashboard đọc audit Meta đã commit (có thể trễ theo flush cadence), không query SQLite trực tiếp. `monitoring_session_current` chứa trigger ID, priority, status, assigned location IDs, started_at, lease_until, next_poll_at, last_successful_poll_at, cooldown_count, config version. `api_budget` chứa cap, reserved/consumed counts, reset time; không release request đã gửi khi không biết billing.

## 10. Config và cấu trúc thư mục đề xuất

```yaml
adaptive_monitoring:
  enabled: false                 # bật sau pilot và hard cap
  primary_window_hours: 3
  assessment_windows_hours: [1, 3, 6]
  projected_horizons_hours: [1, 2, 3, 4, 5, 6]
  priority_policy: PRIMARY_3H    # MAX_PRIORITY chỉ sau calibration
  cooldown_primary_cycles: 3     # thử nghiệm
  polling_interval_minutes: 10
  max_retries: 2                 # retry vẫn reserve quota
  daily_provider_cap: 1000       # xác minh theo account
  daily_application_budget: 900
  reserve_calls: 100
  revision_watermark_minutes: 20
  processing_trigger_seconds: 30
  forecast_horizon_minutes: 60
  control_store: sqlite
  control_single_writer: true
  impact_dag: gold_impact_and_publish
  # phải chốt: freshness_limit, sampling coverage, max point skew,
  # reset timezone, trigger thresholds, max active duration, rate limit.
```

```text
config/streaming/openweather.yaml
orchestration/streaming/
  controller.py          # state machine / candidates / scheduler
  budget.py              # transactional reservation
  producer.py            # HTTP / archive / events
  schemas.py             # versioned envelope / IDs
  sampling.py            # spatial mapping + coverage
  quality.py             # domain rules via shared DQ
  jobs/
    forecast_archive.py
    basin_forecast.py
    assessment_refinement.py
  reconcile.py           # raw/outbox/Gold & revision repair
  metrics.py
  control_store.py
  migrations/
  runbook.md
airflow/dags/            # existing primary DAGs + optional reconciliation/maintenance
 tests/streaming/        # unit, integration, replay fixtures, failure injection
```

Điều chỉnh paths theo repo hiện hữu, tái sử dụng domain modules cho SCS–CN; không copy công thức sang streaming package riêng. Secrets qua environment/secret store, restrict Kafka/DB/MinIO access, no key in logs. Docker compose overlay thêm Kafka/Redpanda, workers, SQLite local persistent volume, persistent volumes và healthchecks; không reset lakehouse cũ.

## 11. DataOps và vận hành

| Metric | Hành động |
|---|---|
| candidate/active/deferred basin & coverage | Kiểm tra fairness/quota; không đồng nghĩa số high risk |
| calls reserved/consumed/remaining, 429/5xx | Pause/backoff, alert quota |
| actual source revision cadence, last success, duplicate ratio | Đo freshness, tránh emit duplicate |
| Kafka lag, processing latency, dropped late events, state size | Tune watermark, trigger, resources |
| invalid payload/coverage, warning/reject/fatal | Shared DQ/quarantine, inspect evidence |
| base assessment age, forecast expiry, reconciliation mismatch | Rebase, mark stale, suppress invalid provisional |
| Iceberg snapshots/files, compaction backlog | Maintenance, retention |

Runbook: provider outage → DEGRADED + primary continues; quota exhausted → WAITING_FOR_QUOTA; consumer crash → restart checkpoint/reconcile; Raw committed but topic missing → outbox retry same ID; Bronze commit but audit missing → repair; stale/missing forecast → expire overlay; bad DQ → quarantine and reprocess when fixed; IFS unavailable → no fabricated R; stale base → pause refinement; data gap → bridge explicitly or PARTIAL. Airflow UI/Trino ops views/CLI trước custom admin console. CLI đề xuất `ops monitoring status`, `ops quota`, `ops stream lag`, `ops reconcile --session-id ...`, `ops pause --reason ...`, `ops resume`; mutation có quyền và audit, pause không dừng primary.

## 12. Kế hoạch triển khai, test và nghiệm thu

| Phase | Tasks | Gate |
|---|---|---|
| S0 — Provider pilot | [ ] kiểm tra endpoint/quota/hard cap; [ ] sample 1–2 basin nhiều điểm; [ ] log timestamp, native semantics, update cadence | Có sample thật, coverage/cost report; nếu không thì ghi blocker, fixture chỉ demo |
| S1 — Infra & contracts | [ ] broker/SQLite volume/checkpoints; [ ] topics/schema/IDs; [ ] test container health | Persistent restart, credentials an toàn |
| S2 — Controller | [ ] state transitions, candidate ordering; [ ] quota reservation, lease, outbox; [ ] hysteresis | Concurrent requests không vượt cap, restart không double-charge ledger, stale không dừng sai |
| S3 — Producer & archive | [ ] async scheduler; [ ] raw archive, retries/DQ, revision dedup | HTTP 429/timeout tests; raw+event recoverable, no duplicates |
| S4 — Streaming transforms | [ ] Bronze, mapping, weighted forecast; [ ] late data/state, checkpoint; [ ] Gold provisional | Fixture revision chồng lấn, late/archive, incomplete coverage, replay consistent |
| S5 — Hybrid refinement | [ ] reuse SCS–CN; [ ] IFS bridge, cutoff; [ ] primary event rebase/expiry | Không double count, CN không reset, no leakage/no downgrade primary |
| S6 — Serving & DataOps | [ ] impact trigger/release manifest; [ ] Gold direct API; [ ] dashboard overlay/session; [ ] ops views, metrics/runbook | UI phân biệt forecast resolution vs refresh, stale, quota; outage primary không hỏng |
| S7 — Evaluation | [ ] prospective forecast archive; [ ] compare IFS-only và adaptive; [ ] cost/latency/coverage | Báo top-k/lead time (nếu nhãn đủ), forecast errors, requests tiết kiệm; không báo PASS khi chưa có real evidence |

Test cụ thể: concurrent reservations tại cap−1; request timeout sau send; restart sau Raw commit; duplicate delivery; command cũ sau deactivate; 179 basin cùng high risk; shared point chỉ call một lần; forecast V1/V2 cùng valid_time; V1 đến sau V2; forecast timestamp tương lai không đẩy revision watermark; missing minute/point; gap giữa GSMaP cutoff và forecast; primary revision về giữa forecast; forecast hết hạn; threshold thiếu; pause/resume; invalid source token. Integration smoke với Kafka/Spark/MinIO/Polaris thật nếu môi trường hỗ trợ; nếu chưa có ghi SKIP. Load test theo số active points và phút, không cần giả lập toàn 179 basin chạy 24/7 bằng API thật.

Test bổ sung: primary/provisional cùng đến, chỉ single publisher promote; impact lỗi trước manifest giữ release cũ; mất event reconcile; expiry rebuild không cần forecast mới; provisional hợp lệ nâng cờ làm loại road edge, experimental không đổi routing; primary còn cờ không mở đường; SQLite restart tại cap, ledger mất thì pause; không có route thì không fallback.

**Definition of Done MVP:** một đợt demo có primary trigger → session active → quota reserve → fetch thật hoặc fixture có nhãn → Bronze/Silver → provisional Gold → impact DAG/KG → Gold impact + manifest → dashboard/routing → primary rebase → cooldown/stop; có test quota/late/outage, provenance và logs; core hoạt động khi streaming disabled. Không mặc định minutely forecast chính xác tại Sơn La, chưa chứng minh hiệu quả cảnh báo; các tham số là proposal. Không bắt buộc build UI DataOps; không Redis serving.
