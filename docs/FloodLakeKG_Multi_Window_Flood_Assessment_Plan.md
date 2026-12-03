# FloodLakeKG — Kế hoạch đánh giá nguy cơ lũ quét đa cửa sổ

**Phiên bản:** 2.0 | **Ngày:** 02/12/2026 | **Trạng thái:** Đặc tả đề xuất, chưa hiệu chỉnh hoặc triển khai.

**Phạm vi:** 179 lưu vực HydroBASINS L12 trong vùng nghiên cứu Sơn La. Tài liệu này mở rộng `Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx` từ cửa sổ 3 giờ sang đánh giá đa cửa sổ và dự phóng ngắn hạn. Hai tài liệu đi kèm là `FloodLakeKG_Adaptive_Streaming_Implementation_Plan.md` và `FloodLakeKG_Web_Dashboard_Implementation_Plan_v2.md`.

## 1. Mục tiêu và nguyên tắc

- Đánh giá ưu tiên rà soát lưu vực ở hiện tại và trong tương lai gần bằng SCS–CN, độ ẩm đất đầu đợt và runoff khí tượng.
- Tận dụng cập nhật GSMaP NOW mỗi 30 phút để tính lại assessment khi có dữ liệu đủ điều kiện; không nhầm cadence cập nhật với độ dài interval mưa.
- Sử dụng IFS precipitation/runoff forecast để phát hiện trước lưu vực có khả năng vượt ngưỡng; phát tín hiệu cho controller kích hoạt OpenWeather có chọn lọc.
- Tính mưa dư theo trạng thái đợt mưa, tổng hợp 1h, 3h, 6h; 12h và 24h chỉ phục vụ bối cảnh ban đầu. Giữ 3h là cấu hình đối chứng chính trước khi hiệu chỉnh quy tắc đa cửa sổ.
- Không sử dụng local inflow, upstream inflow, outflow, linear reservoir hoặc phương pháp B0–B3 cũ làm mô hình nghiệp vụ. Topology phục vụ KG và road routing, không cộng lưu lượng hạ lưu trong mô hình này.
- Kết quả là mức ưu tiên rà soát, không phải xác suất lũ, lưu lượng tại outlet, phạm vi ngập hay cảnh báo sơ tán đã được xác thực.

## 2. Nguồn dữ liệu và hợp đồng thời gian

| Nguồn | Biến | Vai trò |
|---|---|---|
| HydroBASINS L12 | basin_id, geometry, version | Đơn vị phân tích |
| HYSOGs250m + land cover + TR-55 | nhóm đất, lớp phủ, CN | CN nền theo diện tích |
| GSMaP NOW | mưa ước lượng vệ tinh | Đánh giá hiện tại gần thời gian thực, revision 30p theo cấu hình nguồn |
| GSMaP Standard | mưa lịch sử | Hiệu chỉnh, replay, đối chiếu NOW/forecast |
| IFS qua Open-Meteo | precipitation, soil moisture 0–7 cm, runoff | Độ ẩm trước đợt, tín hiệu runoff và dự phóng |
| ERA5-Land | soil moisture, surface runoff nếu chọn | Thực nghiệm lịch sử riêng |
| OpenWeather One Call | minutely precipitation forecast | Dự phóng tăng cường 0–60p ở các điểm được kích hoạt |
| Hồ sơ sự kiện/trạm | thời gian, vị trí, mực nước/lưu lượng | Kiểm chứng; không mặc định thiếu hồ sơ là không lũ |

Mọi phép tổng hợp dùng lượng nước mm trên interval `[start,end)`; rate mm/h phải quy đổi theo duration khi semantics nguồn cho phép. Soil moisture là m³/m³. Chuẩn UTC, UI UTC+7. Lưu `valid_start/end`, `model_run_time`, `issued_at`, `available_at`, `retrieved_at`, `published_at`, `revision_id`, source/product, coverage. Trường provider không cung cấp để null. Operational replay chỉ dùng thông tin đã khả dụng **và** hệ thống đã tiếp nhận/publish đúng thời điểm `as_of_time`.

Phân biệt:

- `as_of_time`: thời điểm ra quyết định, giới hạn thông tin.
- `target_time`: cuối cửa sổ đánh giá (có thể ở tương lai).
- `window_hours`: độ dài cửa sổ, không phải lead time.
- `forecast_lead_minutes`: target_time − as_of_time đối với dự phóng.
- `observation_cutoff`: cuối phần mưa vệ tinh hợp lệ liên tục được chọn cho đợt. Không mặc định bằng giờ hiện tại.

GSMaP NOW có thể là lượng/cường độ đại diện cửa sổ 1 giờ với bản cập nhật 30 phút. Phải xác nhận semantics từng product/file, interval và revision; không cộng hai cửa sổ 1h chồng nhau như hai lượng 30 phút. Nếu chưa chứng minh được phân bổ dưới giờ, sử dụng interval giờ không chồng lấn hoặc báo PARTIAL; chạy assessment khi bản mới đến nhưng không tạo dữ liệu 30 phút giả. Tương tự runoff IFS theo giờ trước, ERA5-Land phải chuẩn hóa accumulation/reset và đơn vị theo tệp. Chỉ dùng đúng biến runoff đã chốt, threshold riêng theo nguồn.

## 3. CN nền và trạng thái đợt mưa

### 3.1. CN nền

Chồng lớp basin, HYSOGs250m và land cover trên CRS diện tích phù hợp. Ánh xạ HSG (A/B/C/D và dual groups theo policy có căn cứ) và lớp sử dụng đất sang bảng TR-55. Tính:

`CN_II = sum(area_i * CN_i) / sum(area_i)` trên diện tích hợp lệ.

Lưu valid_area_ratio, CN lookup version, land-cover/HSG/geometry versions, các lớp chưa map. Không tự gán CN cho nhóm chưa xác định. Ngưỡng coverage là tham số cần chốt. Lấy CN tham chiếu ARC I và III theo bảng 10–1 NRCS với quy tắc tra/nội suy được version hóa. CN không đơn vị, kiểm tra 0 < CN ≤ 100.

### 3.2. Xác định đợt mưa

- Xác định đầu đợt dựa trên ngưỡng mưa tối thiểu và khoảng khô; thử 6/12 giờ trên tập hiệu chỉnh, khóa trước test. Khoảng thiếu dữ liệu không được coi là khô.
- Độ ẩm 0–7 cm gần nhất có valid_time trước đầu đợt và khả dụng tại thời điểm xác định đợt. Phân vị 33/67 theo basin, mùa và nguồn là giá trị khởi tạo cần kiểm chứng từ reference period trước test.
- Nhóm khô/trung bình/ẩm → ARC I/II/III; nếu thiếu/cũ thì CN_II + `CN_FALLBACK` (ngưỡng tuổi cần chốt). Giữ CN cố định trong suốt đợt.
- Forecast có thể tạo trạng thái đợt giả định nếu chưa có đợt thực; dùng độ ẩm trước đầu đợt giả định đã khả dụng tại as_of; gắn nhãn provisional, không cập nhật trạng thái thực.
- Khi revision mưa thay đổi đầu đợt hoặc giá trị đã tính, dựng lại từ checkpoint trước interval bị ảnh hưởng, lưu phiên bản mới; không xóa kết quả từng được biết ở quá khứ.

### 3.3. Công thức SCS–CN

Với P là mưa tích lũy **từ đầu đợt** (mm):

```text
S  = 25400 / CN - 254
Ia = 0.2 * S
E(P) = 0                             nếu P <= Ia
E(P) = (P - Ia)^2 / (P - Ia + S)      nếu P > Ia
ΔE_i = E(P_end_i) - E(P_start_i)
```

E là mưa dư ước tính, không phải discharge. Với cùng phiên bản dữ liệu và CN, E không giảm khi P tăng; ΔE không âm (sai số float xử lý bằng tolerance). Không reset P tại đầu rolling window. Khi qua đợt mới, khởi tạo trạng thái mới theo quy tắc trên. Cửa sổ cắt nhiều đợt: cộng các ΔE thuộc từng đợt, không nối P giữa các đợt.

## 4. Multi-window assessment

Với cửa sổ w kết thúc tại t, trên tập interval đã chuẩn hóa không chồng lấn:

```text
P_w(t) = sum(P_interval thuộc [t-w,t))
E_w(t) = sum(ΔE_interval thuộc [t-w,t))
R_w(t) = sum(R_interval thuộc [t-w,t))
```

| Window | Tín hiệu | Vai trò |
|---|---|---|
| 1h | P_1h, E_1h, R_1h | Mưa tập trung ngắn hạn |
| 3h | P_3h, E_3h, R_3h | Cấu hình chính ban đầu |
| 6h | P_6h, E_6h, R_6h | Tích lũy kéo dài |
| 12h, 24h | P_w, E_w, R_w | Bối cảnh; chưa tham gia xếp hạng mặc định |

Một lần tính chuỗi ΔE phục vụ tất cả cửa sổ. Nếu boundary cắt interval giờ, chỉ phân bổ theo policy đã kiểm chứng (uniform allocation là xấp xỉ, cần flag), nếu không đủ thì null/PARTIAL hoặc dùng mốc giờ đã căn chỉnh. Tính coverage bằng thời lượng và diện tích hợp lệ, không điền 0 cho missing. Không nhất thiết tất cả 179 basin có assessment mới sau mỗi lần poll. Cadence mục tiêu 30 phút, publish theo data readiness và snapshot nhất quán.

### 4.1. Ngưỡng và phân nhóm theo từng cửa sổ

Ngưỡng `T_E(w)`, `T_R(w)` dương, tách theo nguồn, window, cấu hình (và basin/mùa nếu đủ mẫu), calibration version và assessment type. Không tự nhân/chia ngưỡng 3h cho 1h/6h. Chỉ đánh giá chính thức khi config đã khóa; trước đó gắn nhãn experimental. Với giá trị hợp lệ:

`e_ratio = E_w / T_E(w)`; `r_ratio = R_w / T_R(w)`.

| E | R | priority_level | quality |
|---|---|---|---|
| ≥ ngưỡng | ≥ ngưỡng | PRIORITY_REVIEW | OK |
| ≥ | dưới | MONITOR | OK |
| dưới | ≥ | MONITOR | OK |
| dưới | dưới | NOT_FLAGGED | OK |
| ≥ | thiếu (hoặc ngược lại) | MONITOR | PARTIAL |
| dưới | thiếu (hoặc ngược lại) | NOT_FLAGGED | PARTIAL |
| thiếu | thiếu | NO_DATA | NO_DATA |

STALE là cờ riêng; nếu quá freshness limit thì tín hiệu không đủ điều kiện cho live. Trong từng nhóm dùng `ranking_ratio = max(valid e_ratio, valid r_ratio)`; sort nhóm giảm ưu tiên, tỷ số giảm dần, basin_id tăng dần. NO_DATA không rank. Hai tín hiệu không độc lập, không cộng E và R, không diễn giải tỷ số như xác suất.

### 4.2. Tổng hợp đa cửa sổ (đề xuất cần kiểm chứng)

Trước hiệu chỉnh: dashboard và controller dùng 3h làm mặc định, 1h/6h hiển thị bổ sung. Sau khi khóa ngưỡng cho cả ba, thử chính sách `MAX_PRIORITY`: chọn mức cao nhất trên window hợp lệ; tie theo ratio rồi window theo thứ tự 3h, 1h, 6h. Lưu `trigger_window_hours`, `aggregation_policy_id`, lý do và trạng thái đầy đủ từng cửa sổ. Rank các basin cùng scope, target, as_of, config và policy. Không trộn E_1h với R_6h để kết luận cả hai đạt ngưỡng; phải cùng window. Nếu window thiếu, không suy ra an toàn. Kiểm tra số false/extra flags tăng khi dùng max; chỉ promote policy nếu kết quả giữ được cân bằng recall và workload trên test độc lập.

## 5. Đánh giá hiện tại và dự phóng IFS

```mermaid
flowchart TD
    A[GSMaP NOW revision] --> B[Chuẩn hóa interval và aggregation 179 basin]
    C[CN nền + độ ẩm trước đợt] --> D[Storm state + SCS-CN]
    B --> D
    D --> E[Delta E và rolling 1h 3h 6h]
    F[IFS runoff] --> G[Runoff rolling windows]
    E --> H[CURRENT assessment]
    G --> H
    I[IFS precipitation forecast] --> J[Clone storm state + projected SCS-CN]
    D --> J
    J --> K[PROJECTED assessment]
    G --> K
    H --> L[Publish Gold + candidate event]
    K --> L
    L --> M[Adaptive monitoring controller]
```

### 5.1. CURRENT

Dùng GSMaP đã khả dụng và trạng thái đợt thực; runoff từ nguồn khí tượng được chọn trên cùng cửa sổ; runoff là model estimate, không phải trạm đo. Target gần nhất có coverage thích hợp; nếu target < as_of hiển thị độ cũ. Mỗi lần GSMaP NOW/IFS cập nhật hoặc có revision hợp lệ, chạy lại phần bị ảnh hưởng và publish idempotent. Nếu IFS chỉ có forecast cho khoảng đã qua, ghi đúng loại nguồn và thời điểm phát hành, không gọi là quan trắc.

### 5.2. PROJECTED

Tại as_of, chọn IFS run đủ điều kiện, dự phóng tới +1h, +3h, +6h (mốc khởi tạo). Clone storm state ở observation_cutoff, ghép mưa IFS cho phần sau cutoff, xử lý gap và overlap theo policy nguồn. Nếu cần bridging khoảng cutoff đến as_of, ghi `estimated_gap` và provenance; không nhập bridge vào trạng thái đã quan trắc. Nếu không đủ nguồn, trả PARTIAL/NO_DATA. Chạy SCS–CN trên chuỗi ghép và tính E_w(t_target), R_w(t_target) với runoff IFS cùng khoảng. Các threshold dự phóng có config riêng; không tự coi threshold lịch sử là đã valid cho forecast.

Lưu `first_projected_crossing_time` nếu chuỗi target đủ để xác định (độ chính xác chỉ tới timestep thực). Phát `flood.assessment.updated` sau publish, chứa assessment ID, revision, target, window, priority, ratios, quality, source freshness. Candidate chọn theo CURRENT/PROJECTED; quyền phân bổ quota thuộc streaming controller.

## 6. Tinh chỉnh dự phóng bằng OpenWeather

Chi tiết orchestration xem tài liệu streaming. Tại lần nhận forecast mới:

1. Tổng hợp spatial sampling thành mưa ước lượng basin; coverage và sampling method có version, không giả sử một điểm đại diện toàn basin.
2. Chọn primary storm state mới nhất đủ điều kiện tại as_of. Clone; ghép chuỗi quan trắc/bridge/forecast sao cho mỗi interval chỉ chọn một nguồn. OpenWeather chỉ thay phần forecast phù hợp trong 0–60p, không ghi đè GSMaP. Giữ IFS ngoài horizon nếu tính target xa hơn và ghi rõ mixed source.
3. Với r_i (mm/h) từng phút có semantics được xác minh, `p_i = r_i / 60` mm. Tính `P_hat = P_base + sum(p_i)`, `E_hat = E(P_hat)` và ΔE từng phút; nếu có gap/đợt mới xử lý theo mục 3. Không cộng revision cũ với revision mới.
4. Tính projected ΔE 5/15/30/60p và E_w/R_w tại target trong horizon, chỉ gắn mức ưu tiên khi đủ coverage và config ngưỡng thích hợp. Runoff vẫn lấy IFS theo giờ; không phát minh runoff từng phút. Soil moisture đầu đợt và CN giữ nguyên.
5. Publish `STREAMING_PROVISIONAL` với base_assessment_id, forecast revision, coverage, expiry, source mix. Có thể tăng mức chú ý bổ sung; không tự hạ hoặc ghi đè primary. Nếu chưa có threshold cho mixed source thì chỉ hiển thị tín hiệu mưa/mưa dư và threshold crossing giả định có nhãn experimental.
6. Khi GSMaP mới về, thay phần ước tính tương ứng bằng dữ liệu vệ tinh, rebuild storm state, rebase dự phóng; giữ lịch sử forecast để kiểm chứng. Forecast quá hạn không tự trở thành observed rainfall.

## 7. Lakehouse contract đề xuất

Tên bảng là logical design; kiểm tra schema repo trước khi migration. Không tạo namespace streaming riêng.

| Dataset | Grain | Nội dung |
|---|---|---|
| `silver.basin_cn_features` | basin_id × feature_version | CN I/II/III, coverage, mapping |
| `silver.basin_storm_state` | basin_id × event_id × state_time × state_revision | P, E, CN, ARC, SM đầu đợt, coverage, inputs |
| `silver.basin_excess_interval` | basin_id × event_id × interval × config × revision | P interval, ΔE, lineage |
| `gold.basin_flood_assessment` | basin × as_of × target × window × config × revision | CURRENT / PROJECTED (type trong config/key) |
| `gold.basin_assessment_summary` | basin × assessment type × as_of × target × policy × revision | mức tổng hợp, trigger window, rank |
| `gold.basin_streaming_assessment` | basin × as_of × target × window × config × revision | provisional, base ID, expiry, source mix |

Contract chung: `assessment_id`, `assessment_type`, `basin_id`, `rain_event_id`, `as_of_time`, `target_time`, `window_start/end`, `window_hours`, `observation_cutoff`, `forecast_lead_minutes`, `configuration_id`, `threshold_version`, `aggregation_policy_id`, `cn_base/selected`, `arc_class`, `soil_moisture_at_event_start`, `cn_fallback`, `rain_event_accum_mm`, `excess_event_accum_mm`, `rainfall_mm`, `excess_rainfall_mm`, `runoff_mm`, `excess_threshold_mm`, `runoff_threshold_mm`, `excess_ratio`, `runoff_ratio`, `ranking_ratio`, `priority_level`, `priority_rank`, `reason_codes`, source/revision/coverage riêng từng tín hiệu, `data_status`, `quality_status`, `published_at`, `snapshot_id`, `supersedes_id`. Summary lưu các child assessment IDs. Với provisional thêm `base_assessment_id`, `forecast_revision_ids`, `expires_at`, `monitoring_session_id`.

Append revision và latest eligible view; không ghi đè lịch sử. Deterministic ID/hash từ natural key và input versions; retry không tạo duplicate. DQ dùng chung meta/quarantine, operational failure không biến thành DQ failure. Publish event sau khi Gold và evidence đủ điều kiện; reconcile event delivery theo assessment ID.

## 8. Kế hoạch thực nghiệm

Giữ bốn cấu hình từ tài liệu gốc: baseline mưa 3h/P99 (chỉ đối chứng nghiên cứu, không dùng pipeline B0–B3 cũ), CN cố định, CN theo độ ẩm, CN theo độ ẩm + runoff. Sau đó thêm multi-window và adaptive streaming.

| Experiment | So sánh | Dữ liệu cần |
|---|---|---|
| A | Mưa 3h/P99 vs CN cố định | Mưa, CN, sự kiện |
| B | CN cố định vs CN theo độ ẩm | Thêm SM trước đợt |
| C | CN theo độ ẩm vs + runoff | Thêm runoff đúng nguồn |
| D | 3h vs 1h/3h/6h và MAX_PRIORITY | Chung các đợt đủ coverage |
| E | IFS projected vs IFS + adaptive OpenWeather | Forecast archive biết as-of, session logs |

Chia train/calibration/test theo nguyên đợt mưa; không chia row ngẫu nhiên; giữ toàn bộ basin của một đợt cùng tập. Chọn khoảng khô, phân vị, coverage/freshness, ngưỡng và policy trên calibration, khóa trước test. So sánh cùng sample đủ dữ liệu; báo tỷ lệ bị loại và kết quả trên toàn bộ available scope để tránh che missing. ERA5-Land lịch sử không được báo thành hiệu quả IFS operational. OpenWeather không backfill giả; ghi archive từ ngày vận hành.

Metric: top-5 recall của basin có ghi nhận lũ, rank/median rank, số basin-event flagged và workload; lead time chỉ khi thời điểm sự kiện đủ chính xác và cờ phát trước sự kiện; coverage và CN fallback ratio; forecast rainfall MAE/bias theo lead và matching interval, dùng GSMaP Standard như reference vệ tinh chứ không ground truth tuyệt đối; số request và tỷ lệ candidate được giám sát. Hồ sơ không ghi nhận lũ giữ unknown, không tự tính false-positive rate như có nhãn âm đầy đủ. Nếu có trạm, đối chiếu thời điểm và tính tương quan/khả năng phát hiện, không chuyển mưa dư thành discharge để so trực tiếp.

## 9. Roadmap triển khai và acceptance criteria

- [ ] M0 — Audit nguồn, interval/units/revision, geometry/soil/land-cover, archive IFS và event labels; chốt data contract. Gate: fixture cho GSMaP NOW chồng lấn, runoff deaccumulation, source missing.
- [ ] M1 — CN static + ARC lookup + coverage/DQ; kiểm tra area weights và lookup version. Gate: CN nằm trong miền hợp lệ, missing không giả CN.
- [ ] M2 — Storm segmentation, antecedent SM, SCS–CN incremental state, revision replay. Gate: CN cố định; E=0 khi P≤Ia; tổng ΔE khớp E cuối đợt; không reset mỗi window; gap không thành dry.
- [ ] M3 — Multi-window E/R, threshold config, per-window/rank summary. Gate: test cả bảy trường hợp tín hiệu, window cắt hai đợt, tie, missing, threshold version; E/R cùng interval.
- [ ] M4 — Primary CURRENT và IFS PROJECTED + publish event. Gate: forecast không mutate actual state, as-of test không leakage, source revision và cutoff rõ ràng; retry idempotent.
- [ ] M5 — Calibration + held-out evaluation A–D. Gate: báo cáo coverage, workload, top-k và limitations, khóa config; nếu thiếu nhãn/nguồn thì ghi chưa kiểm chứng.
- [ ] M6 — Streaming refinement (tài liệu 02) và đánh giá E. Gate: clone/rebase, source priority, expiry, no downgrade primary; không cần có streaming để chạy M0–M5.
- [ ] M7 — Web GIS/KG/routing adapter (tài liệu 03). Gate: labels, unit, time, data quality và model config khớp output; không tuyên bố safety/inundation.

## 10. Tham số chưa chốt và tài liệu tham chiếu

Giữ 3h primary; 1/3/6h đánh giá đa cửa sổ là đề xuất; 12/24h context. Cadence 30p là target theo GSMaP NOW, chưa xác nhận khả năng tạo interval 30p độc lập. Dry gap 6/12h, SM p33/p67, Ia=0.2S theo phương pháp gốc, threshold theo window, freshness, coverage, mixed-source policy và projected horizons đều phải kiểm chứng. Không tuyên bố kết quả mô hình đã đạt chất lượng khi chưa có thực nghiệm. Phương pháp không phụ thuộc vào OpenWeather có runoff/soil moisture; giữ IFS cho hai biến đó.

**Nguồn cơ sở:** `Ke_hoach_SCS_CN_do_am_va_runoff_Son_La.docx`, mục 1–5 và danh mục [1]–[6]: HEC-HMS SCS Curve Number Loss Model; USDA SCS TR-55 (1986); NRCS NEH Part 630 Chapter 10 (2004); Open-Meteo ECMWF Forecast API; ECMWF ERA5-Land documentation; Ross et al. (2018), HYSOGs250m. Tham số đa cửa sổ, projected assessment và adaptive refinement là phần mở rộng đã trao đổi, chưa phải kết luận của các tài liệu trên. Tài liệu provider cần đối chiếu lúc triển khai: https://sharaku.eorc.jaxa.jp/GSMaP/ ; https://open-meteo.com/en/docs/ecmwf-api ; https://openweathermap.org/api/one-call-4 .
