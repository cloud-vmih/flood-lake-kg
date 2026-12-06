# River Network: cao độ và slope theo đường dòng chảy DEM — Implementation Plan

> **For agentic workers:** dùng `executing-plans` hoặc `subagent-driven-development` để thực hiện từng task và review. Đây là kế hoạch, chưa cho phép tự sửa dữ liệu, trigger DAG, đổi trạng thái pause hoặc triển khai dependency lên container đang chạy. Không tự commit/merge/đổi branch.

**Goal:** thay cách lấy một pixel tại hai endpoint HydroRIVERS bằng đối sánh nút và đường dòng chảy có ràng buộc topology; chỉ công bố drop/slope khi có đủ bằng chứng.

**Architecture:** kernel thủy văn dùng chung tạo artifact DEM routing có provenance. Spark/Sedona giữ discovery, revision selection, topology, join, DQ, publish; kernel native xử lý conditioning, D8 và lần đường. River Network và Static Feature dùng cùng artifact khi yêu cầu grid/domain/config trùng nhau, không phụ thuộc output của nhau.

**Tech Stack:** Spark/Sedona/Iceberg hiện tại, Rasterio/NumPy, backend PySheds cho pilot; pin phiên bản và dependency sau smoke tương thích ở Task 2. Không thêm dịch vụ thường trực hoặc DAG conditioning riêng.

**Spec:** mục 1–5 của file này; evidence tại [báo cáo điều tra](../../river_negative_drop_investigation_20261116.md), `dataset/qa/river_negative_drop_check_20261116.json`, `dataset/qa/river_negative_drop_spatial_20261116.json`.

## Ràng buộc chung

- Giữ nguyên geometry nguồn, `NEXT_DOWN`, business key, river/node IDs của topology. Vị trí snap là geometry dẫn xuất, không thay hash node gốc.
- Không đảo geometry, lấy `abs(drop)`, clamp về 0 hoặc chọn pixel thấp nhất/nearest water để làm kết quả production.
- Một node hợp lưu có một vị trí snap cho cả component/build, dùng chung bởi mọi reach liên quan. Candidate phải xét đồng thời khả năng kết nối các reach.
- Giữ `length_km` gốc theo semantics hiện tại. Slope mới dùng `dem_path_length_m`, không trộn chênh cao của đường mới với chiều dài một đường khác.
- Tách DEM gốc dùng đo cao độ khỏi DEM routing đã conditioning. Gradient nhân tạo khi resolve flats không được công bố thành physical elevation drop.
- Thiếu coverage, ambiguous matching hoặc đường không nối đúng topology => nullable + quality reason. Không đặt mục tiêu bắt buộc mọi dòng đều có slope.
- Không burn đường HydroRIVERS thô vào DEM trong pilot đầu vì có thể ép dòng chảy đi qua chính vị trí sai đang điều tra.
- Không conditioning từng reach hoặc từng tile độc lập rồi ghép flow accumulation. Đơn vị xử lý phải là domain liên thông có kiểm tra boundary/inflow; mosaic tile trước xử lý.
- Không nới DQ để giảm số warning. Không dùng đại lượng terrain slope thay cho channel slope.
- Đợt đầu chỉ pilot vùng ba reach đã điều tra và mạng nối với chúng; chưa tính lại toàn Silver/Static Feature.

## 1. Bằng chứng và vấn đề cần giải quyết

Kiểm tra subset: 5.803 reach có NEXT_DOWN trong vùng đều nối cuối reach vào đầu downstream; không thấy đảo hướng. Có 322 drop âm trong 3.068 cặp endpoint có DEM mosaic hợp lệ; không đồng nhất tập này với 1.215 âm trong preview 10 tile Raw trước đó.

Reach 41125576 có Raw endpoint 239,8 m và 478,4 m, drop -238,6 m. Endpoint cuối của ba reach 41125576, 41124438, 41126903 nằm ngoài class80 WorldCover 2021, cách khoảng 327–350 m. Đây là evidence vị trí không khớp mặt nước, chưa tách được sai vị trí gốc, biến động sông/hồ và khác niên đại dữ liệu. Không suy ra endpoint nước gần nhất là đúng node cần snap.

Code hiện tại:
- `silver_river/dem.py`: lấy native pixel, negative => null/warning; giữ làm baseline so sánh.
- `silver_river/normalize.py`: node ID từ endpoint nguồn; phải giữ identity ổn định.
- `silver_static_features/hydrology.py`: khi endpoint đảo cao độ có dùng `abs(end-start)` cho aggregate gradient. Cần audit semantics trước khi nối kernel chung; chưa tự đổi số liệu teammate đã tính.
- Chưa thấy kernel conditioning/flow accumulation dùng chung trong code hiện có. Tái sử dụng được Rasterio I/O, CRS helpers, revision selection, Spark publish/DQ; không tuyên bố đã có routing artifact sẵn.

## 2. Quyết định thuật toán

### 2.1 Routing domain và DEM

Chọn hydrological domain phủ pilot, upstream contribution và outlet hợp lệ, có buffer ngữ cảnh. Bbox buffer đơn thuần không chứng minh accumulation đúng. Kiểm tra inflow chạm boundary, đường trace chạm boundary, nodata cắt miền và footprint tile. Domain bị cắt upstream thì accumulation ghi `local_to_domain`, không quảng bá là tổng diện tích đóng góp thật; matching dựa vào đó phải có warning/guard.

Reproject/resample DEM một lần vào CRS đo mét phù hợp; pilot Sơn La dùng EPSG:32648 như config hiện tại, không hardcode cho mở rộng toàn Việt Nam. Lưu grid transform, resolution thực tế, nodata, vertical unit/datum metadata nếu có và thuật toán resampling. Không hiểu 30 m danh nghĩa là mỗi pixel EPSG:4326 có kích thước đúng 30×30 m.

PySheds pilot: fill pits/depressions, resolve flats, D8 direction, accumulation. Backend được chọn vì có chuỗi API này theo [tài liệu chính thức](https://github.com/pysheds/pysheds/blob/master/README.md); không dùng benchmark máy tác giả làm ETA của project.

Lưu riêng `original_metric_dem`, `conditioned_dem`, `conditioning_delta`, `flow_direction`, `flow_accumulation`, valid mask và manifest. Giới hạn độ thay cao độ do conditioning là tham số DQ phải hiệu chuẩn/pin trước publish; không tự fill các hố lớn/hồ thật rồi coi đó là địa hình quan trắc.

### 2.2 Chọn node và đường dẫn

- Tạo candidate cells theo accumulation threshold diện tích (km², chuyển sang cell theo grid), khoảng cách tới node và corridor reach.
- Pilot thử radius 100/300/500 m và threshold 0,1/0,5/1 km² để đo sensitivity, không tự chốt combo làm production default. Không snap xa hơn max radius đã pin.
- Ràng buộc candidate downstream phải reachable từ candidate upstream bằng D8; các nhánh tại cùng node phải chọn cùng cell. Kiểm tra hai node phân biệt bị collapse vào một cell, reach bị loop và đường đi nhầm nhánh.
- Không tối đa accumulation đơn độc vì có thể hút sang sông lớn cạnh bên. Dùng distance/corridor deviation cùng connectivity; score, trọng số và ambiguity margin phải pin trong config trước publish.
- Khi nhiều nghiệm gần tương đương, trả `ambiguous_snap`, không chọn tùy thứ tự partition.
- WorldCover water hỗ trợ review/matching confidence; không dùng làm hard ground truth vì khác niên đại và có thể bỏ suối nhỏ.
- Hồ/mặt phẳng: đường routing có thể được tạo để thoát nước nhưng độ dốc vật lý chưa được chứng minh. Cho phép drop0/slope0 có trạng thái `flat_or_waterbody`; không dùng epsilon flats để tạo slope giả. Việc dùng slope này cho Tc là policy riêng, không thuộc đợt này.

### 2.3 Tính kết quả

```text
z_up, z_down = sample original_metric_dem tại hai snapped node
physical_drop_m = z_up - z_down
path_length_m = tổng khoảng cách mét các bước trên traced path
channel_slope_m_m = physical_drop_m / path_length_m
```

Nếu original profile vẫn âm/bất thường dù routing path hợp lệ: giữ null/warning, không thay bằng conditioned elevations. Lưu original/conditioned profile và conditioning statistics trong diagnostics để giải thích. Thuật toán bảo đảm thoát nước không đồng nghĩa đo được độ dốc vật lý đúng.

## 3. Workflow và artifacts

```mermaid
flowchart TD
    A[Pin river, basin, Raw DEM và coverage snapshot] --> B[Kiểm domain, coverage, CRS, budget]
    B --> C[Build hoặc reuse routing artifact có checksum]
    C --> D[Spark tập hợp node topology dùng chung]
    D --> E[Candidate cells và matching có connectivity]
    E --> F[Trace đường giữa node và kiểm profile]
    F --> G[Đo drop trên DEM gốc và length của path]
    G --> H[DQ và diagnostics theo reach/node]
    H --> I[Stage rồi merge Silver có lineage]
```

Artifacts dùng shared staging bền vững: `hydrology/<signature>/manifest.json`, GeoTIFF raster, node/reach diagnostics Parquet, path geometry Parquet. Signature gồm DEM object IDs/checksums, domain geometry digest, CRS/grid, conditioning/backend versions và config; node/path matching signature bổ sung river revision và matching policy. Không tạo cycle dependency River ↔ Static Feature.

Chỉ reuse khi manifest ready và tất cả checksum/grid/config khớp; file có sẵn chưa đủ để skip. Ghi staged files trước rồi chốt manifest nguyên tử. Một builder cho cùng signature, có lock/recovery; không truyền raster array qua XCom/collect/broadcast Spark.

## 4. Output và revision

Giữ geometry/length nguồn trong `silver.dim_river_reach`. Đề xuất bổ sung nullable vào `silver.river_reach_edge`:

| Field | Mục đích |
| --- | --- |
| `dem_path_length_m` | Mẫu số thực tế của slope dẫn xuất |
| `hydraulic_method` | `dem_d8_topology_snap_v1` hoặc legacy method |
| `hydraulic_quality_status` | passed/warning/unavailable |
| `hydraulic_reason_code` | Lý do không có kết quả hoặc cảnh báo chính |
| `hydrology_artifact_id` | Tham chiếu manifest/diagnostics đã pin |

`elevation_drop_m`, `channel_slope_m_m` hiện có chỉ cập nhật nếu build mới được công bố theo revision/merge policy hiện hành. Không ghi đè output production để thử pilot. Kiểm tra business key thật trong models/publisher trước khi đổi version; version chỉ đổi theo policy hiện có, không tự sinh một row mới cho từng lần thử parameter.

Node diagnostics chứa original/snapped coordinates, cell index, snap distance, candidates/score, connectivity và reason; reach diagnostics chứa path, profile statistics, DEM IDs, boundary/conditioning flags. Lưu node/path diagnostics theo build artifact, chưa thêm hai bảng Iceberg domain mới trong đợt này. Meta snapshot refs/lineage trỏ đủ artifact và input objects.

## 5. Bản đồ file

Mọi production path dưới `src/flashflood_data/`:

| File | Thay đổi và quan hệ gọi |
| --- | --- |
| `shared/geospatial/hydrology.py` | Tạo: contract/models, backend conditioning/D8/trace và artifact I/O dùng chung; không biết River IDs hay bảng Silver |
| `pipelines/silver_river/hydraulics.py` | Tạo: adapter matching node topology, score/candidate/trace, diagnostics; gọi shared kernel, được Spark job gọi |
| `pipelines/silver_river/dem.py` | Giữ native loader/checksum/tile selection và baseline legacy; gọi adapter mới theo method config, tránh hai loader khác semantics |
| `pipelines/silver_river/config.py`, `config/pipelines/silver/river_network.yaml` | Thêm conditioning/domain/matching/budget/method policy; tách khỏi `snap_tolerance_m` topology hiện có |
| `pipelines/silver_river/models.py`, `pipeline.py`, `runtime.py`, `spark_job.py` | Pin artifact/config vào plan/signature, stage diagnostics, route method; XCom chỉ refs/counters |
| `pipelines/silver_river/quality.py`, `config/quality/silver_river_network.yaml` | DQ node/path/elevation và warning/fatal policies |
| `storage/iceberg_schemas.py`, `docs/schema_contract/data.md` | Nullable schema additions và định nghĩa slope/length/method, migration không phá bản cũ |
| `pipelines/silver_static_features/hydrology.py`, `terrain.py` | Consumer dùng chung artifact khi scope/grid/algorithm khớp; audit riêng aggregate `abs()` và basin-boundary clipped reaches |
| `requirements/`, `infra/docker/spark/Dockerfile` | Pin backend và dependency tương thích sau Task2, smoke trên worker thực tế; Airflow không cài thêm nếu chỉ dispatch |

Thứ tự đọc khi implement: config/contract → shared kernel → matching adapter → DEM/Spark integration → DQ/publish → Static Feature consumer.

## 6. Tasks triển khai

Mỗi task: test fail → code tối thiểu → test pass → review. Không commit tự động.

### Task 1 — Contract, schema và policy

**Files:** config/models/schema/DQ config nêu trên; tạo `tests/unit/pipelines/silver_river/test_hydraulics.py` và `tests/unit/shared/geospatial/test_hydrology.py`; sửa schema contract tests hiện có.

- [x] Định nghĩa frozen config cho method, radius/threshold, score/ambiguity, budget/domain và version; không tái sử dụng topology snap tolerance cho DEM search radius.
- [x] Test reject NaN/âm/bad CRS/thiếu version, nullable legacy output, giữ node IDs và chiều dài gốc.
- [x] Thêm nullable fields ở mục4 và artifact contracts. Test slope denominator là path length; profile âm không được abs/clamp.
- [x] Chạy `.venv/bin/pytest -q tests/unit/pipelines/silver_river tests/contract/storage/test_silver_river_schemas.py`; xem test fail trước implementation rồi chạy lại đạt.

### Task 2 — Backend và resource gate

**Files:** `shared/geospatial/hydrology.py`, requirements/Spark image, tạo `spark/jobs/smoke_river_hydrology.py` và shared kernel tests.

- [x] Pin release backend/deps tương thích Python/NumPy của image hiện có; smoke import và chuỗi conditioning/D8 trên cả driver/worker trước cập nhật image runtime.
- [x] Định nghĩa interface `build_routing_artifact(dem_sources, domain, policy, output_root) -> manifest`.
- [x] Test toy DEM có pit, flat, nodata và boundary; conditioning giữ raw elevations riêng, routing D8 không loop.
- [x] Đo RSS/time thực tế theo số cell; preflight ước lượng bộ nhớ có headroom, một worker native/job. Budget vượt => block hoặc chia theo domain thủy văn có boundary contract, không chia tile tùy ý.
- [x] Chưa đạt resource gate thì không mở rộng ra toàn Sơn La. Không dùng budget Airflow scheduler để chạy kernel.

### Task 3 — Artifact, coverage và caching

**Files:** shared kernel/artifact I/O, `silver_river/dem.py`, planner/runtime; tests shared + river.

- [x] Reuse loader Raw/checksum hiện có, pin tile revisions và valid mask; test seam, missing tile, CRS/unit mismatch và boundary-cut flow.
- [x] Build manifest/signature từ nội dung input/config/domain. Test warm reuse, checksum sai, stale algorithm, crash trước ready và concurrent builder.
- [x] Conditioning chỉ chạy một lần/domain/signature, không lặp mỗi reach hoặc Spark partition. Raster/path được đọc theo window, không collect toàn dataset vào driver.
- [x] Chạy unit suite và smoke artifact cold/warm, lưu RAM/time/input digest vào QA evidence.

### Task 4 — Shared-node matching và path tracing

**Files:** `silver_river/hydraulics.py`, normalize/topology chỉ sửa interface cần thiết, `test_hydraulics.py`.

- [x] Interface `match_nodes(nodes, reaches, routing_manifest, policy) -> node_diagnostics`; `trace_reaches(reaches, node_diagnostics, routing_manifest, policy) -> reach_diagnostics`.
- [x] Test Y-junction dùng một snapped cell chung, đường song song không hút sang nhánh lớn, node collapse, disconnected/reversed/loop, MultiLineString và deterministic partition order.
- [x] Test exact node identity giữ nguyên dù snapped coordinate đổi. Với node không có nghiệm dùng chung cho các nhánh, trả ambiguous chứ không snap riêng từng edge.
- [x] Trace D8 có giới hạn step và kiểm đúng downstream target; lưu khoảng cách/corridor score và reasons. Không ép trace đi qua vector nguồn bằng burning.
- [x] Chạy `.venv/bin/pytest -q tests/unit/pipelines/silver_river/test_hydraulics.py` và review bằng toy topology trước dữ liệu thật.

### Task 5 — Tính đại lượng và DQ

**Files:** adapter/DEM/quality/schema tests; shared quality framework hiện có được tái sử dụng.

- [x] Đo cao độ trên DEM gốc, length trên traced path; lưu riêng routing-only gradient. Test raw âm dù conditioned dương vẫn null/warning.
- [x] Row warning: outside coverage, nodata, ambiguous snap, wrong branch, boundary hit, original profile anomaly, excessive conditioning, flat/waterbody.
- [x] Fatal build: thiếu CRS/unit, checksum/manifest hỏng, inconsistent node coordinates, graph invalid hoặc duplicate business key; route quarantine theo framework hiện có, không sửa dữ liệu upstream để che lỗi.
- [x] Profile review dùng max rise/total ascent và conditioning delta đã pin; không tự học threshold từ chính batch rồi coi là QA chuẩn.
- [x] Test không publish slope nếu length<=0/trace chưa chứng minh/quality không đạt; zero drop thật giữ 0 và flag phù hợp.

### Task 6 — Tích hợp Spark/DAG, signature và lineage

**Files:** river planner/runtime/spark_job/pipeline/README, DAG contract tests hiện có, tạo `tests/integration/silver/test_river_hydraulics.py`.

- [x] Method mới opt-in, không tự thay legacy trên run đang chạy. Trong DAG hiện có thêm bước prepare artifact có resource gate; Spark app nhận URI/signature, không nhận ndarray.
- [x] Pin artifact vào build signature/input refs; config/input/domain đổi => tính lại; rerun cùng signature và output proof đủ => skip.
- [x] Stage output và diagnostics trước merge; publish/audit failure replay idempotent. Không đổi semantics business key để né update.
- [x] Test discover → prepare → match/trace → DQ → stage → publish → audit → replay/skip bằng local Iceberg và Spark image thật.

### Task 7 — Pilot và chốt thông số

**Files:** `spark/jobs/smoke_river_hydrology.py`, QA artifacts và runbook mới `docs/runbooks/river_hydrologic_dem_pilot.md`.

- [ ] Pilot ba reach 41125576/41124438/41126903 **cùng component/nhánh downstream-upstream cần thiết**, không cắt riêng từng line.
- [ ] So radius/threshold ở mục2 theo connectivity, ambiguity, profile, snap distance và map review; giữ một holdout gồm reach dương/âm/flat và gần boundary.
- [ ] So baseline endpoint với method mới: coverage, negative/unknown counts, path length ratio, node consistency, conditioning delta, RSS/time. Giảm âm không đủ để pass.
- [ ] Gate hard: không node lệch nhau tại hợp lưu, không path ngược/loop/sai target, không tự chữa âm bằng conditioned/abs; hồ/ambiguous vẫn được giữ null.
- [ ] Chỉ pin production thresholds sau review evidence. Nếu không có nghiệm tốt, báo chưa đủ dữ liệu/thuật toán; không tự nới radius hoặc burn vector.

### Task 8 — Dùng chung với Static Feature và rollout

**Files:** static feature hydrology/terrain và tests tương ứng, River README, data.md, pipeline roadmap/performance log.

- [ ] Audit `abs()` hiện tại, báo phạm vi feature/build bị ảnh hưởng cho teammate. Pilot đổi aggregate sang chỉ lấy gradient hợp lệ theo cùng policy, có version riêng; không ghi đè output đang dùng.
- [ ] Static Feature lấy artifact cùng signature khi domain/grid khớp, kể cả dùng riêng upstream adapter; clipped river tại ranh basin không tự coi endpoint clip là snapped global node.
- [ ] Smoke dependency/image, full `.venv/bin/pytest -q`, Ruff và `git diff --check`. Kiểm task live trước recreate; không trigger/rebuild toàn Silver trong bước viết code.
- [ ] Khi được triển khai: tạo build mới có lineage, review row deltas, giữ rollback theo snapshot/artifact, cập nhật runbook. Chưa backfill các basin feature/Tc cho đến khi review tác động xong.

## 7. Gate hoàn tất và giới hạn

- [ ] Pilot chứng minh được đường giữa node đúng topology; node shared, physical elevation và routing elevation tách biệt.
- [ ] Mọi kết quả có method/path length/DEM provenance/quality; null có lý do, không che trường hợp chưa giải được.
- [ ] Native memory/time đã đo, cold/warm reuse qua; không chạy toàn Việt Nam hoặc từng reach conditioning riêng.
- [ ] Merge/replay/skip và lineage qua; schema tương thích legacy; Static Feature không còn âm thầm khác quy tắc mà chưa có version/đối soát.
- [ ] Có map/profile trước-sau của cả ca sửa được và ca còn null. Không hứa sửa hết 1.215 reach.

D8/DEM conditioning chỉ là một mô hình routing. Nó không cung cấp bathymetry, không xác định chắc hướng trong hồ/đập và không tự giải quyết khác niên đại nguồn. Nếu pilot không đủ tin cậy, giữ topology/length và null slope; đánh giá nguồn hydro-conditioned DEM phù hợp như một thay đổi nguồn riêng, không làm fallback âm thầm.

## Checkpoint triển khai —17/11/2026

Tasks1–6 code và kiểm thử hoàn tất: shared kernel, artifact checksums/cache,
matcher, DQ method-aware, nullable schema migration, native Spark worker, lineage
refs/diagnostics và publication guard. Static Feature consumer opt-in hoàn tất,
giữ legacy kết quả cũ kèm audit, kiểm matching signature/geometry hash/CRS và
flat policy tường minh. Source DEM packed scale/offset được xử lý, Raw archive
checksum giữ riêng raster checksum; cache signature không phụ thuộc scratch path.

Fullsuite1.125passed2skipped; independent review, Ruff và Spark+Iceberg smoke qua.
Pilot14reach/15node, haiRawtile và9bộtham số đã chạy trên host và image Python3.10
với cùng routing signature. **Task7 gate chưa đạt**: chưa có assignment toàn
component đủ ràng buộc; không nới threshold/budget để ép pass. Vì vậy Task8 phần
rollout/backfill chưa thực hiện, canonical method vẫn endpoint_pixel, chưa publish
River/Static Feature/Tc. Code mới là opt-in experimental và có chặn publish chưa
review, không đồng nghĩa đã khôi phục1.215reachâm.

Xem runbook `docs/runbooks/river_hydrologic_dem_pilot.md`, evidence
`dataset/qa/river_hydrology_pilot_20261117.json` và bản đồ cùng tên. Các việc
còn lại là review node không có candidate/khác topology trên thực địa hoặc
nguồn DEM phù hợp, chạy holdout thật và chỉ chốt production policy khi có evidence.
