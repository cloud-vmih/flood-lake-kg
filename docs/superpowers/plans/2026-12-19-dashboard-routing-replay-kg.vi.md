# FloodLakeKG · Kế hoạch triển khai sau góp ý 18/12

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Mục tiêu** — Từ bản đồ Sơn La, chọn một lưu vực, kiểm tra căn cứ gắn cờ, lần theo đường → điểm giao → sông và so sánh tuyến tại cùng một mốc.

**Kiến trúc** — Dùng lại Gold Replay, Assessment, Impact và graph đã công bố. Serving đo các hành trình sau khi chọn tuyến. Dashboard dùng cùng một tập dữ liệu cho mọi thành phần đang mô tả cùng mốc.

**Công nghệ** — Python, Shapely, FastAPI, Trino, Iceberg, Airflow, Spark, Neo4j, React, TypeScript, MapLibre, Playwright.

**Căn cứ** — [Kế hoạch sửa code 18/12](../../FloodLakeKG_Plan_sua_Code_18-12.md) và [các bảng cần cho báo cáo](../../FloodLakeKG_Plan_sua_Bao_cao_18-12.md). Rà soát trên nhánh `main`, HEAD `feba11f` cùng các thay đổi cục bộ ngày 19/12/2026. Bản đề xuất ban đầu dùng `ccd9aa6`. Bản hiện tại đã thêm luồng mô phỏng và kết quả tạm nên phải kiểm tra cả hai khi sửa.

## Thứ tự và phạm vi

| Ưu tiên | Gói việc | Khả thi | Công sức ước tính cho một người | Phụ thuộc |
|---|---|---|---|---|
| P0 · 1 | Sửa phép đo tuyến, cả bản tạm và bản công bố | Cao, đã tái hiện lỗi | 1–1,5 ngày | Làm ngay |
| P0 · 2 | Đồng bộ bản đồ, KPI, bảng và chi tiết Live | Cao, có dữ liệu theo lô | 1–2 ngày | Làm song song với 1 |
| P0 · 3 | Kiểm tra và tính bù 12 giờ Replay, xuất số liệu | Cao cho timeline, có điều kiện cho từng basin | 0,5–1 ngày + thời gian DAG | Kiểm tra ngay, dùng kết quả để nghiệm thu 1 và 2 |
| P1 · 4 | Danh sách cạnh bản đồ, biểu đồ, 12 nhãn giờ, hai góc nhìn, địa hình | Cao cho Replay, tùy lịch sử phiên bản ở Live | 1,5–2,5 ngày | 2, 3 |
| P1 · 5 | Mở liên kết KG từ đường đến sông | Cao với release đã kiểm tra | 1–1,5 ngày | Dùng release 03:00 sẵn có, tích hợp sau 2 |
| P2 · 6 | Chọn thời tiết dự báo đến +12 giờ, tách dự báo điểm | Cao cho giao diện, tùy cycle cho số giờ có dữ liệu | 0,5–1 ngày | 2 |
| Bàn giao · 7 | Đối soát và lưu bằng chứng Chương 3 | Cao khi có release phù hợp | 0,5–1 ngày | Chạy sau từng gói, chốt sau 1–6 |

Ước lượng trên tính cả viết kiểm thử, chưa tính thời gian chờ hạ tầng. Nếu cần rút ngắn, chốt 1–3 trước, sau đó ưu tiên phần 12 nhãn của 4 và một đường có liên kết thật của 5. Đề xuất chia hai người, người A làm 1 → 5, người B làm 2 → 4 → 6. Một người quản lý lượt chạy 3 và cả hai dùng cùng bộ ID khi nghiệm thu 7.

**Ràng buộc chung**

- Giữ các cửa sổ 1, 3, 6 giờ và phương pháp phân loại theo nguồn. So sánh tác động và định tuyến ở CURRENT 3 giờ. Tách kết quả Live thử nghiệm, mô phỏng, bản công bố và Replay. Không suy từ mức gắn cờ ra đường bị đóng hoặc lũ đã xảy ra.
- Dùng UTC khi truyền dữ liệu, UTC+7 khi trình bày. Khoảng thời gian loại trừ cận cuối. Mọi so sánh phải ghi rõ phiên bản và mẫu số. Giá trị chưa biết khác số 0.
- Ưu tiên dùng DAG và bảng hiện có. Chưa cần ingest lại toàn bộ, sửa ngưỡng hay thêm dịch vụ. Tạm gác việc duyệt tin lũ, màn hình riêng cho người dân và Gold dự phóng. Mỗi gói có kiểm thử và commit riêng, tránh gom file đang sửa của luồng tin lũ.

## 1. Đo lại các tuyến sau khi chọn hành trình

**Đã xác minh.** 12 test gốc của ba file ở mục 7 đều qua. Khi giữ riêng cạnh `east` và `end` trong ca đầu của `tests/unit/serving/test_route_exposure.py`, hai tuyến cùng dài 1.400 m. Cơ sở trả 0/0 m, đề xuất trả khoảng 500/100 m qua vùng gắn cờ/ưu tiên. Đây là dữ liệu tổng hợp. Chưa dùng hai số này cho tuyến thực địa.

**Tệp** — Trong `src/flashflood_data/serving/routing/`, sửa `release.py::compare_network`, `exposure.py`, rà `graph.py::Network.route` và `preview.py`. Cập nhật `web/dashboard/src/api/client.ts` và `features/routing/RoutingPanel.tsx` bên dưới `web/dashboard/src/`.

- [ ] Tách fixture ngắn nói trên, kiểm tra lỗi trước khi sửa bằng `pytest -q tests/unit/serving/test_route_exposure.py`. Với `result` trả từ `service.compare(request)`, thêm các điều kiện sau.

```python
base, main = result["baseline"], result["risk_aware"]
assert base["ordered_edge_refs"] == main["ordered_edge_refs"]
for route in (base, main):
    assert route["warning_distance_m"] == pytest.approx(500, abs=1)
    assert route["priority_review_distance_m"] == pytest.approx(100, abs=1)
```

- [ ] Giữ nguyên Dijkstra, `metric="distance"` và quy tắc loại đường đóng đã xác nhận cho tuyến cơ sở. Không truyền hàm đo vào bước tìm tuyến cơ sở vì `_paths` sẽ đổi thứ tự tối ưu. Giữ loại trừ hiện có của tuyến đề xuất và strict.
- [ ] Sau khi chọn xong, đo cả `baseline`, `risk_aware`, `alternative` và `detour` bằng cùng bộ polygon ghim theo thời điểm. Dùng các cung thật trước khi tuần tự hóa hoặc từng `ordered_edge_refs` theo `edge_id, direction, from, to`. Không dùng danh sách `edge_ids` đã khử trùng. Hợp nhất polygon trước khi đo phần giao để không cộng trùng.
- [ ] Tách tập dùng đo khỏi danh sách cạnh bị hạn chế. `_route_warnings` chỉ lấy một phần ngoại lệ, có thể bỏ qua cạnh cơ sở đi qua vùng chưa phủ hoặc có footprint. `_load_warning_basins` hiện có nhiều nhánh trả cùng `{}`. Khi thiếu snapshot, hình học, phạm vi hoặc bằng chứng phân loại, trả hai khoảng cách `null`, `exposure_status="UNKNOWN"` và `exposure_reason`. Chỉ cho 0 m khi đo được và không giao. UI hiện cả số 0 của tuyến cơ sở và “Chưa xác định” kèm lý do.
- [ ] Kiểm tra chiều ngược, ghim giữa cạnh, giao một phần, đi ra rồi quay lại, tuyến khác nhau, thiếu dữ liệu và strict. Bất biến khi đo được là `0 ≤ ưu tiên ≤ gắn cờ ≤ chiều dài`. So với trước sửa, giữ nguyên thứ tự cạnh và ETA với cùng đầu vào. Chạy cả `tests/unit/serving/test_preview_details.py` và `test_map_routing.py` cùng thư mục.

## 2. Đồng bộ Live và bản công bố

**Đã xác minh.** Trong `web/dashboard/src/App.tsx`, bản đồ có thể đọc `trialMap.mapped`, KPI đọc `geometry`, bảng đọc `layer`, bộ lọc bị ép `ALL` khi bật thử nghiệm. Trong `features/basins/mapData.ts`, lớp thử nghiệm sao chép thuộc tính cũ rồi thêm `trial_level`. Chỉ thay màu sẽ còn nguy cơ hiện nhầm tỷ số Gold.

- [ ] Tạo ca ở `web/dashboard/tests/live-weather.spec.ts` với hai basin có mức công bố và thử nghiệm đảo nhau. Kiểm tra KPI, hàng được lọc, chú giải, màu bản đồ và bảng chi tiết cùng đổi. Thử khi không có Gold, ngoài mùa, mô phỏng, worker gửi revision mới và phản hồi cũ đến trễ.
- [ ] Tạo `web/dashboard/src/features/basins/displayContext.ts` nhận chế độ, giờ, cửa sổ, phạm vi, phiên bản basin và dữ liệu của nguồn đang chọn. Trả một tập feature, nhóm hiển thị, số đếm, nguồn và mã phiên bản. Dùng chung trong `App.tsx`, `Overview.tsx`, `priority.ts`, `mapData.ts`, `BasinMap.tsx`, `LiveThresholdTrial.tsx`. Tách `OUT_OF_SEASON`, `NO_DATA` và `UNCLASSIFIED`. Không kế thừa tỷ số của Gold cho mức Live.
- [ ] Mở rộng `src/flashflood_data/serving/live/threshold_trial.py::threshold_map` nếu cần tỷ số, số đo và ngưỡng trên danh sách. Giữ `levels`, bổ sung dữ liệu gọn theo `basin_id` cho cùng revision trong một phản hồi. Kiểm thử bằng `tests/unit/serving/test_live_threshold_trial.py`. Không gửi 179 yêu cầu chi tiết.
- [ ] Khi đổi mốc, hủy yêu cầu cũ và kiểm tra khóa trước khi cập nhật. Bản công bố dùng `release_id, target_time, graph_version`. Thử nghiệm dùng `scope_id, basin_version, target_time, revision, threshold_version`. Mô phỏng phải khớp thêm `simulation_id` và bản tạm tương ứng. Khi không ghép được thì ghi mốc riêng hoặc khóa tác động và tuyến tương ứng. Kiểm tra bằng `published-data.spec.ts` và `simulation.spec.ts`.

## 3. Mở rộng Replay từ 4 lên 12 giờ

**Kết quả kiểm tra chỉ đọc ngày 19/12**

- Hai timeline `replay-7f3ce13f…` và `replay-a64f8583…` đều có bốn slot OK từ 01:00 đến 04:00 ngày 27/07/2025. Trong khoảng đề xuất có 15 dòng manifest hồi cứu CURRENT đã công bố, chỉ bao phủ 4 giờ khác nhau.
- API lớp basin 03:00 trả 179 basin ở cả hai bản. Có 78 ưu tiên, 17 theo dõi, 78 không gắn cờ đủ dữ liệu và 6 thiếu dữ liệu. Sáu dòng này là `NOT_FLAGGED + PARTIAL` trong dữ liệu gốc. Giữ quy tắc `MONITOR + PARTIAL` của `priority.ts` và kiểm thử hai trường hợp riêng.
- Trên snapshot Silver Weather `6051218801183076736`, phiên bản `basin-0a49319fd6108824`, 14 giờ kết thúc từ 10:00 đến 23:00 UTC ngày 26/07 đều có 179 basin có cả mưa và runoff. Với 165 giờ trước đó trong phạm vi kiểm tra, giờ thấp nhất có 152 basin có cả hai. Đã lọc nguồn Replay, ô thời gian 1 giờ, đơn vị mm, loại `interval_sum`, giá trị hữu hạn không âm, coverage ≥ 0,8, revision không âm và thời gian khả dụng. Đây là kiểm tra sự hiện diện, chưa phân giải mọi xung đột revision, chưa kiểm tra trạng thái khởi tạo từng đợt hay tính mưa dư.
- Đã chạy riêng `fill.prepare` trong scheduler với cấu hình dưới đây. Kết quả có 12 slot, 4 release dùng lại và 2 kế hoạch Assessment cho 179 basin. Theo giờ Việt Nam, còn 19–23 giờ ngày 26/07 và 00 giờ ngày 27/07 trong khoảng thứ nhất, 05–06 giờ trong khoảng thứ hai. Chưa chạy DAG hoặc công bố thêm slot.

**Tệp** — Dùng `airflow/dags/gold_flood_replay.py` và `src/flashflood_data/pipelines/gold_flood_replay/{models,airflow,fill,runtime}.py`. Cập nhật [runbook Replay](../../runbooks/historical-replay.md) khi đã nghiệm thu. Giữ ví dụ cũ để đối chiếu.

```json
{
  "flood_event_id": "6461f218d063ce397746dd0f182884036cdb2ef4199fd304132ba28101d4e327",
  "event_revision": 1,
  "timeline_start": "2025-07-26T12:00:00Z",
  "timeline_end": "2025-07-27T00:00:00Z",
  "warmup_start": "2025-07-19T12:00:00Z",
  "release_ids": ["risk-release-3fd72545aa47760ea4ba0acfd53a06bdb4e145486e82cb02898e1832b87b4f1f"],
  "fill_missing": true
}
```

- [ ] Kiểm thử `tests/unit/pipelines/gold_flood_replay/test_models.py` với `request = ReplayRequest.model_validate(conf)`. Kỳ vọng `len(request.targets) == 12`, giờ cuối 23:00 UTC. Kiểm tra lại snapshot còn giữ, release 03:00, CN, bộ ngưỡng, graph, Impact policy và nguồn mưa trước khi chạy. Nếu phiên bản đổi, chọn lại release cùng cấu hình, không trộn hai timeline. Nguồn mưa chỉ gồm GSMaP Standard và ERA5-Land, kể cả 168 giờ khởi tạo.
- [ ] Trigger một lần `gold_flood_replay` với JSON trên. Theo dõi các bước tính bù Assessment → Impact → ghép timeline → ghi slot → công bố. Không dùng DAG tự phát hiện sự kiện để yêu cầu khoảng 12 giờ tùy chọn. Nếu thiếu đầu vào, ghi nguyên nhân và giữ slot thiếu. Khi retry, kiểm tra các release đã có và không phát sinh bản sao cho cùng kết quả.
- [ ] Tạo `tools/replay_demo/export_replay_evidence.py` nhận `--replay-id`, `--basin-id`, `--out`. Đọc `GET /api/v1/replays/{id}/slots`, lấy từng release CURRENT rồi gọi `/api/v1/map/layers/basins` với `release_id,target_time,window_hours=3`. Dùng `/api/v1/impact/basins/4121025390` cho nguồn, ngưỡng và số đo. Nếu API slot thiếu lý do, tra `gold.flood_replay_slot` tại `slot_snapshot_id` của run. Đếm đủ hai tín hiệu khi cả hai tỷ số có giá trị, kể cả 0.
- [ ] Tạo `tests/unit/serving/test_replay_evidence.py` kiểm tra 12 giờ liên tục, slot trống, các ID không trùng, tổng nhóm bằng số basin của từng giờ có dữ liệu, mốc 03:00 trả `[78, 17, 78, 6]` và 173 basin có hai tỷ số. Chỉ chốt “12 giờ có kết quả” nếu đối soát từng giờ xác nhận.

## 4. Dashboard theo hai nhu cầu

**Tệp** — Các đường dẫn giao diện dưới đây tính từ `web/dashboard/src/`. Bắt đầu bằng ca Playwright ở `../tests/silver-replay-dashboard.spec.ts`, `basin-analysis.spec.ts` và `workspace.spec.ts`.

- [ ] Trong `features/replay/ReplayControls.tsx`, dùng `const step = slots.length <= 12 ? 1 : Math.ceil(slots.length / 7)` với `const slots = timeline.slots`. Đánh dấu 00:00 kèm ngày mới, cho cuộn khi hẹp. Kiểm tra phát, tạm dừng, tốc độ, đổi giờ và hủy kết quả tuyến đang tính ở `features/routing/useRouting.ts`.
- [ ] Đặt danh sách lọc cạnh bản đồ trong `features/basins/Overview.tsx`. Hiện địa danh, mã, nhóm, số đo/ngưỡng và thay đổi so với giờ trước. Ghi rõ thống kê toàn tỉnh hay vùng đang xem. Bấm dòng để chọn và zoom. `App.tsx` giữ mode, giờ, basin khi đổi giữa “Theo dõi địa bàn” và “Điều phối di chuyển”. Màn hình thứ hai ưu tiên ghim, cơ sở y tế, tuyến và lý do loại cạnh.
- [ ] Thêm `features/basins/PriorityTrend.tsx` dùng số đếm theo slot. Bấm điểm đổi giờ cho cả trang. Chỉ so sánh hai giờ liền kề cùng phạm vi, phiên bản basin, nguồn/phương pháp, cửa sổ và ngưỡng tương thích. Giữ khoảng trống cho giờ thiếu. Dùng lại số đếm từ gói 3 hoặc endpoint tóm tắt theo lô, tránh tải 12 bộ polygon. Với Live chỉ vẽ khi có lịch sử đúng phiên bản, tránh dùng lịch sử Gold thay cho Live thử nghiệm.
- [ ] Trong `features/basins/BasinMap.tsx`, tách nền DEM/hillshade khỏi lớp màu hoặc viền ưu tiên. Hiện tại `isRaster(metric)` đưa độ đậm phần tô về 0. Thêm lựa chọn “Địa hình + nguy cơ” trong `MapTools.tsx`, hai chú giải riêng cho mét và nhóm. Kiểm tra tooltip, thứ tự lớp, đổi giờ và bật tắt.
- [ ] Kiểm tra `styles.css`, `features/basins/mapLayers.css`, `ImpactExplorer.tsx`, `BasinPanel.tsx`, `Methods.tsx`. Thử chữ 15–16 px, ô màu 16–18 px, kèm chữ hoặc biểu tượng. Chụp 1366 × 768, toàn màn hình và A4. Không để chữ đè lên điều khiển hay gọi tuyến là an toàn tuyệt đối.

## 5. Khai thác liên kết KG đã có

Đã truy vấn Neo4j theo phiên bản của release 03:00 và tìm thấy chuỗi sau. Đây là ví dụ liên kết, không khẳng định điểm giao bị ngập hoặc thuộc tuyến Xốp Cộp – Phù Yên.

| Thành phần | Giá trị kiểm chứng |
|---|---|
| Lưu vực Chiềng Sơ | `4121025390` |
| Graph | `kg-c26491c2bcf1dae611f3b1b9079f1e46683c3dd213804ae2ca08c7ccd02ac37c` |
| Đường | `ed7b9dc1705a8651a591db54ba57bd2e7cf19f4053cdbe20d4c76c6d529b4cbb` |
| Điểm giao | `crossing-276d4a3ecd30a9f15854055a966a065880eb8aca6aaf8f2375d20aebe4160e19` |
| Đoạn sông | `hydrorivers_v10:41158444` |

- [ ] Dùng `src/flashflood_data/pipelines/knowledge_graph/projection.py` để đối chiếu chiều quan hệ. Viết `tests/unit/serving/test_impact_graph_links.py` cho cùng ID ở hai phiên bản, node không liên kết, kết quả bị giới hạn, Neo4j mất kết nối. Chưa cần đổi mô hình hoặc đồng bộ lại toàn graph.
- [ ] Trong `src/flashflood_data/serving/impact/explain.py`, thêm truy vấn một bước cho `(RoadEdgeNode)<-[:ON_ROAD]-(CrossingNode)` và `(CrossingNode)-[:CROSSES]->(RiverReachNode)`. Lấy graph từ release phía server, kiểm tra READY và phiên bản trên mọi node/cạnh. Giới hạn loại quan hệ, truyền tham số, đọc tối đa 81 kết quả để trả 80 cùng `truncated`. Giữ đường dẫn vào node mẫu ngay cả khi danh sách lân cận bị giới hạn. Quan hệ điểm tiếp cận có thể mở sau.
- [ ] Cập nhật `web/dashboard/src/api/client.ts`, `features/basins/ImpactExplorer.tsx` và `ImpactGraph.tsx`. Tách “Phóng to” và “Xem liên kết”, gộp theo ID, lọc loại, thu gọn mà vẫn giữ node được nhánh khác dùng. Hủy phản hồi cũ khi đổi release. Khi KG lỗi vẫn hiện thống kê Gold kèm nguồn.
- [ ] Tạo `web/dashboard/tests/impact-graph-links.spec.ts` kiểm tra mở hai lần không trùng, không có liên kết, đổi release khi đang tải, đối chiếu chuỗi mẫu và lưu ảnh trước/sau.

## 6. Dự báo gần

- [ ] Kiểm tra `src/flashflood_data/serving/live/grid.py`, `tests/unit/serving/test_live_basin_weather.py` và `web/dashboard/tests/live-weather.spec.ts` với lượt dự báo thiếu +7, có +12, hết hạn và đổi cycle. API có giới hạn 12 giờ, không đảm bảo luôn có 12 giá trị.
- [ ] Thay hai danh sách +1…+6 viết cố định trong `features/basins/LivePanel.tsx` và `MapTools.tsx` bằng lựa chọn dùng chung từ `liveWeather.ts`. Ghép theo `window_end`, hiện giờ phát hành nếu có, hiệu lực, nguồn, đơn vị, thiếu/hết hạn theo nguồn. Tách IFS mưa, GFS runoff và Tomorrow.io theo phút tại điểm. Ẩn hoặc giải thích PROJECTED trong `App.tsx` khi thiếu release. Không suy từ thời tiết +12 giờ ra tác động +12 giờ.

## 7. Nghiệm thu và bàn giao

Chạy từ gốc repo. Ba file đầu là nhóm kiểm tra ban đầu, sau đó chạy cả nhóm liên quan và trình duyệt.

```bash
export PYTHONPATH=src
.venv/bin/python -m pytest -q tests/unit/serving/test_route_exposure.py \
  tests/unit/pipelines/gold_flood_replay/test_models.py tests/unit/serving/test_replay_chart.py
.venv/bin/python -m pytest -q tests/unit/serving tests/unit/pipelines/gold_flood_replay
cd web/dashboard
npm run build
npm test
```

- [x] A · Lưu `slots.csv` gồm giờ VN, UTC, trạng thái, lý do, release, số basin đủ hai tỷ số và số đếm từng nhóm. Lưu chuỗi Chiềng Sơ trong `basin_signals.csv` gồm mưa, mưa dư, runoff, ngưỡng, nguồn, giờ và phiên bản. Đã đối chiếu mốc 00:00 trên dashboard.
- [x] B · Lưu `routes.csv` cho Xốp Cộp → Bệnh viện Đa khoa khu vực Phù Yên, 03:00 ngày 27/07/2025. Cùng profile, hai đầu và release. So sánh chiều dài, ETA, km gắn cờ, km ưu tiên và chênh lệch so với cơ sở cho từng tuyến. Lưu cả trường hợp bằng nhau, không có tuyến vòng hoặc strict không còn đường.
- [x] C · Chụp hai góc nhìn, lớp địa hình và KG trước/sau mở rộng.
- [ ] D · Lưu Live có nguồn, giờ, revision, tình huống dữ liệu muộn, trùng, thiếu, ngoài mùa, dự báo điểm hết hạn và nhãn mô phỏng. Đã lưu ảnh ngoài mùa và kiểm tra luồng revision, mốc thiếu và dự báo bằng fixture.
- [ ] Đặt kết quả theo thư mục riêng từng lần chạy, kèm `context.json` ghi commit, cấu hình, DAG run ID, scope, release, phiên bản ngưỡng, graph, snapshot, trình duyệt và lệnh chạy. Không ghi token hoặc mật khẩu. Chỉ cập nhật Chương 3 khi có kết quả thực nghiệm và tách rõ kết quả mô phỏng.

## Kết quả triển khai và xác minh

- Phép đo tuyến đi theo từng phần cạnh sau khi đã chọn hành trình. Ca trùng hành trình qua cùng 500 m vùng gắn cờ và 100 m vùng ưu tiên. Quy ước API trả `null` kèm lý do khi chưa thể đo. Ca Xốp Cộp – Phù Yên thật có bảng đối chiếu trong [runbook Replay](../../runbooks/historical-replay.md).
- KPI, chú giải, bộ lọc, bản đồ và chi tiết Live thử nghiệm dùng phản hồi cùng lượt từ `threshold-map`. Đã kiểm thử ca vắng release Gold và kiểm tra mốc +12 giờ bằng dữ liệu kiểm thử. Biểu đồ số đếm và biến động so với giờ trước lấy dữ liệu Replay từ release đã ghim. So sánh từng basin chỉ hiện khi đủ hai tín hiệu và cùng nguồn, phương pháp và phiên bản ngưỡng.
- Hiện 12 nhãn giờ, hỗ trợ đổi ngày lúc 00:00 và cuộn ngang. Khi chọn raster độ cao, có thể bật thêm nét viền nhóm ưu tiên. Các góc nhìn hiện có giữ lại giờ và lưu vực đã chọn.
- Đã mở hai bước `ON_ROAD` và `CROSSES` từ dashboard thật lúc 03:00. Bản xem 1366 × 768 và kết quả tuyến nằm trong `dataset/replay_evidence/2025-07-27-0300/`.
- Đã xuất và đối chiếu Replay 4 giờ. Mốc 03:00 có các nhóm `[78, 17, 78, 6]` và 173/179 lưu vực có đủ hai tín hiệu. Lượt Airflow mở rộng đã ghi thêm Assessment 8 giờ tại snapshot `2355319749517076947`. Các mốc mới 19:00–00:00 có 168/179 lưu vực đủ hai tín hiệu mỗi giờ, 05:00 và 06:00 có 173/179. Bảng `assessment_backfill.json` ghi số liệu Assessment riêng. Timeline Replay dùng được sau khi Impact và các bước công bố hoàn tất.
- Kiểm thử Python có 50 ca đạt, 1 ca bỏ qua. Bộ Playwright chạy tuần tự có 33 ca đạt và 1 ca tích hợp dữ liệu thật để riêng. Đã đối chiếu thêm API thật cho KG, tuyến và số đếm Replay.

### Công bố Replay 12 giờ

Lượt `replay_son_la_20250726_12h` đã lên `READY` với 12 slot và 0 slot thiếu release.
Sau sự cố MinIO, mình xác nhận Polaris đọc lại được `silver.road_access_point`,
rồi thử lại phần Impact và công bố trong cùng run. Bản Replay giữ 4 release cũ
và bổ sung đủ 8 release. Đối soát 12 release khác nhau, tổng bốn nhóm luôn bằng
179 basin mỗi giờ và 168–173 basin có đủ hai tín hiệu. Các kết quả nằm trong
`dataset/replay_evidence/2025-07-26-12h/`.
