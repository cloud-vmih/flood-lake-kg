# Live Simulation · Kế hoạch triển khai

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Trình diễn mưa → đánh giá → KG → tác động → định tuyến trong tháng 12, giữ nguyên Live và Historical Replay.

**Architecture:** Dùng chung hạ tầng và các hàm tính của Live. Tách đầu vào mô phỏng ở mức mưa theo lưu vực, lưu trạng thái nhanh trong Redis và chỉ công bố Gold ở mốc đã chọn. Hai DAG hiện có nhận thêm nhánh kích hoạt thủ công có kiểm tra phiên.

**Tech Stack:** Python, Kafka, Redis, SSE, Airflow, Iceberg trên MinIO, Trino, Neo4j, FastAPI, React, MapLibre, Playwright.

**Spec:** [Yêu cầu và ranh giới mô phỏng](../specs/2026-12-18-live-simulation.vi.md)

## Trạng thái triển khai ngày 18/12/2026

Đã có mã cho các bước 1–7. Xem [runbook hiện hành](../../runbooks/live_simulation.vi.md) để khởi động, kiểm tra và dọn phiên. Danh sách bên dưới lưu thiết kế ban đầu. Khi triển khai, Nginx chuyển API điều khiển đến `simulation-api` dùng image Airflow để đọc CN, Trino và Neo4j. Redis mô phỏng chạy riêng nhằm tránh làm đầy bộ nhớ Redis Live. Worker và dispatcher dùng chung image với grid worker. DAG Assessment mang tên `gold_live_assessment`.

Đã thử luồng mưa qua Kafka và Redis với CN và graph cục bộ. Kiểm thử ghi Gold dùng kho Iceberg tạm và đồ thị kiểm thử. Cần chạy một mốc có chọn tác động qua hai DAG trên stack đích và đối chiếu bản phát hành trước khi nghiệm thu đầy đủ.

## Global Constraints

- Mặc định `LIVE_SIMULATION_ENABLED=false`. Phiên mô phỏng dùng `run_mode=simulation`, bắt buộc `simulation_id`. Các mã phiên do máy chủ cấp. Cấm giả mạo chế độ bằng tham số URL.
- Không sửa bộ ngưỡng tháng 6–9, lịch định kỳ, logic ưu tiên nguồn hoặc khóa cũ của Live/Replay. Không tạo DAG mới. Dùng lại các dịch vụ hiện có. Tách hai tiến trình mô phỏng và điều phối Gold trong profile Compose riêng, dùng chung image grid worker. Không lắp thêm hệ quản trị dữ liệu.
- Tập 179 lưu vực được xác định bằng danh sách mã và phiên bản thực, không chỉ kiểm số lượng. Lưu UTC, trình bày UTC+7. Tách giờ mô phỏng, giờ nhận và giờ công bố.
- Tất cả kết quả mô phỏng mang nhãn **MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH**. Không cho luồng thực đọc dữ liệu thử, kể cả khi tra trực tiếp bằng ID.
- Các đoạn mã và lệnh dưới đây là đặc tả cho các bước sắp làm. Đường dẫn Python viết tương đối từ `src/flashflood_data/` trừ khi có tiền tố khác. Chạy lệnh ở gốc repo. Mỗi bước bàn giao riêng sau khi bài kiểm tra chuyển từ đỏ sang xanh. Không gộp thay đổi có sẵn ngoài phạm vi.

---

## 1. Chốt phạm vi và thứ tự

| Thứ tự | Bàn giao | Phụ thuộc |
|---|---|---|
| 1 | Hợp đồng phiên, ngưỡng mẫu, đồng hồ, kiểm tra kịch bản | Không |
| 2 | Kafka → hàm tính Live → Redis → SSE và bằng chứng KG | 1 |
| 3 | Điều khiển trên web, bản đồ đổi theo giờ kể cả khi tắt Airflow | 2 |
| 4 | Hợp đồng Iceberg, chặn đọc nhầm trong toàn bộ API và pipeline | 1, bắt buộc trước khi ghi Gold |
| 5 | Công bố Assessment theo mốc và lưu căn cứ | 2, 4 |
| 6 | KG, ba bảng Impact, release và tuyến theo phiên | 5 |
| 7 | Thử xuyên suốt, phục hồi, dọn phiên, kịch bản báo cáo | 3, 6 |

Bước 1–3 là mốc demo nhanh với dữ liệu mưa, kết quả phân loại và bằng chứng thượng nguồn. Bước 4–7 mới đủ để trình diễn tác động và định tuyến trên dữ liệu mô phỏng. Có thể chuẩn bị bước 4 trong khi làm bước 2–3, nhưng chỉ bật ghi Gold sau khi các kiểm tra cách ly đều đạt.

### Điểm tích hợp đã đối chiếu trong code

| Thành phần hiện tại | Quyết định |
|---|---|
| `tools/calibration/replay_live_trial.py` đã có ReplayCache và đồng hồ giả lập | Học cách dịch thời gian của TTL. Không dùng dữ liệu tháng 7 làm dữ liệu tháng 12. Giữ nguyên chức năng `threshold_demo=2025-07`. |
| `live/grid_services.py` nhận receipt chứa tham chiếu Raw, có consumer đưa sang DAG nguồn | Phát sự kiện mưa theo basin trên topic riêng. Bỏ qua nhánh archive cho sự kiện giả. |
| `live/threshold_worker.py` có `assess_scope`, `TrialWorker.process` kiểm mùa và độ mới | Gọi chung hàm tính sau khi chuẩn hóa đầu vào. Không bỏ điều kiện kiểm mùa ở Live. |
| `airflow/dags/gold_live_assessment.py` kiểm Redis mỗi 5 phút trong tháng 6–9, kiểm nguồn, tham chiếu và độ mới | Chỉ nhánh chạy tay của Simulation nhận tham chiếu đến mốc bất biến. Không đọc khóa latest để tính bù mốc cũ. |
| `pipelines/gold_impact/airflow.py` lọc sự kiện operational, có nhánh manual | Giữ các điều kiện lọc. Bộ điều phối phiên gọi nhánh manual theo đúng bộ ID. Không phát kết quả mô phỏng lên kênh thông báo công bố thật. |
| `serving/impact/repository.py` có `at_hour` ưu tiên operational rồi lấy phiên khác | Bổ sung điều kiện loại simulation trước ORDER BY. Kiểm tra cả get theo ID và truy vấn Replay. |
| `kg_graph_sync` kiểm phiên bản mỗi 15 phút | Giữ nguyên. Ghim graph READY tương thích khi mở phiên, không chạy lại theo từng giờ mưa. |

## 2. Luồng và nơi lưu

```mermaid
flowchart TD
  UI[Điều khiển trên dashboard] --> API[API phiên có xác thực]
  API --> K[Kafka topic mô phỏng]
  COPY[Bản sao mưa PDIR theo basin] --> K
  K --> W[Worker dùng assess_scope và SCS–CN]
  G[(Neo4j READY)] -->|FLOWS_TO| W
  S[(Silver đã audit)] -->|CN II và danh sách lưu vực| W
  W --> R[(Redis theo simulation_id và mốc)]
  R -->|SSE| UI
  R -->|Hàng đợi các mốc đã chọn| Q[Điều phối bất đồng bộ]
  Q --> A[gold_live_assessment]
  A -->|Bộ 179 lưu vực đã audit| I[gold_impact_and_publish]
  G --> I
  I --> P[Ba bảng Gold và manifest PUBLISHED]
  P --> V[API tác động và tìm tuyến]
  V --> UI
```

| Nơi lưu | Nội dung và vòng đời đề xuất |
|---|---|
| Kafka | Topic `floodlake.simulation.rain.v1`, key theo phiên, nhóm đọc riêng. Thời gian lưu đề xuất 24 giờ, chỉ là phương tiện vận chuyển. |
| Redis | Tiền tố `floodlake:sim:v1:{simulation_id}:` cho cấu hình, mưa, trạng thái, mốc, revision, hàng đợi và thông báo. Hết hạn sau 24 giờ thực kể từ lần hoạt động cuối. Mốc đang xử lý được gia hạn tới khi có kết quả hoặc lỗi được ghi nhận. |
| Raw, Bronze, Silver | Không thêm bản ghi mô phỏng. Nếu dùng mưa thực, luồng nguồn vận hành vẫn lưu theo chính sách bình thường. |
| `gold.basin_flood_assessment` | Dùng lại `run_mode`, thêm `simulation_id` tùy chọn. Mỗi mốc được yêu cầu lưu có một bộ CURRENT 3 giờ toàn vùng theo revision. Lưu các tín hiệu 1/3/6 giờ, phiên bản giả định và căn cứ trong `source_refs`. Các khóa tham chiếu ngưỡng đã hiệu chỉnh để null. |
| `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility` | Tái sử dụng schema và khóa hiện có. `release_id` chứa dấu vân tay của phiên và revision. Tra chế độ và phiên qua manifest. Không nhân bản simulation_id trên mọi chiều đường. |
| `meta.risk_release_manifest` | Thêm `simulation_id` tùy chọn. Ghim mã đánh giá, phiên bản graph, snapshot bảng và thời điểm hiệu lực. Chỉ cho đọc sau PUBLISHED. |
| `meta.pipeline_runs`, audit và lineage | Gắn mã phiên, mã mốc, nguồn, phiên bản cấu hình, thời gian, checksum và URI tệp kịch bản trong vùng artifact mô phỏng của Gold. Giữ bản kịch bản cùng kết quả đã lưu để không phụ thuộc Redis. Không tạo nguồn khí tượng giả. |
| Neo4j | Đọc graph READY. Không ghi cờ mưa lên node, không tạo graph cho từng phiên. |

**Hai nhịp cập nhật.** Mỗi giờ mô phỏng có thể phát sau 10 giây thực. Web nhận kết quả tạm qua SSE. Chỉ mốc được đánh dấu trước hoặc chọn bằng nút “Tính tác động” mới vào hàng đợi Gold. Mặc định chọn một mốc cao điểm. Chạy từng mốc theo thứ tự, không mở đồng thời nhiều lượt Impact. Giữ danh sách chờ và trạng thái thất bại. Chưa có release đúng mốc thì không cho xem tuyến hoặc tác động của mốc khác như thể chúng đã cập nhật.

## 3. Các bước triển khai

### Bước 1. Kịch bản có thể lặp lại và tham số thử

**Tệp mới** gồm `config/pipelines/gold/live_demo_thresholds.json`, `live/simulation.py` và `tests/unit/live/test_simulation.py`. Dùng lại `live/threshold_policy.py`.

**Giao diện**. `SimulationSpec` nhận giờ đầu tròn giờ, nguồn `synthetic` hoặc `pdir_copy`, danh sách mưa bằng mm trong từng giờ, tốc độ, các mốc cần lưu. `prepare_session(spec, pins) -> dict` trả phiên đã khóa cấu hình, danh sách lưu vực, CN snapshot, graph version và checksum. ID do server sinh. Lệnh tạo có khóa yêu cầu để nhấp hai lần vẫn trả cùng phiên.

- [ ] Viết kiểm thử tham số và tính đúng của một kịch bản có đủ CN. Chạy `.venv/bin/python -m pytest tests/unit/live/test_simulation.py -q` trước khi cài đặt. Trạng thái đầu tiên là chưa có `SimulationSpec`.
- [ ] Khai báo cấu hình thử độc lập. Các con số dưới đây chỉ dùng để quan sát chuyển trạng thái, không gọi là P95/P99.

```json
{
  "version": "demo-dec-v1",
  "status": "assumed",
  "rain_1h_mm": 0.5,
  "rain_3h_mm": 1.0,
  "rain_6h_mm": 2.0,
  "excess_3h_mm": 0.1,
  "dry_gap_hours": 5,
  "warmup_hours": 48,
  "initial_abstraction_ratio": 0.2
}
```

- [ ] Kiểm ngưỡng hữu hạn và dương, mưa hữu hạn và không âm, giờ UTC liên tiếp, không trùng basin, tối đa 24 mốc phát mỗi phiên thử. Từ chối mã ngoài danh sách đã ghim. Dùng CN II, không điền CN mặc định khi thiếu.
- [ ] Với synthetic, người dùng xác nhận rõ nền giả định khô 48 giờ và 0 mm tại những lưu vực không được chọn. Với pdir_copy, chỉ đọc các cửa sổ đã có đủ điều kiện, giữ null và giờ nguồn khi thiếu. Cấm tự động dùng nền khô để bù quan trắc.
- [ ] Khóa bộ tham số lúc tạo. Cùng basin và giờ ở hai phiên phải sinh hai định danh khác nhau. Chạy lại bài kiểm tra, nghiệm thu khi các ca sai bị từ chối và cấu hình hợp lệ tạo được phiên.

```python
def test_assumed_rain_is_one_vote():
    from flashflood_data.live.threshold_policy import rainfall_excess_decision
    rain = {"1": True, "3": True, "6": True}
    assert rainfall_excess_decision(rain, False)["priority_level"] == "MONITOR"
    assert rainfall_excess_decision(rain, True)["priority_level"] == "PRIORITY_REVIEW"
    assert rainfall_excess_decision(dict.fromkeys(rain, False), None)["priority_level"] is None
```

### Bước 2. Phát dữ liệu và tính nhanh bằng worker Live

**Tệp**. Thêm `live/simulation_worker.py`, sửa `live/grid_services.py`, `live/grid_cache.py`, `live/threshold_worker.py`, `compose.yaml` và `.env.example`. Kiểm tra script tạo topic đang dùng trong `kafka-topic-init`. Đặt kiểm thử ở `tests/unit/live/test_simulation_worker.py`.

**Giao diện**. `process_frame(session, event, redis) -> dict` trả `simulation_id, frame_id, target_time, revision, graph_version, basins, status`. Mỗi thông báo mang trọn một mốc dưới dạng thay đổi so với nền đã khai báo, tránh gom dở dang các basin. Giờ ví dụ 01 UTC tương ứng 08 giờ Việt Nam.

```json
{
  "schema_version": 1,
  "simulation_id": "sim-20261218-a",
  "event_id": "sim-20261218-a-01-v1",
  "sequence": 1,
  "input_revision": 1,
  "target_time": "2026-12-18T01:00:00Z",
  "mode": "synthetic",
  "rainfall_mm": {"4121025390": 5.0},
  "request_impact": false
}
```

- [ ] Viết ca phát trùng, thiếu giờ, tới muộn, sửa mưa và mất Neo4j. Chạy `.venv/bin/python -m pytest tests/unit/live/test_simulation_worker.py tests/unit/live/test_threshold_worker.py -q`.
- [ ] Thêm lệnh `simulate` trong image grid worker. Tạo topic riêng khi bật profile mô phỏng. API ghi lệnh vào Redis Stream theo phiên, tiến trình này phát đúng nhịp và tiêu thụ topic thử qua nhóm riêng. Giữ nguyên bộ thu thực và consumer archive. Không gửi bản mưa cấp basin vào hàm đọc receipt Raw.
- [ ] Dùng lại đọc CN và quan hệ thượng nguồn từ TrialWorker với tham số graph_version đã ghim. Tạo adapter mưa theo đúng cấu trúc đầu vào của `assess_scope`. Không gọi `TrialWorker.process` bằng cách sửa ngày máy hay tắt kiểm tra tháng. Kiểm tra mã và phiên bản lưu vực trước khi tính.

```python
results = assess_scope(reference, target, rain_by_basin, curve_numbers, links)
if set(results) != set(reference["thresholds"]):
    raise ValueError("scope mismatch")
```

- [ ] Duy trì đồng hồ mô phỏng riêng. Tính TTL theo đồng hồ thật. Dùng Redis transaction hoặc Lua để ghi revision cùng trạng thái, khóa chống trùng và yêu cầu lưu mốc trước khi xác nhận offset Kafka. Nếu worker chết giữa chừng, xử lý lại không tạo thêm frame hay yêu cầu Gold.
- [ ] Cùng ID và nội dung thì bỏ qua. Cùng ID khác nội dung thì ghi lỗi. Gặp bản sửa có số revision cao hơn, tính lại từ giờ đổi đến mốc đang xem trong phiên, gồm cả mưa dư tích lũy và bằng chứng thượng nguồn. Chỉ phát revision mới khi kết quả hoặc căn cứ đổi. Không để sự kiện cũ kéo lùi mốc mới nhất.
- [ ] Chạy lại nhóm kiểm thử. Kiểm tra hai phiên cùng giờ không dùng chung khóa và không phát sự kiện vào topic lưu trữ thật.

```python
def test_simulation_keys():
    from flashflood_data.live.simulation_worker import frame_key
    assert frame_key("sim-a", 1) == "floodlake:sim:v1:{sim-a}:frame:1"
    assert frame_key("sim-a", 1) != frame_key("sim-b", 1)
```

### Bước 3. Điều khiển và bản đồ mô phỏng

**Tệp**. Thêm `serving/live/simulation_api.py`, sửa `serving/live/api.py`, `serving/live/notifications.py`, `infra/docker/dashboard/default.conf`, `web/dashboard/src/App.tsx`, `web/dashboard/src/api/client.ts`. Thêm `web/dashboard/src/features/basins/SimulationPanel.tsx`, `tests/unit/serving/test_simulation_api.py`, `web/dashboard/tests/simulation.spec.ts`.

**Giao diện đề xuất** dưới `/api/v1/simulations`. POST tạo phiên trả HTTP 201. POST `/{id}/commands` nhận start, pause, step, resume, stop hoặc request_impact. GET `/{id}/frames/{sequence}` trả trạng thái, GET `/{id}/events` phát SSE riêng. Đăng ký router điều khiển tại live-api và chuyển tiếp qua Nginx, tắt đệm SSE. Endpoint không có cấu hình trả 404. Mọi thao tác ghi cần Bearer token, dùng cùng cách so sánh token trong `serving/live/session_api.py`, tách biến `LIVE_SIMULATION_OPERATOR_TOKEN`. Không để token vào URL, log, Kafka hoặc bundle web.

- [ ] Viết ca thiếu quyền trả 403, cờ tắt, lệnh lặp, đổi session khi có phản hồi cũ và SSE reconnect. Chạy `.venv/bin/python -m pytest tests/unit/serving/test_simulation_api.py -q`.
- [ ] Thêm nút “Mô phỏng” khi máy chủ cho phép. Chọn nhiều basin trên bản đồ, đặt mưa từng giờ, mốc tính Impact và tốc độ hoặc dùng mẫu. Xem trước ngưỡng, CN, ngưỡng tổn thất và mốc có khả năng chuyển trạng thái trước khi bấm chạy.
- [ ] Tách state mô phỏng khỏi bộ chọn live/replay. Mỗi thông báo có khóa phiên, frame và revision. Khi reconnect, đọc lại mốc hiện tại rồi tiếp tục nhận SSE. Khi thoát, đóng SSE, xóa lớp tạm, hủy truy vấn cũ. Hiển thị trạng thái “Đang tính tác động” tách khỏi màu lưu vực.
- [ ] Kiểm tra với `cd web/dashboard && npm run build && npm test -- simulation.spec.ts`. Trước bước 6, khóa thao tác tính tác động nếu chưa bật khả năng ghi Gold.

```typescript
import { test, expect } from "@playwright/test";

test("không trộn bản đồ thử với Live", async ({ page }) => {
  await page.goto("/?mode=simulation");
  await expect(page.getByText("MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH")).toBeVisible();
  await page.getByRole("button", { name: "Trực tiếp", exact: true }).click();
  await expect(page.getByText("MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH")).toHaveCount(0);
});
```

### Bước 4. Cách ly phiên trước khi ghi vào Iceberg

**Tệp**. Sửa `pipelines/gold_impact/models.py`, `shared/gold_assessment_tables.py`, `shared/gold_impact_tables.py`, `storage/iceberg_tables.py`, `serving/impact/repository.py`, `serving/impact/api.py`, `serving/routing/release.py`. Kiểm tra thêm `pipelines/gold_flood_replay/runtime.py`, `serving/replay/api.py` và `docs/schema_contract/data.md`. Thêm `tests/contract/storage/test_simulation_schema.py` và `tests/unit/serving/test_simulation_isolation.py`.

**Giao diện**. `ReleaseRepository.get_simulation(simulation_id, release_id) -> Release` chỉ nhận phiên có đúng hai mã. `get`, `latest`, `at_hour`, `replay_releases` hiện hữu không được trả Simulation. Tương tự với các truy vấn chọn Assessment, thông tin lưu vực, đồ thị giải thích và dịch vụ định tuyến khi nhận ID trực tiếp.

- [ ] Viết bộ kiểm tra có ba chế độ cùng scope và giờ, hai phiên thử khác mã và một giờ chỉ có Simulation. Truy vấn Live tại giờ chỉ có Simulation phải trả trống. Dùng hai truy vấn logic dưới đây để lập fixture và kiểm tra khóa.

```sql
SELECT release_id FROM meta.risk_release_manifest
WHERE status = 'PUBLISHED' AND run_mode IN ('operational', 'retrospective')
  AND simulation_id IS NULL;

SELECT simulation_id, assessment_set_id, count(*) AS rows_in_set,
       count(DISTINCT basin_id) AS basins
FROM gold.basin_flood_assessment
WHERE run_mode = 'simulation'
GROUP BY simulation_id, assessment_set_id
HAVING count(*) <> 179 OR count(DISTINCT basin_id) <> 179;
```

- [ ] Thêm `simulation_id string ?` vào cuối hai schema ở mục 2, giữ ID cột cũ, dùng schema evolution có retry khi xung đột. Chạy hai lần trên catalog thử. Hàng hiện có đọc ra null, không nạp lại dữ liệu. Khi chưa có cột, luồng cũ vẫn dùng danh sách run_mode cho phép. Không bật ghi thử cho đến khi tất cả tiến trình đọc đã cập nhật.
- [ ] Đặt hàm check_mode trong `pipelines/gold_impact/models.py`. Bổ sung quy tắc bắt buộc mã phiên đúng chế độ. Giữ `AssessmentRequest` của DAG nghiệp vụ giới hạn hai chế độ hiện tại. Dùng model yêu cầu mô phỏng riêng. Mở rộng model lưu và đọc nội bộ khi có nhánh được cấp quyền.

```python
def check_mode(run_mode: str, simulation_id: str | None) -> None:
    if run_mode not in {"operational", "retrospective", "simulation"}:
        raise ValueError("unknown mode")
    if run_mode == "simulation":
        if not simulation_id or not simulation_id.strip():
            raise ValueError("simulation_id required")
    elif simulation_id is not None:
        raise ValueError("unexpected simulation_id")
```

- [ ] Lọc theo chế độ và phiên trước khi sắp xếp hoặc chọn release. SQL đầu tiên là rào chắn dùng chung, sau đó thu hẹp theo yêu cầu. Truy vấn tác động luôn lấy tập release đã kiểm tra từ manifest. Không chạy truy vấn tổng hợp toàn bảng Impact mà thiếu điều kiện phiên. Từ chối ID chéo phiên, kể cả khi truyền thẳng vào URL.
- [ ] Chạy `.venv/bin/python -m pytest tests/contract/storage/test_simulation_schema.py tests/contract/storage/test_gold_impact_schema.py tests/unit/serving/test_simulation_isolation.py tests/unit/serving/test_dashboard_release.py -q`. Truy vấn thứ hai phải trả 0 dòng sau khi có kết quả ở bước 5. So sánh danh sách mã thực với phiên bản basin đã ghim để bắt trường hợp 179 mã khác tập.

### Bước 5. Ghi Assessment ở mốc được chọn

**Tệp**. Sửa `airflow/dags/gold_live_assessment.py`, `pipelines/gold_basin_flood_assessment/models.py`, `pipelines/gold_basin_flood_assessment/publish.py`. Thêm `pipelines/gold_basin_flood_assessment/simulation.py`, `live/simulation_dispatch.py` và `tests/unit/pipelines/gold_basin_flood_assessment/test_simulation.py`. Tái dùng mã tính ở `live/threshold_worker.py`, tham khảo các bước xác minh trong `pipelines/gold_basin_flood_assessment/live_pdir.py`.

**Giao diện**. `plan_simulation(frame, session) -> tuple[dict, list[dict]]` trả plan và các hàng cho AssessmentPublisher. `simulation_dispatch` chạy tách khỏi vòng xử lý Kafka, tái dùng Airflow REST client từ `live/grid_services.py`. Dùng cùng image với worker, thêm lệnh `dispatch-simulation` trong Compose profile mô phỏng. Gửi cấu hình định danh sau, không gửi mảng toàn tỉnh qua XCom.

```json
{
  "run_mode": "simulation",
  "simulation_id": "sim-20261218-a",
  "sequence": 3,
  "frame_revision": 1
}
```

- [ ] Viết test cho tháng 12, ngưỡng giả định, frame bị thay đổi, mất một basin, thiếu graph, hai phiên cùng giờ và retry sau khi đã ghi Assessment. Chạy `.venv/bin/python -m pytest tests/unit/pipelines/gold_basin_flood_assessment -q`.
- [ ] Mỗi cặp sequence và frame_revision trỏ tới đúng một frame bất biến. Tăng frame_revision cả khi giờ hiện tại giữ nguyên nhưng bản tin trước đó sửa kết quả. Khóa dispatch không chỉ dựa trên input_revision của riêng giờ cuối.
- [ ] Tạo nhánh task manual riêng, không có outlet `flood_assessment_published`. Chỉ vào nhánh này khi cờ bật, loại run là manual và phiên đã được tạo, chọn mốc và ghi yêu cầu tương ứng. Các lần chạy theo lịch phải đi vào logic Live hiện tại kể cả khi cờ demo bật. Nhánh bỏ qua không được tạo asset event.
- [ ] Lưu bản bất biến gồm kịch bản, dữ liệu mưa dùng để tính, giờ mô phỏng, revision, bộ giả định, CN snapshot, danh sách basin và graph_version vào vùng artifact Gold theo phiên và checksum. Không nhận URI tùy ý từ web. Đọc lại và kiểm checksum trước khi tính. Nếu mốc chưa được lưu và hết TTL thì báo hết hạn, không lấy mốc mới nhất thay thế.
- [ ] Tính lại từ mưa và CN đã ghim bằng `assess_scope`. So khớp kết quả Redis. Đặt `policy_id=live-simulation-v1`, `calibration_status=experimental`, trạng thái tham chiếu `assumed` trong source_refs. Không cấp ID trỏ tới ngưỡng thật. Nếu thiếu tín hiệu, dùng PARTIAL hoặc NO_DATA theo logic Live. Không đánh lỗi vì runoff rỗng trong phương pháp hai tín hiệu mưa và mưa dư.
- [ ] Tách phần đóng gói dùng chung trong `prepare_sets` để hỗ trợ yêu cầu simulation. Trong nhánh này đưa mã phiên vào context, khóa lịch sử, tìm bản trước và liên kết supersedes. Tính mã theo nội dung chuẩn hóa, bỏ thời gian retry ra khỏi định danh. Không đổi cách sinh ID của hai chế độ cũ.

```python
from flashflood_data.pipelines.gold_basin_flood_assessment.models import digest

def simulation_set_id(session, frame):
    return "assessment-set-" + digest([
        "simulation", session["simulation_id"], session["configuration_id"],
        session["basin_version"], session["cn_snapshot"], session["graph_version"],
        frame["target_time"], frame["revision"], "CURRENT", 3,
    ])
```

- [ ] Dùng `gold_writer` để ghi và audit. Sau khi xác nhận durable receipt thành công, dispatcher tra đúng assessment_set_id rồi gọi DAG Impact một lần. Khóa dispatch theo phiên, giờ, revision và phase. Sau restart đối soát trạng thái run trước khi gửi lại. Nếu gặp HTTP 409, tra run hiện có. Thử lỗi sau commit nhưng trước khi báo cho dispatcher, chạy lại vẫn chỉ một bộ 179 dòng.

### Bước 6. Phân tích tác động và so sánh tuyến

**Tệp**. Sửa các file `airflow.py`, `models.py`, `inputs.py`, `assessment.py`, `runtime.py`, `publish.py` trong `pipelines/gold_impact/`. Kiểm tra `checkpoints.py`, `road_policy.py`, `accessibility.py`. Sửa `serving/impact/explain.py`, `serving/routing/api.py`, `serving/routing/dashboard.py`, `serving/routing/release.py`, `web/dashboard/src/features/routing/useRouting.ts` và `web/dashboard/src/App.tsx`. Thêm `tests/integration/pipelines/test_simulation_release.py`.

**Giao diện**. Dispatcher truyền `run_mode, simulation_id, assessment_set_id, graph_version, target_time, as_of_time` từ bước 5 sang nhánh manual của `gold_impact_and_publish`. Giờ mô phỏng là giờ phân tích. Mốc chốt dữ liệu hạ tầng và bằng chứng đường là mốc thực đã ghim khi mở phiên. Lưu rõ hai thời gian. Cấm lấy báo cáo đóng đường có sẵn sau mốc chốt hay coi năm của kịch bản là năm khảo sát hạ tầng.

- [ ] Kiểm tra chính sách mới chỉ được chấp nhận trong phiên Simulation. Adapter `current_assessment` hiện giới hạn policy đã biết. Chỉ cho phép `live-simulation-v1` khi manifest nội bộ và căn cứ trên hàng cùng phiên. Giữ quy tắc xét dữ liệu thiếu, quyền đi và đường bị đóng như Live.

```python
def test_simulation_releases_are_scoped():
    from flashflood_data.pipelines.gold_impact.models import check_mode
    import pytest
    check_mode("simulation", "sim-a")
    with pytest.raises(ValueError):
        check_mode("simulation", None)
    with pytest.raises(ValueError):
        check_mode("operational", "sim-a")
```

- [ ] Từ chối lập kế hoạch nếu thiếu ID, sai graph, khác tập basin, bộ đánh giá chưa audit hoặc sai phiên. Ghim cùng graph READY ở bước 2. Gọi lại `related_entities`, `downstream_entities` và `road_context`. Kiểm tra cả các basin liên quan tới đường vòng. Ví dụ A → B → C, khi chỉ A ở mức ưu tiên thì mở thêm B chứ không tự đưa C vào diện hạ lưu.
- [ ] Đưa simulation_id và revision vào fact_digest, phân nhóm generation, cache kết quả, đường dẫn staging và idempotency. Tái dùng cache quan hệ tĩnh theo graph, đường, snapshot và checksum danh sách cạnh khi trùng khớp. Không dùng chung cache trạng thái cảnh báo. Kiểm tra từng chiều đường với bằng chứng coverage, không suy diễn cạnh vắng mặt là an toàn.
- [ ] Dùng các hàm compute → commit → audit → publish hiện có. Tách task công bố mô phỏng khỏi outlet `impact_release_published`. Chỉ báo `simulation.release_ready` tới SSE của phiên khi manifest PUBLISHED đã có đủ ba snapshot và coverage. Một lần ghi dở không thay đổi release đang xem.
- [ ] Web truyền cả mã phiên, release và mốc tới API. Xác nhận bộ ID trước khi vẽ tác động, KG và tuyến. Khi đổi mốc, hủy phản hồi cũ. Khi có revision mới, đánh dấu kết quả trước đã cũ. Dùng lại ghim A/B, tuyến cơ sở, tuyến giảm phơi nhiễm và tuyến vòng. Không tự động lấy phiên vận hành khi thiếu release thử.
- [ ] Chạy `.venv/bin/python -m pytest tests/unit/pipelines/gold_impact tests/integration/pipelines/test_simulation_release.py tests/unit/serving/test_map_routing.py tests/contract/infra/test_gold_impact_dag.py -q` trên catalog kiểm thử. Kiểm tra cùng một giờ, hai phiên cho release khác nhau, cùng phiên retry cho một release. Dừng truy vấn khi graph không khớp.

### Bước 7. Nghiệm thu, vận hành và dọn phiên

**Tệp**. Thêm `tools/calibration/verify_live_simulation.py`, `tools/calibration/cleanup_live_simulation.py`, `docs/runbooks/live_simulation.vi.md`, `tests/integration/pipelines/test_live_simulation_e2e.py`. Cập nhật `README.md` và `docs/runbooks/live_grid_weather.md` khi tính năng đã chạy được.

- [ ] Chuẩn bị fixture có A → B và đường giao cả hai, chọn A có CN II khoảng 75, kiểm tra dữ liệu địa danh trước khi chọn tuyến thật. Dùng chuỗi sau cho thử nghiệm tổng hợp, nền khô đã khai báo rõ.

| Giờ Việt Nam | Mưa A trong giờ | Mưa B trong giờ | Quan sát cần kiểm tra |
|---|---:|---:|---|
| 08 giờ | 0 mm | 0 mm | Đủ dữ liệu, không gắn cờ |
| 09 giờ | 5 mm | 0 mm | A theo dõi, B có bằng chứng thượng nguồn khi liên kết tồn tại |
| 10 giờ | 30 mm | 0 mm | A ưu tiên rà soát với CN II = 75. Chọn mốc này tính tác động |
| 11 giờ | 0 mm | 35 mm | Xem lại cửa sổ trượt tại A, B tự tính mức theo CN của mình |
| 12–17 giờ | 0 mm mỗi giờ | 0 mm mỗi giờ | Theo dõi đến khi lượng mưa ra khỏi cửa sổ 6 giờ và các tín hiệu giảm |

- [ ] Thử thêm mưa thực tháng 12, không ép phải xuất hiện lưu vực cảnh báo. Tắt kết nối nguồn trong kịch bản tổng hợp để chứng minh không phụ thuộc mưa mới. Mất Neo4j thì báo thiếu bằng chứng và chặn công bố tác động khi không xác minh được graph. Khi dịch vụ phục hồi phải dùng đúng phiên bản đã ghim.
- [ ] Ghi giờ phát Kafka, worker nhận, Redis ghi xong, web vẽ xong, Assessment audit và Impact PUBLISHED. Mục tiêu thử là dữ liệu tạm lên bản đồ dưới 60 giây thực. Báo riêng trung vị và P95 của các lượt thử, số mẫu và cấu hình. Đo lượt KG đầu và lượt dùng cache. Không cam kết tính đủ Gold trước mỗi lần tua 10 giây.
- [ ] Chạy hai phiên cùng giờ, gửi trùng, gửi lệch thứ tự, dừng và khởi động lại worker, lỗi sau commit, tắt Airflow rồi khôi phục. Kiểm tra trạng thái tạm không mất khi chờ Gold trong TTL. Trước và sau thử, đối chiếu các mã release thật và tải theo giờ, nhóm ghi Raw/Bronze/Silver, graph version, sự kiện Tomorrow.io. Phân biệt thay đổi do nguồn thật chạy song song bằng mã phiên và nguồn gốc.
- [ ] Lưu sẵn một release mô phỏng cho điểm cao nhất. Nếu hệ thống xử lý chậm, chuyển thủ công sang phiên đã lưu để xem tác động và định tuyến, giữ rõ nhãn và thời điểm. Không đổi tên kết quả có sẵn thành phiên mới.
- [ ] Đóng phiên chỉ dừng phát, hủy các mốc chưa gửi nếu người dùng chọn hủy, giữ kết quả đã công bố. Dọn phiên là thao tác riêng. Công cụ mặc định chỉ thống kê. Cần định danh đầy đủ và cờ xác nhận khi xóa. Chặn dọn khi còn task ghi. Kiểm tra cả bộ đã audit chưa có release, tệp trung gian và tham chiếu chéo. Đánh dấu phiên ngừng phục vụ trước khi xóa các hàng theo đúng release_id và assessment_set_id đã kiểm tra. Giữ lịch sử audit dọn dẹp, không xóa snapshot chung hay dùng FLUSHDB. Đọc lại Live/Replay sau khi dọn. Không kỳ vọng dung lượng vật lý giảm ngay khi Iceberg còn snapshot.
- [ ] Chạy kiểm thử tích hợp và kiểm tra giao diện. Cập nhật runbook bằng số đo thật kèm hướng dẫn bật, tắt, truy vết, xử lý bản tin trễ và quay lại chế độ vận hành.

```bash
.venv/bin/python -m pytest tests/integration/pipelines/test_live_simulation_e2e.py -q
(cd web/dashboard && npm run build && npm test -- simulation.spec.ts live-weather.spec.ts release.spec.ts)
docker compose --profile '*' config --quiet
```

### Kiểm tra chạy lại bằng dữ liệu đầu ra

Lưu số dòng theo khóa và checksum trước khi phát lại cùng sự kiện. Đối chiếu kết quả theo từng bảng ở cùng snapshot tương ứng. Ví dụ cho bảng tác động lưu vực, truyền tham số mã phiên qua Trino client.

```sql
SELECT b.release_id, b.target_time, b.basin_version, b.basin_id, count(*) AS copies
FROM gold.basin_impact b
JOIN meta.risk_release_manifest m ON b.release_id = m.release_id
WHERE m.run_mode = 'simulation' AND m.simulation_id = ?
GROUP BY b.release_id, b.target_time, b.basin_version, b.basin_id
HAVING count(*) > 1;
```

Kết quả kỳ vọng là 0 dòng. Kiểm tra thêm số release và checksum vì truy vấn trên không phát hiện trường hợp cùng đầu vào nhưng retry sinh release_id khác. Với bảng đường, dùng khóa gồm release, giờ, road_edge_id, road_version, direction và vehicle_profile_id. Với bảng tiếp cận, dùng release, giờ, access_point_id, destination_group và vehicle_profile_id.

## 4. Quyết định bàn giao

| Mốc | Điều kiện cho phép sử dụng |
|---|---|
| Demo nhanh | Kịch bản khô → mưa → đổi màu, có nhãn, bằng chứng KG và cách ly dữ liệu thật. Có thể chạy không cần tính Gold từng giờ. |
| Demo đầy đủ | Một mốc qua hai DAG, đủ audit, truy vấn được đối tượng phơi nhiễm, tuyến có ghim A/B và bản đồ khớp giờ. |
| Cho phép chạy cùng Live | Hai phiên cùng giờ không lẫn nhau, mọi đường đọc thật bỏ qua Simulation, retry không trùng, dọn riêng được một phiên và tắt tính năng không ảnh hưởng Live/Replay. |

Tách commit theo từng bước sau khi kiểm thử đạt. Nếu chỉ đủ thời gian cho demo nhanh, giữ tắt ghi Gold mô phỏng và ghi rõ phần tác động chưa sẵn sàng. Không chuyển cấu hình tháng 6–9 thành cả năm để vượt qua kiểm tra.
