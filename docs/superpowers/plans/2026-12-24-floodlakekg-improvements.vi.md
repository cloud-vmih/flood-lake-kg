# Kế hoạch triển khai cải tiến FloodLakeKG

> Dùng từng PR và các ô kiểm trong tài liệu để triển khai theo thứ tự. Mỗi PR có kiểm thử và điểm dừng riêng.

**Mục tiêu.** Phục vụ đúng bộ đánh giá 1/3/6 giờ của từng release, vận hành các nhóm dịch vụ có thể kiểm tra và phục hồi, giảm thời gian tải bản đồ, và tạo nền kiểm thử để tách các module lớn.

**Kiến trúc.** Manifest giữ bộ 3 giờ cho Impact và Routing, đồng thời mang tham chiếu bổ sung theo cửa sổ cho bản đồ và chuỗi phân tích. Giám sát tổng hợp tín hiệu Docker, Airflow, Meta và Kafka. API dùng các bản dữ liệu đã ghim cùng bộ nhớ đệm có giới hạn. Thiết lập CI trước khi thay đổi các hợp đồng đó.

**Công nghệ.** Python 3.11, PyIceberg, Polaris, Trino, Airflow, Docker Compose, FastAPI, TypeScript, React, MapLibre và Playwright. Dùng GitHub Actions cho repo GitHub hiện tại.

**Căn cứ.** [Review ngày 24/12/2026](../../review_project_2026-12-24.vi.md), [hợp đồng dữ liệu](../../schema_contract/data.md), [Gold Impact](../../../src/flashflood_data/pipelines/gold_impact/README.md) và [quy trình hồi cứu](../../runbooks/historical-replay.md).

## Ràng buộc

- Giữ ý nghĩa `CURRENT` 3 giờ trong Impact, Routing, thống kê cán bộ và xác thực mô phỏng. Giữ ngưỡng thủy văn hiện hành.
- Release và Replay đã công bố giữ nguyên ID và snapshot. Nếu bổ sung dữ liệu cho một mốc cũ, phát hành release mới và tạo Replay mới khi cần.
- Phân biệt 0 mm, thiếu dòng, thiếu giá trị, thiếu cả cửa sổ và dịch vụ tạm lỗi. Độ phủ ranh giới và độ phủ số đo là hai chỉ số riêng.
- Giữ API công khai, API nội bộ và dữ liệu mô phỏng theo đúng quyền, phạm vi và phiên. Mọi phép thử vận hành có thay đổi trạng thái dùng stack hoặc catalog cô lập.
- Khi nhận việc, kiểm tra worktree hiện tại. Các sửa đổi lazy import và file `knowledge_graph/__init__.py` đang nằm ngoài commit ở thời điểm review.

## Thứ tự và ước lượng

| PR | Nội dung | Phụ thuộc | Công sức ước tính |
| --- | --- | --- | ---: |
| 1 | Sửa bộ test, thiết lập CI | Worktree hiện tại | 1–2 ngày |
| 2 | Định nghĩa nhóm Compose, kiểm tra phụ thuộc và giám sát | PR 1 | 2–3 ngày |
| 3 | Giảm xung đột ghi Iceberg và phục hồi sau commit không rõ kết quả | PR 1, dùng số đo từ PR 2 | 2–3 ngày |
| 4 | Ghim riêng dữ liệu đánh giá 1/3/6 giờ theo release | PR 1 | 3–5 ngày |
| 5 | Tối ưu truy vấn lịch sử, cache bản đồ và SSE | Đo trước PR 4, hoàn tất sau PR 4 | 2–4 ngày |
| 6 | Tách `App.tsx` và `weather_ingest/runtime.py` | PR 1 và phần liên quan ở PR 4–5 | 2–4 ngày |
| 7 | Nghiệm thu trên checkout sạch và cập nhật hướng dẫn xuyên suốt | PR 2–6 | 1–2 ngày |

Ước lượng 13–23 ngày công cho một người quen codebase, gồm viết code, test và review nội bộ. Chưa tính chờ quyền truy cập môi trường staging hoặc thời gian chạy lại dữ liệu ngoài bộ mẫu. PR 2–3 và PR 4 có thể tiến hành độc lập sau PR 1. Tài liệu gắn với thay đổi được cập nhật trong PR tương ứng. PR 7 kiểm tra lại các hướng dẫn sau khi ghép.

## Kết quả triển khai ngày 25/12/2026

- Đã triển khai các thay đổi trong repo theo bảy nhóm việc. [Cách kiểm tra release và đo hiệu năng](../../runbooks/dashboard-release-smoke.md) và [runbook vận hành](../../runbooks/stack-operations.vi.md) có lệnh cho môi trường thử.
- Đã kiểm chứng trên Trino với PostgreSQL, MinIO và Polaris tạm. Manifest từ trước migration vẫn đọc được theo snapshot cũ. Release mẫu trả đúng các cửa sổ 1/3/6 giờ, giữ số đo 0 mm, giá trị null và tham chiếu chính 3 giờ.
- `make test` đạt 2.207 ca và bỏ qua 44. Playwright có 52 ca qua ngay, một ca qua khi retry sau lỗi mạng của Chromium và ba ca smoke dữ liệu thật được bỏ qua. Ca Replay gặp lỗi mạng qua thêm hai lượt kiểm tra riêng khi mạng thử đã được dọn.
- Các bài kiểm thử Spark/Airflow, đăng nhập OIDC trên dữ liệu đã công bố và phép đo p50/p95 trên dữ liệu Sơn La còn là bước nghiệm thu trên môi trường đích. Chưa áp dụng migration hay công bố lại release trong stack chính.

---

## PR 1. Khôi phục bộ test và đưa CI vào repo

**Files.** `tests/contract/infra/test_weather_campaign_tasks.py`, `tests/integration/pipelines/test_gold_impact_publish.py`, `web/dashboard/tests/simulation.spec.ts`, `web/dashboard/tests/published-data.spec.ts`, `web/dashboard/playwright.config.ts`, `Makefile`, `.github/workflows/ci.yml` mới và `README.md`.

- [ ] Chạy lại hai nhóm lỗi gốc. Thay tài liệu lưới `{}` bằng fixture tạo qua `GridRegistration.to_document()`, dùng đúng lớp `RepairCampaignActive`. Dựng một polygon AOI hợp lệ dưới `tmp_path` bằng mã dựng AOI hiện có hoặc fixture ghi đúng schema và digest, rồi truyền qua root của test. Giữ một ca chủ động kiểm tra AOI sai. Kiểm tra file KG còn untracked được đưa vào cùng thay đổi import của người đang phụ trách.
- [ ] Cô lập API trong nhóm Playwright dùng fixture. Dùng chờ trạng thái sẵn sàng của mô phỏng, gồm cờ capabilities và dữ liệu UI cần cho bước tiếp theo. Chạy lại ca tạo kịch bản khô nhiều lần. Với smoke dữ liệu thật, dùng ID Replay từ cấu hình test, kiểm tra rõ yêu cầu có phiên nội bộ và tái sử dụng luồng đăng nhập thử nghiệm trong `tools/smoke/dashboard_oidc.py`. Giữ smoke công khai riêng.
- [ ] Tạo job Python chạy `make setup`, editable install theo README, `make lint` và `make test`. Tạo job web với Node.js 22, `npm ci`, `npm run build`, `npx playwright install --with-deps chromium` và `npm test -- --workers=1`. Job cấu hình Compose sinh file môi trường thử từ script bootstrap, rồi chạy `docker compose --profile '*' config --quiet`. Upload báo cáo Playwright khi lỗi.
- [ ] Tạo lượt tích hợp chạy theo yêu cầu với đúng image Airflow/Spark trong repo, catalog và volume tạm, dữ liệu mẫu nhỏ. Kiểm tra nạp DAG, ít nhất một job Spark đọc/ghi Iceberg và smoke dashboard. Nếu cần fixture quyền nội bộ hoặc dữ liệu lịch sử chưa có trên runner, job phải báo rõ điều kiện thiếu. PR CI mặc định chỉ dùng fixture sẵn trong repo.

Lệnh kiểm chứng nhanh từ thư mục gốc

```bash
.venv/bin/python -m pytest -q tests/contract/infra/test_weather_campaign_tasks.py \
  tests/integration/pipelines/test_gold_impact_publish.py
make lint
make test
docker compose --profile '*' config --quiet
```

**Nghiệm thu.** Các ca lỗi đã ghi nhận chạy qua trên checkout sạch. CI phân biệt lỗi với bài bỏ qua có lý do. Smoke nội bộ dùng phiên test, smoke công khai trả kết quả qua đúng endpoint. Không yêu cầu dữ liệu Sơn La thật để chạy CI mặc định.

## PR 2. Chuẩn hóa bật/tắt và giám sát tập trung

**Files.** `Makefile`, `compose.yaml`, `tools/bootstrap/stack_profiles.sh` mới, `tools/smoke/pipeline_health_review.py`, `src/flashflood_data/serving/app.py`, `src/flashflood_data/live/grid_services.py`, `src/flashflood_data/live/simulation_{worker,dispatch}.py`, `tests/unit/test_lakehouse_compose.py` và `docs/runbooks/stack-operations.vi.md` mới.

- [ ] Viết bảng nhóm dịch vụ tường minh trong script. Giữ các target Make hiện có và bổ sung cặp lệnh theo nhóm `core`, `dashboard`, `live`, `simulation`. Core gồm PostgreSQL, MinIO, Polaris và Airflow. Dashboard bật Trino, Neo4j, routing/API/web theo phụ thuộc và có thể làm việc khi pilot tắt. Live quản lý Kafka, Redis và các worker grid. Quản lý Tomorrow.io theo cờ hiện có. Simulation quản lý Redis riêng, topic init, API, worker và dispatcher khi bật Gold. Giữ Spark, KG, CloudBeaver và maintenance trong danh sách riêng theo vai trò hiện có của từng profile.
- [ ] Khởi động các dịch vụ nền và kiểm tra bootstrap trước khi bật nhóm phụ thuộc. `stack-up` tôn trọng cờ mô phỏng. Trước khi bật mô phỏng, xác nhận cờ và token có giá trị. Khi tắt nhóm, dừng các tiến trình riêng theo thứ tự worker/dispatcher → API → Redis riêng, giữ dịch vụ dùng chung đang phục vụ nhóm khác. Dùng `stop` cho từng nhóm và kiểm tra lại khi lặp lệnh. Giữ dữ liệu, volume và trạng thái pause DAG.
- [ ] Dùng `/health` cho tiến trình còn sống và `/ready` cho API đọc được phụ thuộc bắt buộc. Probe phụ thuộc thực hiện truy vấn nhỏ có timeout. Kiểm tra Polaris truy cập được catalog, Trino đọc được manifest khi đang phục vụ release, Neo4j có graph `READY` tương thích với tính năng yêu cầu, Redis/Kafka phản hồi. Manifest rỗng sau khi cài mới hoặc Gold ngoài mùa là trạng thái dữ liệu riêng. Thêm tín hiệu worker còn hoạt động và thời điểm xử lý gần nhất. Đo timeout import ở DAG processor và tiến trình nạp task.
- [ ] Mở rộng công cụ `pipeline_health_review.py` đang có thành báo cáo dùng chung, chẳng hạn `make ops-status`. Tổng hợp trạng thái nhóm, lần thành công gần nhất, lỗi import, độ trễ theo nguồn/giờ hiệu lực, Kafka lag, số lần restart và xung đột ghi. Xuất JSON có `checked_at`, `component`, `status` và `reason_code`. Dùng `OK`, `DEGRADED`, `DOWN`, `DISABLED`, `NO_DATA`, `OUT_OF_SEASON` và `UNKNOWN` theo ngữ cảnh. Lưu lịch sử ngắn của báo cáo và phát tín hiệu khi lỗi kéo dài qua nhiều lần kiểm tra. Tận dụng các phép kiểm Trino, Redis, Kafka đã có. Chỉ phân tích kết quả Docker đã chọn trường và tránh xuất thông tin cấu hình nhạy cảm.
- [ ] Thử trên stack cô lập với mô phỏng tắt, bật mô phỏng, dừng Redis mô phỏng rồi bật lại. Kiểm tra trạng thái worker, dispatcher, API và một frame thử. Tạm ngắt một phụ thuộc của dashboard để thấy readiness và báo cáo đổi trạng thái rồi phục hồi. Thử nhóm Live thiếu một nguồn để xác nhận nguồn còn lại vẫn hoạt động.

**Nghiệm thu.** Có một lệnh xem trạng thái toàn hệ thống kèm lý do. Mô phỏng tắt chủ động và mô phỏng thiếu Redis hiện khác nhau. Các nhóm có thể bật/tắt lặp lại mà không làm mất volume hoặc dừng dịch vụ của nhóm khác. Dashboard vẫn hiển thị ranh giới và trạng thái phù hợp khi dữ liệu Gold chưa có.

## PR 3. Xung đột ghi Iceberg và phục hồi

**Files.** `src/flashflood_data/storage/iceberg_tables.py`, `src/flashflood_data/shared/metadata/service.py`, các điểm ghi liên quan trong `weather_ingest/` và `gold_impact/publish.py` nếu cần, `tests/unit/storage/test_iceberg_tables.py`, `tests/integration/pipelines/test_gold_impact_publish.py`, `tools/smoke/pipeline_health_review.py` và runbook vận hành của PR 2.

- [ ] Tái hiện hai luồng ghi bằng hai client trên cùng catalog/bảng thử. Kiểm tra cả hai trường hợp một khóa chung và hai khóa khác nhau. Bắt đầu từ `meta.pipeline_runs` và `meta.object_lifecycle`. Đo xung đột, số lần retry và ảnh hưởng đến kích thước batch.
- [ ] Giữ batch theo khóa nghiệp vụ và giảm các lần ghi lẻ ở đường nóng. Áp dụng retry có backoff và jitter có giới hạn cho `CommitFailedException` ở các bảng Meta đo được xung đột. Mỗi lượt refresh và đọc lại khóa trước khi tính phần cần ghi. Với cùng khóa, giữ quy tắc chuyển trạng thái và tính bất biến đã có của từng bảng, gồm lần ingest thành công đã ghi. Kiểm tra tính duy nhất cả ở nhánh append và overwrite. DAO/Spark bên ngoài Airflow cần theo giao thức ghi tương thích nếu cùng sở hữu một bảng.
- [ ] Xử lý `CommitStateUnknownException` theo kết quả đối soát từ catalog. Nếu snapshot hoặc hàng theo khóa có nội dung đã cam kết và khớp với lần ghi, tái sử dụng biên nhận. Nếu catalog cho phép xác định chắc commit chưa xảy ra, thử ghi lại theo chính sách retry. Nếu còn mơ hồ, trả lỗi có thể đối soát và để quy trình phục hồi tiếp nhận. Với manifest, kiểm tra cùng release ID, digest, snapshot và coverage trước khi coi đã công bố. Giữ bước công bố manifest sau audit.
- [ ] Ghi số lần xung đột, số lần chờ, hết lượt và kết quả đối soát theo bảng. Chỉ hạ mức song song hoặc dùng pool riêng khi phép đo cho thấy các thay đổi trong lớp ghi chưa đủ. Cấu hình pool phải bao phủ tiến trình ghi liên quan, gồm các writer chạy ngoài scheduler nếu có.
- [ ] Chạy test tái hiện xung đột với hai client. Chèn gián đoạn trước commit và sau commit, trước khi nhận biên nhận. Chạy lại cùng lô, kiểm tra khóa, dữ liệu audit, dòng của lô khác và tính duy nhất của release.

**Nghiệm thu.** Các bài ghi đồng thời và phục hồi có kết quả xác định theo từng khóa. Retry không đưa trạng thái thành công về lỗi, không nhân đôi bản ghi và không công bố release thiếu audit. Báo cáo vận hành chỉ ra bảng nào đang va chạm và số lần retry.

## PR 4. Ghim đánh giá 1/3/6 giờ theo release

**Files.** `src/flashflood_data/shared/gold_impact_tables.py`, `src/flashflood_data/storage/iceberg_tables.py`, `src/flashflood_data/pipelines/gold_basin_flood_assessment/publish.py`, `src/flashflood_data/pipelines/gold_impact/{inputs,models,publish}.py`, `src/flashflood_data/serving/impact/{repository,api}.py`, `src/flashflood_data/serving/replay/series.py`, `src/flashflood_data/serving/{public,rain}.py`, `web/dashboard/src/api/client.ts`, `web/dashboard/src/state/context.ts` và `docs/schema_contract/data.md`. Các điểm hồi cứu kiểm tra thêm `pipelines/gold_flood_replay/runtime.py` và `serving/routing/release.py`.

**Hợp đồng.** Thêm cột JSON nullable `assessment_window_refs` vào manifest. Trường này chứa danh sách bản ghi `target_time`, `window_hours`, `assessment_set_id` đã sắp xếp theo giờ và cửa sổ. Mọi bản ghi đọc từ cùng snapshot Gold đã ghim bởi release. Duy trì `assessment_set_ids` hiện có cho bộ đánh giá 3 giờ. Một manifest cũ với trường mới null chỉ có các cửa sổ được chứng minh từ dữ liệu đã ghim, hiện là 3 giờ. API map trả thêm `available_assessment_windows` và `assessment_window_status` với `PUBLISHED` hoặc `MISSING`. Trạng thái `data_status` trên từng lưu vực giữ nghĩa hiện tại.

Ví dụ phần tham chiếu của một mốc đã công bố đủ ba cửa sổ

```json
[
  {"target_time":"2025-07-26T23:00:00Z","window_hours":1,"assessment_set_id":"assessment-set-1h-example"},
  {"target_time":"2025-07-26T23:00:00Z","window_hours":3,"assessment_set_id":"assessment-set-3h-example"},
  {"target_time":"2025-07-26T23:00:00Z","window_hours":6,"assessment_set_id":"assessment-set-6h-example"}
]
```

- [ ] Đưa ID nhóm đánh giá ổn định vào audit của các bộ cùng mốc do `publish_many` xử lý. Tính từ phạm vi, phiên bản lưu vực/CN, run mode, giờ đích, cutoff, cấu hình, refs đầu vào đã ghim và các ID bộ đầu ra của mốc đó. Nhóm phải ổn định khi chạy lại cùng dữ liệu. Rà soát việc publish từng phần và các bộ đã audit trước đó. Chỉ gắn cửa sổ bổ sung nếu có audit chung hợp lệ và tất cả tập dòng cần đọc cùng tồn tại tại một snapshot đã audit. Khi bằng chứng không đủ hoặc mốc chỉ có sản phẩm 3 giờ, chỉ công bố tham chiếu 3 giờ.
- [ ] Ở bước lập kế hoạch Impact, xác minh mỗi cửa sổ có đúng một ID theo mốc, cùng nhóm, cùng tập basin, phạm vi, cấu hình, cutoff, run mode và snapshot đầu vào. Kiểm tra không trộn phiên mô phỏng. Cho phép trạng thái chất lượng khác nhau theo cửa sổ và giữ ngưỡng Policy A riêng của bộ 3 giờ. Đưa danh sách tham chiếu chuẩn hóa vào digest của release bổ sung mới. Retry từ cùng plan trả cùng ID. Giữ cách sinh ID cũ nếu kế hoạch kiểu cũ hoặc chỉ có tham chiếu 3 giờ, để triển khai cuốn chiếu không tạo hàng loạt bản trùng.
- [ ] Thêm migration Iceberg nullable trước khi triển khai code đọc/ghi cột mới. Kiểm thử Trino với manifest hiện thời và `FOR VERSION AS OF` trên snapshot có trước migration. Nếu snapshot cũ không chiếu được cột mới, dùng truy vấn legacy cho đường đọc đó khi gặp lỗi thiếu đúng cột này. Kiểm tra deserialize với receipt và kế hoạch lập trước khi nâng cấp. Giữ hành vi cũ với mô phỏng còn đang xử lý.
- [ ] Map, chi tiết và biểu đồ Replay dùng đúng bộ theo mốc/cửa sổ và snapshot. Tách truy vấn xác minh ngữ cảnh hồi cứu, nguồn và policy 3 giờ khỏi truy vấn các cửa sổ phân tích. `replay_slot.assessment_set_refs` giữ quan hệ kiểm chứng hiện có với bộ 3 giờ, còn chuỗi hiển thị lấy cửa sổ khác từ manifest đã ghim. API công khai chỉ công bố cửa sổ có dữ liệu và trạng thái cần cho UI. Với mốc thiếu cửa sổ, bản đồ giữ hình học và ghi rõ thiếu đánh giá. Lớp mưa Silver dự phòng phải có nhãn nguồn và snapshot riêng, tuyệt đối không dùng làm mưa dư, mức ưu tiên hay đầu vào định tuyến của release.
- [ ] Chạy hồi cứu một mốc tham chiếu trong bộ 26–27/07/2025, dùng catalog thử hoặc phạm vi nghiệm thu đã chuẩn bị. Kiểm tra một số lưu vực theo từng cửa sổ, bao gồm 0 mm và null. So sánh phơi nhiễm, trạng thái theo chiều đường, tuyến A/B và số liệu báo cáo cán bộ với cùng bộ 3 giờ. Phát lại bản cũ sau khi thêm dữ liệu Silver/Gold và đối chiếu release đã ghim. Chỉ phát hành lại các mốc cũ có chứng cứ nguồn/phiên bản xác định.

Lệnh kiểm chứng

```bash
.venv/bin/python -m pytest -q tests/contract/storage/test_gold_impact_schema.py \
  tests/integration/pipelines/test_gold_impact_inputs.py \
  tests/integration/pipelines/test_gold_impact_publish.py \
  tests/integration/pipelines/test_simulation_release.py \
  tests/unit/serving/test_dashboard_release.py tests/unit/serving/test_replay_chart.py
```

**Nghiệm thu.** Bài smoke kiểm tra số đo và provenance, gồm 179 hình học và độ phủ số đo được báo riêng. Replay mới đọc được cửa sổ đã ghim. Replay cũ vẫn mở, cửa sổ thiếu có trạng thái rõ. Với cùng bộ 3 giờ và cùng đầu vào, Impact và Routing giữ kết quả. Khi cần quay lại bản ứng dụng cũ, giữ cột nullable và dữ liệu đã công bố, tắt ghi tham chiếu mới trước.

| Ca nghiệm thu release | Kết quả cần kiểm tra |
| --- | --- |
| Mốc A có ba cửa sổ cùng nhóm, đồng thời có một bộ 6 giờ từ lần tính khác | API trả đúng ba ID đã chọn, bộ 6 giờ từ lần khác không được chọn. |
| Mốc B chỉ có bộ 3 giờ đã audit | API lớp đánh giá trả hình học và `MISSING` cho 1/6 giờ. Nếu lớp mưa dùng Silver, nguồn và snapshot Silver xuất hiện riêng. |
| Bộ bổ sung đến sau cutoff, khác phạm vi hoặc thiếu audit | Release dùng các tham chiếu đủ điều kiện. Thiếu cửa sổ được ghi rõ. |
| Bản đồ có một lưu vực mưa 0 mm, một lưu vực null | Trả 0 và null riêng. Lớp mưa tính độ phủ từ số giá trị hợp lệ, kể cả 0 mm. |
| Backfill Silver sau khi công bố và retry kế hoạch cũ | Gold đang phục vụ giữ số đo, ID và snapshot. Chỉ lớp Silver dự phòng có thể thay đổi theo snapshot được ghi kèm. |
| Cùng bộ 3 giờ và cùng đầu vào, với và không có refs 1/6 giờ | So sánh kết quả nghiệp vụ của Impact/Routing theo basin, cạnh, chiều đường, thời gian hiệu lực và ETA, bỏ qua ID công bố và ngày ghi audit khi đối chiếu. |

## PR 5. Tối ưu Trino, cache và tải bản đồ

**Files.** `src/flashflood_data/serving/{trino,rain}.py`, `src/flashflood_data/serving/live/grid.py`, `src/flashflood_data/serving/impact/{api,repository}.py`, `web/dashboard/src/state/context.ts`, `web/dashboard/src/features/basins/BasinMap.tsx`, `infra/docker/dashboard/default.conf`, `tests/unit/serving/test_dashboard_access.py`, `tests/unit/serving/test_live_basin_weather.py` và `docs/runbooks/dashboard-release-smoke.md`.

- [ ] Chụp baseline trước thay đổi từ cùng máy và bộ dữ liệu. Đo riêng bản đồ nền, lớp đánh giá theo release, mưa lịch sử 1/3/6 giờ, chuyển giờ Replay và cập nhật Live với nhiều kết nối SSE. Dùng tối thiểu 30 mẫu mỗi đường đọc nóng/lạnh trên stack thử ổn định. Ghi p50/p95, số truy vấn, bytes đọc Trino, bytes HTTP và thời gian tới lớp bản đồ sử dụng được. Lượt review 31,19 giây chỉ dùng để chọn ca kiểm tra.
- [ ] Tách đọc số đo khỏi truy vấn dựng GeoJSON. Khi endpoint mưa có release, đọc các cột cần thiết theo bộ đánh giá đã ghim. Với tình huống dự phòng, dùng một truy vấn Trino đọc toàn khoảng `(target_time - window_hours, target_time]` từ cùng snapshot Silver, cùng phiên bản basin và sản phẩm. Lọc trực tiếp các cột thời gian để Trino bỏ bớt partition, chọn revision mới nhất trong từng lát đủ điều kiện, giữ đúng quy tắc kỳ dự báo và thời điểm khả dụng ở các đường đọc hiện có. Bảo toàn logic không trộn nguồn và chỉ cộng các giờ liên tục. Đếm riêng truy vấn dữ liệu và truy vấn phân giải snapshot. Trả `silver_snapshot_id` dạng chuỗi khi dùng lớp mưa dự phòng và phạm vi bao phủ theo giá trị đo.
- [ ] Dùng cache có giới hạn và gộp yêu cầu đang nạp cùng khóa. Khóa lịch sử gồm phạm vi, basin version, snapshot, nguồn/sản phẩm, mốc và cửa sổ. Khóa bản đồ đã công bố có thêm release và phạm vi truy cập nếu nội dung thay đổi theo quyền. Chạy xác thực trước khi đọc cache. Cache hình học riêng theo snapshot ranh giới và dùng nó lại khi đổi giờ. Khi xử lý Live, giữ TTL trong hạn sử dụng của dữ liệu và phân biệt lỗi đọc với kết quả rỗng. Cache lỗi phụ thuộc và kết quả rỗng theo chính sách riêng hoặc bỏ qua để phục hồi nhanh.
- [ ] Dùng bộ nhớ đệm ngắn theo phạm vi/sản phẩm cho việc SSE tìm release mới, bắt đầu thí điểm TTL 5 giây trên mỗi tiến trình API. Đổi revision phải cập nhật đúng ngữ cảnh. Nếu nhiều tiến trình gây truy vấn lặp đáng kể sau khi đo, dùng thông báo Redis từ bước công bố. Đo đồng thời chi phí truy vấn và thời gian từ lúc phát hành đến khi UI nhận dữ liệu.
- [ ] Dùng lại lớp hình học khi đổi cửa sổ và ưu tiên tải lần đầu trên mobile. Hoãn khởi tạo KG/bảng tương tác khi chưa mở. Thử ETag cho tài nguyên bất biến phù hợp với quyền truy cập và nén GeoJSON ở cổng web. Dùng fingerprint hình học hoặc test tương đương để kiểm tra biên và số lưu vực giữ nguyên. Chỉ cân nhắc đơn giản hóa polygon hoặc vector tiles nếu dữ liệu đo cho thấy hình học là nút thắt sau các tối ưu trên.

**Nghiệm thu.** Lớp mưa Silver 6 giờ đọc dữ liệu bằng một truy vấn fact thay vì đọc lần lượt từng giờ. Mục tiêu ban đầu giảm ít nhất 50% p95 cho đường đọc 6 giờ trên cùng bộ thử và không tăng p95 của lớp Gold 3 giờ quá 10%. Ghi rõ cache nóng/lạnh khi so sánh. Replay đổi mốc nhanh không bị phản hồi cũ ghi đè. Ẩn danh và nội bộ nhận đúng trường, dữ liệu mô phỏng giữ đúng phiên, Live quá hạn không được trình bày như dữ liệu mới.

## PR 6. Tách các module lớn theo hành vi

**Files.** `web/dashboard/src/App.tsx`, `web/dashboard/src/state/useDashboardNavigation.ts` mới, `web/dashboard/src/features/basins/ResidentWorkspace.tsx` mới nếu có thể tách khối cùng vòng đời, `src/flashflood_data/pipelines/weather_ingest/runtime.py`, `src/flashflood_data/pipelines/weather_ingest/coverage_reads.py` mới, `web/dashboard/tests/{workspace,simulation,release}.spec.ts` và `tests/unit/pipelines/weather_ingest/`.

- [ ] Tách điều hướng và đồng bộ URL khỏi `App.tsx`, gom cùng một nơi việc đọc mốc và release ban đầu, chuyển Live/Replay, chọn mốc, giữ/hủy lựa chọn đúng lúc. Tận dụng `usePublishedView` cho vòng đời tải dữ liệu. Sau đó tách phần tra cứu người dân theo UI nếu có thể truyền một nhóm props rõ ràng. Giữ phân quyền, các đường dẫn hiện có, focus bàn phím và lựa chọn lưu vực.
- [ ] Ở weather runtime, tách nhóm hàm đọc coverage và so sánh bằng chứng ra module cùng package. Truyền tường minh catalog, kế hoạch lưới và phiên bản lưu vực cần dùng. Giữ `build_weather_runtime` và các phương thức task đang gọi. Tái sử dụng các module `repair_campaign.py`, `planner.py` và `bronze.py`. Chỉ tiếp tục tách quy trình landing/publication khi test của lát đầu đạt và cấu trúc mới giúp giảm phụ thuộc vòng.
- [ ] Chạy lại UI Live, Replay, đổi vai trò, query string cũ và Simulation. Với weather, so tài liệu plan/receipt, cơ chế resume repair, chọn revision, retry và watermark trên cùng fixture. Tách các phần React và Python thành các commit nhỏ có thể kiểm chứng độc lập.

**Nghiệm thu.** Các đường vào hiện tại và payload ổn định. Có kiểm thử trực tiếp cho hành vi đã tách và các test end-to-end tiếp tục qua. Đánh giá độ rõ của trách nhiệm và số phụ thuộc giữa module để quyết định dừng tách.

## PR 7. Nghiệm thu tích hợp và cập nhật tài liệu

**Files.** `README.md`, `web/dashboard/README.md`, `docs/schema_contract/data.md`, `docs/runbooks/{historical-replay,dashboard-release-smoke,stack-operations.vi,live_mode,live_simulation.vi}.md` và `docs/pipeline_performance_optimization_log.md`.

- [ ] Từ checkout sạch, chạy đúng hướng dẫn cho CI, stack nền, dashboard, Live và Simulation. Ghi rõ lệnh bật/tắt, dịch vụ phụ thuộc, ý nghĩa của readiness, nơi tìm log và cách xử lý commit cần đối soát. Cập nhật hướng dẫn smoke từ endpoint Swagger cũ sang endpoint công khai và luồng OIDC thử nghiệm đã kiểm tra.
- [ ] Cập nhật sơ đồ luồng công bố và ví dụ API phản ánh cửa sổ 3 giờ cho tác động, refs 1/3/6 giờ cho phân tích, nguồn mưa Silver và các trạng thái khi thiếu dữ liệu. Ghi thứ tự triển khai migration → code đọc → code ghi → xác nhận một mốc → mở rộng phạm vi. Tài liệu hóa cách tạm dừng tác vụ ghi và phục hồi phiên bản ứng dụng nếu phát sinh lỗi.
- [ ] Nghiệm thu cùng một mốc Replay từ data → manifest → API → trình duyệt → Impact/Routing. Xác nhận Live hiển thị đúng khi có mưa tạm tính nhưng Gold chưa có. Chạy lặp mô phỏng bật/tắt và một frame thử. Lưu báo cáo p50/p95 mới cùng số truy vấn, cấu hình máy, snapshot, kết quả CI và các bài tích hợp đã chạy.

**Nghiệm thu cuối.** Người mới dùng được hướng dẫn trên checkout sạch, các nhóm dịch vụ có trạng thái nhìn được, tham chiếu dữ liệu kiểm tra lại được và có số đo hiệu năng sau thay đổi. Nghiệm thu tính đúng của công bố và luồng phần mềm trong phạm vi kế hoạch này. Việc xây bộ nhãn lũ độc lập và hiệu chỉnh ngưỡng cần một kế hoạch nghiên cứu riêng.
