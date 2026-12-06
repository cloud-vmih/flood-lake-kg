# Runbook sửa AOI và bổ sung spatial coverage

**Phạm vi:** giữ bộ 179 basin hiện tại; sửa national/local AOI, HydroRIVERS và
cell Weather bị loại khi scope cũ chưa phủ đủ Sơn La. Không reset lakehouse.

Plan và ràng buộc tại [implementation plan](../superpowers/plans/2026-11-08-aoi-coverage-repair.vi.md).
Phân biệt **đã sửa code**, **đã cập nhật AOI/grid** và **đã repair dữ liệu từng window**;
không suy ba trạng thái này là một.

**Checkpoint máy triển khai 08/11/2026:** đã backup và dựng bundle AOI mới, giữ
179 basin/core; national gap 0 m². HydroRIVERS Raw/Bronze mới có 43.512 reach,
thêm đúng 16 và không mất reach cũ. Registry GSMaP/ERA5 đều đủ 264 local cell.
Pilot GSMaP một giờ và ERA5 tháng 02/2020 đã thành công, replay đều không tải/
parse lại. ERA5 có 4.872 slice = 696 giờ × 7 biến. Smoke bảng tạm đã kiểm signed
MinIO evidence roundtrip; preview Silver chỉ đọc snapshot thật chặn đúng thiếu
predecessor 31/01/2020 23 UTC. Chưa apply production Silver hoặc full historical
repair; không coi preview bị chặn đúng là positive Silver publish đã thành công.

Full suite: 872 passed, 1 skipped; Ruff và diff check sạch. Image Airflow cuối đã
build/recreate, các DAG nguồn giữ paused. Silver Weather vẫn snapshot
`5364943597391483358`; weight snapshot `1876413533849989917`, chưa có ghi kết quả
Silver từ pilot. Snapshot sau pilot được lưu tại
`dataset/lakehouse/staging/repairs/coverage-pilot-after-snapshots-20261108.json`.

## 1. Trước khi rollout

- Giữ các DAG nguồn paused. Kiểm tra task `running`/`queued`; pause không hủy task.
  Chờ task đang ghi hoàn tất trước recreate container.
- Ghi input/output snapshot IDs và checksum năm AOI. Không xóa object, snapshot
  hay volume; không dùng `docker compose down -v`.
- Giữ request/manifest v3 như lịch sử. Sau khi đổi selector sang v4, tạo repair
  run mới; không resume request cũ ba input bằng code mới yêu cầu bốn input.

Kiểm tra code trên host:

```bash
PYTHONPATH=src .venv/bin/pytest -q \
  tests/unit/pipelines/study_area \
  tests/integration/pipelines/study_area/test_lakehouse_aoi.py \
  tests/unit/pipelines/static_landing \
  tests/unit/pipelines/weather_ingest \
  tests/unit/pipelines/silver_weather \
  tests/integration/silver \
  tests/unit/test_coverage_cli.py
```

Các test này dùng fixture; Spark/Iceberg thật kiểm thêm bằng script smoke của
Silver Weather trên bảng tạm khi máy đủ tài nguyên.

## 2. Audit trước sửa và dựng AOI mới

```bash
PYTHONPATH=src .venv/bin/flashflood-data audit-aoi-coverage \
  --root . --output dataset/qa/coverage-repair/aoi-before.json
```

Lệnh chỉ đọc input; `--output` tạo report mới và từ chối overwrite report cũ.
Report legacy vẫn có thể được tạo khi chưa có AOI bundle manifest. Kiểm
`coverage_passed`, validity, `missing_national_basin_ids`, `uncovered_area_m2`.

Sau review baseline, dựng và kiểm lại:

```bash
make lakehouse-aoi
PYTHONPATH=src .venv/bin/flashflood-data audit-aoi-coverage \
  --root . --output dataset/qa/coverage-repair/aoi-after.json
```

Kết quả cần có: 179 local IDs giữ nguyên, geometry hydro hợp lệ, national chứa
mọi local ID và phần diện tích local ngoài national không quá 1 m². Bundle
manifest được ghi cuối cùng sau checksum năm file. Pending marker hoặc mismatch
phải block consumer; không tự xóa marker để ép chạy nếu chưa đối chiếu file.

Số baseline của máy đã kiểm tra: national selection 2.847 → 2.849 basin,
HydroRIVERS candidate 43.496 → 43.512 reach. Máy khác phải tính từ source/AOI của
máy đó, không hard-code count này thành điều kiện chung.

## 3. Cập nhật runtime và HydroRIVERS

Sau khi không còn task cần giữ image hiện tại:

```bash
make lakehouse-up
```

Lệnh build/update Airflow theo Makefile hiện có. Nếu Dockerfile/dependency Spark
không đổi thì không cần tải lại JAR chỉ vì source Python đổi.

Hai bước chạy riêng cho HydroRIVERS trong container Airflow. Chỉ chạy khi không
có task Landing/Bronze đang ghi cùng các bảng; CLI thủ công không chịu pool
writer của scheduler. Không dùng `--force-reprocess` khi chỉ cần parse object mới.

**Bước 1 — Landing:** chuẩn bị subset theo AOI hiện tại, publish payload/manifest
vào Raw và đăng ký Meta:

```bash
docker compose exec airflow-scheduler \
  flashflood-data land-static \
  --root /opt/flashflood --source hydrorivers_v10
```

Chờ lệnh trả `status=completed` rồi mới chạy bước 2. Source Shapefile local được
reuse, payload subset mới có object identity/selection mới khi AOI hoặc dữ liệu
đổi; object cũ vẫn còn. Không download lại toàn châu Á nếu source còn đủ. Lệnh
tự tạo run ID, tránh dùng mã run cố định cho nhiều lần cập nhật.

**Bước 2 — Raw → Bronze:** discover các object HydroRIVERS chưa có kết quả publish
hợp lệ với parser version hiện tại, rồi parse và ghi Bronze/DQ/lineage:

```bash
docker compose exec airflow-scheduler \
  flashflood-data bronze backfill --source-id hydrorivers_v10
```

Có thể xem danh sách object cần xử lý trước khi chạy bước 2:

```bash
docker compose exec airflow-scheduler \
  flashflood-data bronze backfill --source-id hydrorivers_v10 --dry-run
```

`object_ids=[]` nghĩa là không có object đủ điều kiện cần parse lại; khi chạy
bước 2, `results=[]` là no-op. Muốn giới hạn đúng một object mới trong danh sách
dry-run, thêm `--object-id <ID_THỰC_TẾ>`; không lấy object ID từ máy khác. CLI này
không cần `--root` vì container đã có `FLASHFLOOD_PROJECT_ROOT=/opt/flashflood`.

Nếu muốn bước 2 qua scheduler/pool writer, thay lệnh backfill bằng Trigger DAG
`static_source_to_bronze` trên UI với config sau (chọn **một** cách chạy bước 2):

```json
{
  "source_id": "hydrorivers_v10",
  "force_reprocess": false
}
```

Kiểm tra summary và lineage sau khi hoàn tất; không chạy lại cả hai DAG static
không giới hạn source chỉ để bổ sung River. Theo checkpoint đợt repair, cả hai
bước HydroRIVERS đã chạy thành công; chạy lại không đổi input phải reuse/skip,
không phải tải/parse lại từ đầu.

Hai basin `4121032040` và `4121550250` đã có record; không suy thiếu 16 reach là
thiếu hai basin polygon. Downstream ngoài AOI vẫn là boundary, không sửa thành sink.

Bronze giữ cả revision cũ/mới theo `object_id`; tổng count toàn bảng có thể tăng
gần gấp đôi dù chỉ bổ sung 16 reach. Đối soát revision mới theo đúng object ID.
Reader River/Static Feature tương lai phải resolve revision nguồn trước khi
aggregate; không cộng chiều dài từ cả hai object hoặc lấy hash lớn nhất. Snapshot
đổi là lý do tính lại, còn business key quyết định cập nhật/thêm dòng kết quả.

## 4. Tự chạy nhiều batch — nhập phạm vi một lần

**Kiểm chứng 09/11/2026:** code có 913 test pass/1 skip, bốn DAG đã import và
serialize trên Airflow 3.3. Smoke độc lập hai run dùng operator production đã tự
nối run con và dừng đúng khi batch cuối rỗng; cả hai DagRun success, DAG smoke
tạm đã gỡ. Trạng thái DagRun thay đổi theo vận hành; không dùng checkpoint cũ
để kết luận hiện đang chạy hay paused. Xem runtime checkpoint bên dưới.

**Phạm vi đã ingest: GSMaP xác minh 09/11, ERA5 cập nhật 10/11/2026:**

Các lệnh bên dưới dùng phạm vi đã xác minh như bảng dưới, không tự đặt end theo
ngày hiện tại hoặc suy toàn lịch sử đã được tải. Khi ingest thêm cần cập nhật
bounds theo metadata mới. Chỉ chạy khi stack đã bật và đã xử lý campaign/run đang dở.

| Pipeline | `start` | `end` (exclusive) | Raw available | Slice Bronze |
| --- | --- | --- | ---: | ---: |
| GSMaP Standard | `2020-01-01T00:00:00Z` | `2022-12-16T00:00:00Z` | 25.921 | 25.921 |
| ERA5-Land | `2020-01-01T00:00:00Z` | `2025-07-01T00:00:00Z` | 68 | Xem count mới sau run tháng 10 đã hoàn tất |

Bounds lấy min/max acquisition window trong `meta.source_objects`. Bronze đã
có timestamp tới 00 UTC ngày 16/12/2022 (GSMaP). Bounds ERA5 cập nhật theo Raw
sau khi run cũ hoàn tất; không suy count Bronze từ count Raw.
Min/max không chứng minh mọi timestamp ở giữa đều tồn tại; count gồm revision,
không suy ra số ngày đầy đủ bằng count. Khi ingest thêm, phải truy vấn lại trước
khi mở campaign mới. Campaign tự nối các batch trong bounds này, không cần đổi
start/end sau mỗi batch.

Sau khi build image Airflow mới **và xử lý campaign cũ**, sửa toàn phạm vi GSMaP:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2022-12-16T00:00:00Z \
  --limit 24 --unpause
```

ERA5 cho toàn phạm vi đã ingest:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source era5_land \
  --start 2020-01-01T00:00:00Z --end 2025-07-01T00:00:00Z \
  --limit 1 --unpause
```

**Runtime checkpoint 09/11/2026 (lịch sử, đã được khôi phục):** campaign GSMaP
`a55749b1c8c54784ad50958c678d6215` vẫn `active`, batch 0, phạm vi 00–03 UTC ngày
01/01/2020. DagRun campaign có `success` nhưng plan/parse/finalize/continuation đều
`skipped`, control chưa chuyển completed. Khi gặp trạng thái này, chưa chạy lệnh
toàn lịch sử: phải khôi phục/hoàn tất campaign nhỏ trước; không sửa start/end trực tiếp hoặc xóa
control để né guard. Lượt scheduled mới nhất cũng skip các bước xử lý. Trạng thái
DagRun success không chứng minh dữ liệu đã được ingest hoặc repair.

ERA5 còn run `scheduled__2026-10-03T02:43:00+00:00` mang nhãn `running`, nhưng DAG
paused và tại lần kiểm tra không có task running/queued. GSMaP unpaused; không có
task chạy thực tế tại thời điểm kiểm tra. Kiểm tra lại UI/DB trước khi đổi trạng
thái hoặc chạy lệnh; cần giải quyết lượt ERA5 đang dở trước khi start campaign.

**Khôi phục hoàn tất 10/11/2026:** đã clear đúng 20 task skipped của run pilot
`coverage_repair__a55749b1c8c54784ad50958c678d6215__000000` để campaign 3 giờ cũ
chạy lại. Không xóa control/plan hoặc reset run nguồn khác. Batch 0 và batch 1 đều
`success`; batch 0 tự tạo batch 1. Control đã `completed`, sequence 2, error null.
Khóa của campaign thử đã được giải phóng; có thể chạy lệnh GSMaP toàn phạm vi ở
trên để mở campaign mới. Chưa tự trigger campaign toàn lịch sử sau recovery.

Lệnh tạo campaign/control và plan đầu tiên trước khi trigger/unpause. DAG tự chạy
batch tiếp ngay sau khi Bronze, audit và cleanup thành công; không đợi lịch cron.
Giữ bốn DAG nguồn hiện có, không thêm DAG repair. ERA5 dùng `--source era5_land`,
`--limit 1`; nếu bỏ limit thì mặc định ERA5 là 1, các nguồn khác là 24.

**Tối ưu GSMaP 15/11/2026:** campaign mới có thể dùng `--limit 168` (Standard:
7 ngày/run); pilot vẫn có thể dùng `--limit 1`. Campaign cũ giữ `limit` gốc và
plan đã ký. Với campaign toàn phạm vi đang có `limit=24`, chỉ tăng batch tương lai:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2022-12-16T00:00:00Z \
  --limit 24 --next-batch-limit 168 --prepare-only
```

Lệnh giữ DAG paused nếu đang paused, không trigger run. Khi muốn tiếp tục run
đang có, unpause đúng DAG trong UI. Không đổi `--limit` thành 168 để resume một
campaign gốc 24: guard vẫn kiểm tra request bất biến. `--next-batch-limit` dùng
khóa coordinator, kiểm tra campaign/config/grid và chỉ lưu `next_object_limit`;
plan đã tạo vẫn dùng `payload.object_limit` của chính nó. Nếu một successor đã
được chuẩn bị trước lúc chỉnh, limit mới áp dụng từ plan chưa được chuẩn bị kế tiếp.

Con trỏ `audit_cursor` chỉ đi qua prefix window đã có bằng chứng đầy đủ. Mỗi
batch mới đọc evidence cho phạm vi chưa xác minh của batch; cuối campaign vẫn
đối soát toàn bộ window ban đầu trước khi `completed`. Đây không phải watermark
cho phép bỏ qua dữ liệu lỗi. ERA5 vẫn giới hạn một acquisition object tháng/run.

Trước khi reserve/trigger, lệnh kiểm tra **DagRun** đang `running/queued`, không
chỉ task đang chạy. Một DAG paused vẫn có thể có lượt cũ `running` với hàng trăm
task `scheduled`. Nếu có lượt non-campaign như vậy, lệnh báo run ID đang chặn và
không tự unpause hoặc dừng lượt cũ. Cần quyết định hoàn tất hay chốt lượt cũ trước.

Thêm `--prepare-only` để chỉ audit/lưu campaign và xem conf, chưa trigger. Không
kết hợp với `--unpause`. Nếu không có action, campaign completed ngay và DAG không
bị bật chỉ vì có cờ unpause. Nếu có batch, bỏ `--unpause` sẽ tạo/reuse manual run
nhưng giữ pause hiện có; cần unpause thì scheduler mới thực thi.

State ở `staging/weather/repair_campaigns/<pipeline-token>/control.json`, plan
từng batch có checksum và bất biến. Docker off/on giữ state. Chạy lại cùng lệnh
trong khi active sẽ dùng cùng campaign/run hiện tại. Run đã failed cần sửa nguyên
nhân rồi retry/clear các task failed trong Airflow; CLI không reset toàn bộ run.
Sau completed, chạy lệnh lại sẽ audit mới để phát hiện revision thay đổi sau đó.

Nếu start trả `RepairCampaignActive`/`weather_campaign_active`, source đang có
campaign khác chưa completed. Bản CLI mới in `active_campaign` gồm ID, status,
start/end/limit để phân biệt phạm vi cũ và mới. Không xóa control hoặc sửa bounds
để ép mở toàn lịch sử. Campaign cũ đang chạy thì đợi; đã failed thì sửa nguyên
nhân rồi clear task failed đúng run. Nếu DagRun `success` nhưng **toàn bộ** task
đều skipped và control vẫn active, trong UI chọn đúng run của campaign đó, Clear
các task bị skip (gồm upstream nếu cũng bị skip) để scheduler chạy lại. Không
clear các run khác. Kiểm lại `continue_weather_repair` thực sự success và control
completed trước khi start với phạm vi/limit mới. Chỉ chạy lại lệnh cũ khi run
success nhưng toàn task skipped sẽ không tự clear run; CLI cố ý không reset run.

Trong lúc active/blocked, lượt catchup/backfill hoặc repair độc lập cùng source
bị skip để tránh tải ngoài campaign. Source khác vẫn độc lập. Batch không tiến
triển hoặc thay config/grid sẽ dừng có lỗi, không tự nối vô hạn. Muốn dừng lượt
mới thì pause DAG; task đã running tiếp tục theo hành vi Airflow. Sau khi campaign
completed, lịch cron bình thường hoạt động nếu DAG vẫn unpaused.

**Giới hạn:** completed chỉ chứng nhận những window đã ingest được pin lúc start.
Không tự tạo timestamp chưa ingest, không tải predecessor ngoài phạm vi và không
xử lý Silver. Để phủ đủ thời gian, cần catchup/backfill phần chưa từng lấy riêng.

## 5. Audit toàn phạm vi và lập một batch repair riêng — chưa fetch

`--source` chọn đúng pipeline config: `gsmap_standard`, `gsmap_now`, `era5_land`,
`ifs`. `gsmap` đơn lẻ bị từ chối vì NOW/Standard khác stream/availability.
UTC bounds bắt buộc timezone `Z` hoặc `+00:00`.

Lập batch GSMaP đầu tiên cần sửa trong **toàn khoảng đã ingest**:

```bash
PYTHONPATH=src .venv/bin/flashflood-data plan-weather-coverage-repair \
  --root . --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2022-12-16T00:00:00Z \
  --limit 24 \
  --output dataset/lakehouse/staging/repairs/gsmap-full-range-batch01.json
```

Lập batch ERA5 đầu tiên cần sửa trong **toàn khoảng đã ingest**:

```bash
PYTHONPATH=src .venv/bin/flashflood-data plan-weather-coverage-repair \
  --root . --source era5_land \
  --start 2020-01-01T00:00:00Z --end 2025-07-01T00:00:00Z \
  --limit 1 \
  --output dataset/lakehouse/staging/repairs/era5-full-range-batch01.json
```

`start/end` bao quát toàn phạm vi nhưng **một plan riêng chỉ chọn tối đa `limit`
object cần sửa**, không tự tạo chuỗi run. Dùng lệnh `start-weather-coverage-repair`
ở mục 4 để xử lý liên tiếp toàn bộ batch mà không chạy lệnh thủ công từng lần.
Mục 5–6 dành cho audit/apply có kiểm soát một batch; không chạy song song với
campaign active của cùng source. File output bất biến: lần lập plan tiếp theo
dùng tên mới, không sửa hoặc ghi đè `batch01`.

Lệnh lập plan dùng runtime read-only, không ensure/create namespace/table,
không đăng ký grid, không fetch và không reset watermark. Plan có checksum
envelope, actual required cell set, input snapshots và action cho từng object.
Không sửa JSON rồi giữ checksum cũ; muốn thay scope/limit hãy tạo plan mới.

Review action trước apply:

| Action | Ý nghĩa |
| --- | --- |
| `skip_complete` | Cell evidence đã đủ; không tải lại |
| `reparse_raw` | Raw còn đủ cell, Bronze chưa đủ bằng chứng; parse lại có chủ đích |
| `rescope_cached_provider` | Bản provider cache đã verify checksum/coordinates, có thể crop lại |
| `fetch_provider` | Raw/cache không đủ, cần gọi provider |
| `unrecoverable` | Không thể lấy nguồn tại thời điểm đó; giữ gap rõ ràng |

Missing cell khác nodata value. Provider trả cell có nodata vẫn là cell tồn tại,
không được bịa giá trị 0 để qua coverage. NOW/IFS lịch sử hết availability không
được thay bằng dữ liệu hiện tại. GSMaP có thể phải tải file toàn cầu cho mỗi giờ;
ba cell thiếu không có nghĩa chỉ download ba pixel.

## 6. Apply một bounded plan qua DAG nguồn

Tạo manual run với config đã review. Để scheduler thực thi, chỉ unpause DAG
đang repair sau khi kiểm tra các run scheduled đang chờ; giữ những DAG khác paused.
Pause không hủy task đã chạy và không phải bằng chứng rằng run manual đã thực thi.

Plan file trên host `dataset/lakehouse/staging/repairs/gsmap-full-range-batch01.json` được mount
vào Airflow thành `/opt/airflow/staging/repairs/gsmap-full-range-batch01.json` với cấu hình
`LAKEHOUSE_DATA_ROOT` mặc định. Nếu đổi data root, dùng đường dẫn thực tế tương ứng.

Trigger `gsmap_standard_ingest` với config:

```json
{
  "mode": "coverage_repair",
  "repair_plan_uri": "/opt/airflow/staging/repairs/gsmap-full-range-batch01.json",
  "object_limit": 24
}
```

ERA5 dùng DAG `era5_land_ingest` với config tương ứng:

```json
{
  "mode": "coverage_repair",
  "repair_plan_uri": "/opt/airflow/staging/repairs/era5-full-range-batch01.json",
  "object_limit": 1
}
```

Các config mục này chạy một batch riêng, không có auto-continue. Không dùng
unbounded backfill hoặc xóa cursor như đường tắt. Plan source/grid/requirement
không khớp runtime phải dừng trước fetch. Cache path dùng staging-relative URI,
không lấy tùy tiện file host ngoài phạm vi cho phép.

Với ERA5, review `silver_dependencies` trong từng item. `proven` yêu cầu bằng
chứng predecessor đúng scope, grid/cell, variable/time và chưa bị supersede;
`unknown` yêu cầu lập repair dependency riêng trong cửa sổ được báo. Report không
tự thêm tháng trước vào executable items, không tự tăng limit hoặc tải thêm.
Silver repair chặn predecessor thiếu/incompatible; provider nodata với identity
đầy đủ vẫn xử lý theo DQ, không biến thành cell thiếu.

Sau mỗi pilot: kiểm Raw/Meta object mới, Bronze actual cell indices, variables,
alignment, DQ/quarantine và lifecycle. Retry cùng plan phải reuse đúng; một
complete revision mới không được để old incomplete revision gây refetch mãi.

Không coi có dòng Bronze là đã hoàn tất một object. Nếu commit dữ liệu thành
công nhưng DQ/lineage/lifecycle thất bại, retry cần dùng Raw/object hiện có để
hoàn tất phần audit trước khi cho phép skip. Pilot đã phát hiện hai phép kiểm
tra readability/required variables trùng rule identity; rule required variables
được tách thành `object_required_variables` để bảo toàn cả hai finding.

## 7. Repair Silver theo tháng

Chỉ thực hiện sau khi corrected grid/Raw/Bronze có đủ bằng chứng. Silver v4 pin
bốn input: Bronze Weather, source grid, dim basin và Meta source objects.
Selector kiểm actual arrays và authority metadata trước normalize.

Trigger `silver_weather_aggregation` với config repair theo API hiện hành:

```json
{
  "mode": "coverage_repair",
  "month_allowlist": ["2020-02"],
  "repair_plan_checksum": "COPY_64_HEX_CHECKSUM_FROM_VERIFIED_PLAN",
  "predecessor_dirty_months": []
}
```

Giá trị checksum là `checksum` từ envelope plan đã verify, không phải chuỗi mẫu
trên. Khi giờ cuối tháng sửa, đưa tháng đó vào `predecessor_dirty_months`; runtime
bao gồm tháng kế tiếp để tính lại 00 UTC. Giờ predecessor của tháng pilot cũng
phải có cell selection tương thích, có thể cần repair thêm dependency trước đó.

Repair dùng job audit riêng `silver_weather_coverage_repair`, không chứng nhận
toàn bộ normal build đã hoàn tất. Manifest/evidence ghi selected source slices
và snapshot output. Old/new revision có thể cùng tồn tại trong bảng lịch sử;
truy vấn hiện hành phải resolve selected evidence, không SUM mọi revision.

## 8. Nghiệm thu và giới hạn

**Còn phải làm với dữ liệu:** lập bounded plan cho predecessor chưa đủ và các
window còn thiếu trong tháng sẽ publish. Không tự đổi `unknown` thành `proven`,
không mở fan-out toàn lịch sử vì một pilot đã qua. Positive Silver publish chỉ
thực hiện sau khi đủ input của phạm vi đã chốt và policy lưu revision được giữ
hoặc thay đổi rõ ràng. Đợt này chưa bỏ revision khỏi business key.

### Phân biệt điều kiện chạy lại và khóa lưu kết quả

| Cơ chế | Quyết định gì? |
| --- | --- |
| Snapshot/config/algorithm trong build signature | Cần tính lại hay có thể reuse build thành công đã đủ output/evidence |
| Cell selection, variables, timestamps và authority | Input/revision nào hợp lệ cho yêu cầu hiện tại trước khi tính toán |
| Business key | MERGE cập nhật dòng cũ hay thêm dòng mới sau khi tính xong |
| Publication evidence | Dữ liệu đã commit và audit đã hoàn tất hay cần khôi phục phần còn thiếu |

Snapshot đổi không chứng minh mọi object bên trong đã được bổ sung cell. Có dòng
Silver cùng business key không phải điều kiện skip tính toán. Build đã thành công
với cùng signature và đủ evidence có thể reuse; không quét lại mọi cell chỉ để
skip một build không đổi.

Weather hiện giữ `source_revision` trong khóa. Payload scoped thay đổi thường làm
revision đổi nên giữ thêm dòng lịch sử; active reader dùng selection manifest.
Đề xuất bỏ revision khỏi khóa để chỉ giữ kết quả hiện hành vẫn đang trao đổi,
chưa được apply. Static Feature chưa có writer lakehouse; theo contract khóa là
`(basin_id, basin_version, feature_build_version)`. Bổ sung source cùng geometry/
method version phải invalidation bằng input signature rồi cập nhật feature;
không tự đổi method version chỉ vì thêm một đoạn sông.

- AOI national phủ local; 179 basin giữ nguyên.
- Tập reach native giao local AOI không bị thiếu sau subset/parse.
- Mọi expected weather cell có registry và xuất hiện trong payload/slice pilot;
  không chỉ so `cell_count` vì hai set khác nhau có thể cùng số lượng.
- Silver không dùng revision thiếu coverage, không nhân predecessor ERA5,
  GSMaP superseded không làm mất ERA5 fallback.
- Replay không ghi đúp; không có success giả khi không có eligible data mới.
- Đo fetch/scope/Raw/Bronze/Silver/audit riêng; full lịch sử chỉ chạy theo các batch
  đã review khi pilot qua. Code repair không có nghĩa dữ liệu lịch sử đã được sửa.

Nếu pilot lỗi, giữ artifacts và snapshots để điều tra. Rollback có scope phải
kiểm tra writer mới hơn trước; không rollback toàn catalog hay xóa lịch sử.

## 9. ERA5 fetch success nhưng crop lỗi thiếu file staging

`FileNotFoundError` ở `scope_fetched_payload`, đường dẫn `.../provider/*.nc`, có
thể xảy ra khi run cũ còn XCom fetch thành công nhưng payload staging đã mất.
Trạng thái task `success` không bảo đảm file tạm vẫn tồn tại sau dọn disk hoặc
khôi phục môi trường. Không kết luận provider corrupt hoặc thiếu dữ liệu Raw chỉ
qua lỗi này; phải kiểm tra file/các cache đã verify.

Nếu không còn cache hợp lệ, pause tạm source để tránh retry đua, chờ task đang
chạy kết thúc. Trong đúng run/map index bị lỗi, clear `fetch_missing_or_revised`
và `scope_fetched_payload` tương ứng, cùng `commit_fetch_attempts` để ghi lại
kết quả tải mới. Nếu downstream đã failed/upstream_failed thì clear đúng các task
phụ thuộc cần phục hồi. Giữ các instance crop/parse đã thành công; không clear
cả run hoặc đổi plan/grid đã pin chỉ để xử lý hai file mất. Unpause để tiếp tục.
Không chạy cleanup staging thủ công trong khi run chưa xong.

Ca đã xử lý 10/11/2026: run ERA5 `scheduled__2026-10-03T02:43:00+00:00`, map 1/2
thiếu provider NetCDF tháng 08/2024 và 09/2024. Đã reset đúng hai fetch, hai crop
và fetch-audit tổng hợp; 10 crop thành công được giữ nguyên. Chưa được xem là
hoàn tất cho tới khi fetch/crop và downstream publish/audit thực sự thành công.

## 10. Registry ERA5 trùng dataset giữa hai stream

Nếu `register_dynamic_registry` lỗi `conflicting immutable Meta registry entry:
source_registry`, kiểm tra payload trước khi sửa bảng. Ca 10/11/2026: stream
`hourly_reanalysis` và `hourly_recent` đều dùng `reanalysis-era5-land`; code cũ
nối hai lần tên dataset, không khớp bản registry cũ chỉ có một tên. Đã sửa payload
đăng ký thành danh sách product unique, sorted. Không sửa tính bất biến registry,
không đổi source_version hoặc ghi đè bản ghi nguồn. Trường dataset mới vẫn giữ
đủ các product khác nhau nếu source thực sự có nhiều product.

Đã kiểm chứng đăng ký trên catalog thật trả source_snapshot=0/dataset_snapshot=0
(reuse bản cũ), 916 test pass. Bản sửa đã được áp dụng nguyên tử vào runtime các
service Airflow, không restart GSMaP đang chạy; image cũng đã build để giữ thay
đổi khi recreate sau này.

Theo lựa chọn người dùng, run thường mới `scheduled__2026-11-10T02:43:00+00:00`
chưa fetch được chốt failed để nhường slot repair. Run cũ tháng 10 đã success;
12 object bổ sung làm phạm vi Raw ERA5 tăng tới `2025-07-01T00:00:00Z`, tổng 68
object available. Trạng thái trước khi chốt lưu ở
`staging/repairs/era5-scheduled-run-before-close-20261110.json`; không xóa dữ liệu.

## 11. Audit lịch sử ERA5 bị OOM khi mở campaign

Ca 10/11/2026: CLI exit 137, cgroup scheduler báo `oom_kill`; initial audit gom
cell-index evidence của hàng chục object tháng vào Python gây vượt giới hạn
1280 MiB. Chỉ đổi Arrow sang streaming vẫn chưa đủ nếu giữ toàn bộ lịch sử trong
một lần audit. Không tăng limit hoặc reset campaign để khắc phục lỗi này.

Đã sửa hai lớp: reader dùng RecordBatchReader, decode tối đa 512 dòng/lượt và
chia sẻ tuple cell indices trùng nhau; campaign ERA5 audit lần lượt từng
acquisition window (kèm predecessor cần kiểm), dừng ở window cần repair đầu tiên.
Chỉ dữ liệu đúng batch đi tiếp, vẫn pin snapshot và kiểm actual cell/time/variable,
không hạ DQ. Nếu mọi window đều đã hoàn tất, audit tuần tự chứng minh điều đó
trước khi chuyển campaign completed. Plan từng batch vẫn bất biến theo checksum.

920 tests passed/1 skipped; code đã cập nhật vào runtime Airflow và image build,
không recreate GSMaP đang chạy. Campaign ERA5
`d00550bd35c846ea9d39531e6572b714` cho `2020-01-01 → 2025-07-01`, limit 1 đã mở
thành công và có run `coverage_repair__d00550bd35c846ea9d39531e6572b714__000000`.
Đây là bắt đầu repair toàn phạm vi, chưa có nghĩa mọi tháng đã được repair xong.

## Worklist GSMaP — chuẩn bị danh sách một lần, chạy theo batch

Cơ chế này được chọn tường minh bằng CLI, không tự thay campaign cursor hiện có.
Sau khi image chứa code worklist đã được build và container được cập nhật tại
ranh giới an toàn, campaign mới dùng `--repair-strategy worklist-v1`:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2022-12-16T00:00:00Z \
  --limit 168 --repair-strategy worklist-v1 --prepare-only
```

Lệnh trên dành cho campaign mới. Nếu đang có campaign cùng nguồn chưa hoàn tất,
phải giữ bounds/limit gốc; không dùng lệnh mới để thay request của campaign cũ.
Với campaign cũ có request `limit=24`, yêu cầu chuyển tại ranh giới batch bằng:

```bash
docker compose exec airflow-scheduler \
  flashflood-data start-weather-coverage-repair \
  --root /opt/flashflood --source gsmap_standard \
  --start 2020-01-01T00:00:00Z --end 2022-12-16T00:00:00Z \
  --limit 24 --next-batch-limit 168 --migrate-to-worklist --prepare-only
```

`--prepare-only` không trigger hoặc unpause. Migration chỉ được yêu cầu, không
sửa batch đã lập plan. Batch cũ phải được xác minh thành công trước khi campaign
chuyển mode; không clear/reset batch chỉ để chuyển nhanh hơn. Không xóa
control/manifest khi preparation chậm hoặc bị lỗi.

Preparation có checkpoint, đọc metadata/evidence theo snapshot đã pin và chunk
có giới hạn. Nó ghi danh sách việc cần làm trong thư mục campaign/worklist-v1.
Không tải toàn bộ Raw/provider để lập danh sách. Mỗi batch có receipt riêng sau
khi Bronze và publication proof đủ; offset không phải bằng chứng hoàn tất.
Crash sau commit nhưng trước receipt sẽ được xác minh lại khi retry.

Đối soát cuối đọc snapshot mới theo chunk; nếu phát hiện window chưa đủ sẽ tạo
generation bổ sung thay vì sửa danh sách đã ký. Chỉ `completed` khi không còn
thiếu/unknown. ERA5/IFS tiếp tục cơ chế cũ trong đợt triển khai này.

Build/recreate phải thực hiện khi không có task đang chạy; chưa có số đo thực tế
của cả campaign worklist thì không dùng số đo audit 168 window của cơ chế cursor
để tuyên bố tốc độ toàn campaign mới.

**Checkpoint rollout 16/11/2026:** image và ba service Airflow đã cập nhật;
campaign `07f992841f8c4be2b2360ad46d2976a1` ở sequence 47, request limit 24,
plan batch 168 giữ nguyên, `migration_pending=true`. DAG vẫn paused. Khi unpause
`gsmap_standard_ingest`, batch 47 tiếp tục theo plan đã có; continuation xác minh
xong mới lập worklist. Bước preparation một lần có thể lâu và có checkpoint;
không nhầm thời gian này với việc đọc queue cho mỗi batch sau đó. ERA5 giữ pause
và cơ chế cũ. Backup control/plan trước rollout:
`dataset/lakehouse/staging/repairs/worklist-before-20261116T102505Z/`.
