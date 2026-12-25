# Nhật ký tối ưu hiệu năng pipeline

File này ghi lại nút thắt, thay đổi và kết quả đo của từng DAG. Khi tối ưu DAG khác, thêm một
mục mới theo mẫu ở cuối file. Các số đo là quan sát trên môi trường local và run được nêu rõ,
không phải cam kết thời gian cho mọi máy hoặc mọi tập dữ liệu.

## `pdir_now_ingest` — một giờ dữ liệu mất 11 phút, 11/12/2026

Run `scheduled__2026-12-11T11:20:00+00:00` thành công sau **11 phút 08 giây**.
Run tải một file cho cửa sổ `10:00–11:00 UTC`, ghi `1` raster slice Bronze
và phát sự kiện cho Silver. Các task trên đường chạy chính gần như bắt đầu
ngay sau khi được đưa vào hàng đợi Airflow.

| Bước | Thời gian |
| --- | ---: |
| `landing_raw.check_source_grid` | 30 giây |
| `landing_raw.fetch_missing_or_revised` | 14 giây |
| `landing_raw.scope_fetched_payload` | 4 giây |
| `landing_raw.register_raw_and_meta` | 49 giây |
| `bronze.discover_unparsed_batches` | 29 giây |
| `bronze.parse_bronze` | 421 giây |
| ↳ Parse raster / commit dữ liệu Bronze | 0,008 / 7,397 giây |
| ↳ Audit lifecycle sau commit | **294,603 giây** |
| `bronze.emit_bronze_change` | 24 giây |
| `expire_transient_raw` | 23 giây, không có object cần xóa |

Sau khi ghi Bronze, `mark_bronze_evidence_many` cập nhật một dòng
`meta.object_lifecycle` để gắn snapshot, DQ và lineage. Lần ghi này xóa đúng
một file cũ và thêm một file mới. Snapshot trước cập nhật
`3647018247451919181` có **1.117 manifest, 1.117 data file và 32.984 dòng**,
không partition. Lọc đúng `object_id` vẫn lập kế hoạch đọc 391 file với
25.533 record ứng viên. Predicate trả đúng một dòng. Probe trên snapshot
đó mất 2,36 giây lập kế hoạch và 3,03 giây lấy dòng. Khi mô phỏng chỉ đọc
391 file ứng viên theo từng file, chỉ một file có đúng object và lượt đọc
mất 2,42 giây. Probe này xác nhận phạm vi đọc rộng nhưng chưa tái hiện được
294,6 giây của lần upsert thật. Phase cần đo tách tiếp là scan lần hai,
chuẩn bị overwrite và commit catalog.

Sự kiện Bronze phát lúc `11:30:24 UTC`. Run Silver tương ứng bắt đầu lập
kế hoạch lúc `11:32:42 UTC` và ghi xong lúc `11:36:37 UTC`, tức khoảng
**6 phút 13 giây sau sự kiện**. Đây là DAG riêng. Số đo 11 phút ở trên tính
đến lúc PDIR kết thúc. Lượt kiểm tra này giữ cấu hình và code DAG hiện tại.

## `gsmap_standard_ingest` — cập nhật 28/10/2026

**Run dùng để đo:** `scheduled__2026-10-27T06:27:00+00:00`. Cấu hình run cho phép tối đa 2.160
object giờ; Raw/Meta xử lý 24 object/task, Bronze xử lý 96 object/task. Các số dưới đây là trung
vị `total_seconds` và `phase_seconds` từ hai log `weather_raw_publish_timings` và
`weather_bronze_phase_timings`. Nhóm trước/sau thuộc cùng run nhưng chạy với hai phiên bản code;
tải hệ thống có thể khác nhau giữa hai thời điểm.

| Task và chỉ số | Trước | Sau | Mẫu trước/sau |
| --- | ---: | ---: | ---: |
| `landing_raw.register_raw_and_meta`: toàn task | 158,4 giây | 17,5 giây | 12 / 53 task |
| ↳ `attempts_commit` | 140,9 giây | 4,5 giây | 12 / 53 task |
| `bronze.parse_bronze`: toàn task | 352,5 giây | 126,9 giây | 14 / 4 task |
| ↳ `audit_lifecycle_evidence` | 316,0 giây | 84,2 giây | 14 / 4 task |

### 1. Raw/Meta: ghi đè `meta.ingest_attempts` ở mỗi batch

- **Nguyên nhân:** `commit_fetch_attempts` đã ghi kết quả tải thành công với trạng thái `running`.
  Sau đó mỗi task `register_raw_and_meta` đổi 24 dòng của mình thành `succeeded`, khiến Iceberg
  phải overwrite các dòng đã có. Đo phase cho thấy `attempts_commit` chiếm phần lớn thời gian.
- **Đã sửa:** fetch thành công được chốt `succeeded` trước khi commit audit tập trung. Khi publish
  Raw gặp attempt `succeeded` cùng request fingerprint, upsert giữ nguyên dòng hiện có; bằng chứng
  publish nằm ở `meta.source_objects` và lifecycle. Nếu publish thất bại, attempt vẫn có thể được
  cập nhật thành `failed`. Batch dùng bộ lọc theo danh sách `asset_id`, thay vì OR từng khóa bốn cột.
- **Run đang dở:** 1.272 attempt còn `running` của đúng run trên được cập nhật trong một commit sau
  khi xác nhận cả 90 task fetch và 90 task scope thành công; tổng 2.160 attempt của run được kiểm
  tra lại. Nhờ đó các batch Raw/Meta còn lại của run cũ cũng dùng đường ghi nhanh.
- **Đọc lifecycle:** `register_many` tra các `object_id` trong một batch, rồi ghi một commit,
  tránh đọc riêng từng object trước khi đăng ký Raw.
- **Code:** `pipelines/weather_ingest/{airflow,fetch_audit,landing,lifecycle}.py` và
  `storage/iceberg_tables.py` dưới `src/flashflood_data/`.

### 2. Bronze: đọc lifecycle từng object trước khi ghi batch

- **Nguyên nhân:** `mark_bronze_evidence_many` đã ghi 96 object trong một commit nhưng vẫn gọi
  `_load` cho từng object. Đo phase cho thấy audit lifecycle mất trung vị 316 giây/task; phần parse
  raster của các batch này chỉ khoảng 0,1 giây.
- **Đã sửa:** đọc 96 `object_id` bằng một truy vấn batch, kiểm tra object thiếu, trùng, hết hạn và
  trạng thái quality trong bộ nhớ, rồi ghi evidence bằng một commit. Điều kiện chuyển trạng thái
  lifecycle của từng object được giữ nguyên.
- **Code:** `src/flashflood_data/pipelines/weather_ingest/lifecycle.py`; phase timing được ghi bởi
  `src/flashflood_data/pipelines/weather_ingest/bronze.py`.

### Các thay đổi hỗ trợ và giới hạn còn lại

- Fetch GSMaP Standard gom 24 giờ/task và tái sử dụng một FTP session trong task; pool fetch có
  bốn slot. Raw/Meta và Bronze dùng writer pool một slot để tránh các commit Iceberg xung đột.
- Bronze gom 96 object/task, tạo một snapshot cho batch nhưng giữ DQ, lineage và lifecycle theo
  từng `object_id`. Log đo riêng inventory, tải Raw, checksum, parse, quality, commit Bronze và
  từng phần audit. **Chưa có phép đo tách riêng** tác động của việc gom batch hoặc tái sử dụng FTP
  session, nên không quy mức giảm trong bảng cho các thay đổi này.
- `audit_lifecycle_evidence` vẫn mất trung vị 84,2 giây/task sau khi bỏ đọc từng object. Phần ghi
  đè lifecycle trong Iceberg và các audit khác còn cần phân tích nếu tiếp tục tối ưu. Cỡ mẫu
  Bronze sau sửa hiện là bốn task; cần đo thêm ở các run tiếp theo.

## `silver_weather_aggregation` — cập nhật 07/11/2026

**Phạm vi kiểm chứng:** snapshot Bronze `2428879406265105875` có khoảng 303 nghìn
raster slice, trải trên 55 tháng; basin Silver có 179 basin. Đã smoke riêng tháng
01 và 02/2020, chưa benchmark toàn bộ backfill.

| Quan sát trên local | Kết quả |
| --- | --- |
| Chạy toàn bộ snapshot trong một Spark application | Chưa hoàn tất; dừng khi shuffle `/tmp` của worker lên khoảng 11 GB |
| Checkpoint normalized của toàn snapshot | Khoảng 471 MB |
| Checkpoint normalized batch 01/2020 | Khoảng 7 MB |
| Batch 01/2020 | Publish 1.065.229 dòng, 2 file Iceberg |
| Batch 02/2020, MERGE vào bảng đã có tháng 01 | 132,52 giây; thêm 996.672 dòng, tổng bảng 2.061.901 dòng/4 file |
| Chạy lại 02/2020 bằng v2 sửa revision đầu tháng | 133,44 giây; vẫn 2.061.901 dòng và 2.061.901 business key khác nhau |
| Tái sử dụng manifest tháng 02 trong cùng build v2 | 0,003 giây; không submit Spark |
| Tìm danh sách tháng, chỉ đọc cột `valid_time` của snapshot pin | 7,15 giây trong lần đo 06/11 |

Hai phép đo checkpoint dùng phạm vi khác nhau để cho thấy giới hạn tài nguyên
của batch. Không suy ra hệ số tăng tốc toàn pipeline từ các số này.

### Nguyên nhân và bản sửa

- **MERGE trọng số không lập được plan:** frame nguồn anti-join chính bảng target
  Iceberg, gây `No plan for TableReference`. Materialize tập trọng số còn thiếu
  trước MERGE để cắt dependency đọc target trong source plan.
- **DQ coverage lỗi do làm tròn:** tổng trọng số có thể là `1.0000000000006783`.
  Chặn giá trị coverage xuất ra ở 1; phép tính trung bình vẫn chia tổng trọng số
  thực. Cờ `weight_sum_exceeds_one` giữ khả năng phát hiện sai lệch vượt tolerance.
- **Driver hết heap khi lập plan ERA5:** self-join giờ trước làm plan MERGE mở
  rộng. Materialize normalized slice trước aggregation bằng reliable checkpoint
  trên thư mục driver và worker cùng mount. `localCheckpoint` từng làm mất block
  khi executor rời, nên không dùng nó cho normalized weather.
- **Toàn snapshot tạo shuffle quá lớn:** thay một application toàn bảng bằng
  application theo tháng. Source scan đọc tháng đó và thêm một giờ trước tháng
  để ERA5 vẫn tính được increment lúc 00 UTC ngày đầu tháng. Checkpoint được dọn
  khi application kết thúc bình thường.
- **Retry phải tính lại phần đã xong:** mỗi tháng có manifest sau khi publish,
  identity gắn với build signature và tháng. Runtime kiểm tra manifest rồi bỏ qua
  application đã hoàn tất trong cùng build. Nếu commit xong nhưng chưa có manifest,
  retry vẫn MERGE bằng business key để không tạo dòng trùng.
- **ERA5 đầu tháng null dù Bronze có giờ trước:** `source_revision` là hash
  checksum file, nên mẫu 23 UTC tháng trước và 00 UTC tháng sau có revision khác
  nhau. Join cũ yêu cầu bằng nhau làm mất predecessor. Bản v2 cho phép khác
  revision giữa hai cycle tại 00 UTC ngày đầu tháng; cùng cycle vẫn phải khớp
  revision. Build signature có algorithm version v2 để không tái sử dụng manifest
  v1. Regression Spark đã tái hiện lỗi trước sửa và xác nhận sai phân đúng sau sửa.
- **Khó thấy tiến độ trong một task Airflow:** log bắt đầu/kết thúc từng batch có
  `batch_month`, `reused`, `total_seconds` và output snapshot. Gateway giữ traceback
  gốc khi Spark lỗi, kể cả khi phần log sau traceback dài hơn giới hạn tail.

### Kiểm chứng và giới hạn

Unit/contract/integration test kiểm tra chọn tháng, giữ predecessor ERA5, DQ,
manifest, audit, retry giữa hai tháng và skip cùng build đã thành công. Smoke
Spark/Polaris/MinIO đã publish hai tháng. Airflow image được rebuild để nhận code mới.
Scan sau hai tháng thấy 2.061.901 business key khác nhau, không có key null và
coverage trong [0, 1]. Số đo 132,52 giây ở trên thuộc bản trước sửa revision;
batch v2 đo riêng được 133,44 giây. Tại 00 UTC 01/02, cả precipitation, surface
runoff và subsurface runoff có giá trị cho 178/179 basin sau sửa; không tăng số
dòng khi MERGE lại. Regression fixture Spark kiểm tra phép trừ có giá trị đúng
và chặn predecessor khác revision trong cùng cycle.

Runtime vẫn xét mọi tháng khi input snapshot/config đổi; chưa có dirty-window
discovery. Tại thời điểm smoke hai tháng, publisher MERGE còn quét target ngày càng lớn;
bản sửa giới hạn target theo tháng được ghi riêng bên dưới. Chưa đo tổng
thời gian 55 tháng và chưa khẳng định toàn bộ backfill đạt hiệu năng tương tự.
Meta chỉ ghi run thành công sau khi mọi tháng trong plan hoàn tất; dữ liệu các
tháng đã commit có thể đọc được trước thời điểm đó.

### Policy ưu tiên GSMaP — algorithm v3, 07/11/2026

Silver chỉ giữ ERA5 precipitation làm fallback khi không có GSMaP hợp lệ cho
cùng basin/version/window/layer/unit/value kind. Giá trị 0 mm vẫn hợp lệ; null,
âm, NaN/vô cực hoặc coverage dưới ngưỡng không loại ERA5. NOW và Standard cùng
window vẫn là hai quan sát riêng; IFS, runoff và soil moisture được giữ nguyên.

`preference.py` chọn các dòng được publish và tạo danh sách business key ERA5
dư. Application publish trước, rồi MERGE DELETE theo danh sách đã checkpoint,
giới hạn trong tháng hiện tại. Manifest và output snapshot được ghi sau cleanup;
ngắt giữa hai commit có thể còn ERA5 dư tạm thời, retry tiếp tục dọn. Không expire
snapshot và không xóa dữ liệu Raw/Bronze trong bước này.

Trong lần thử đầu, lọc nguồn trực tiếp trên aggregation/DQ lazy gây assertion
`weather unit is not canonical`, dù kiểm tra đơn vị và DQ trên cùng dữ liệu đã
qua. Chẩn đoán chỉ đọc ba giờ tái hiện lỗi; materialize accepted rows trước lọc
nguồn thì qua. Bản sửa thêm reliable checkpoint ở ranh giới DQ → source policy,
và checkpoint sau lọc để cắt dependency đọc target trước MERGE. Fixture Spark
trên bảng tạm đã tái hiện lỗi trước sửa và qua với luồng aggregate/DQ/publish
sau sửa, đồng thời kiểm tra late arrival và cleanup idempotent.

Lần chuyển đổi dữ liệu đã có dùng job audit riêng
`silver_weather_preference_migration`, chỉ xét các tháng đang có trong Silver;
không đánh dấu toàn bộ backfill của `silver_weather_aggregation` đã thành công.
Baseline trước đổi policy có 257.760 dòng mưa ERA5 trong tổng 2.061.901 dòng;
preview độc lập bằng PyArrow xác định 256.142 dòng có GSMaP hợp lệ thay thế.

Kết quả chuyển đổi thực tế:

| Phạm vi | Thời gian | Kết quả |
| --- | ---: | --- |
| 01/2020 | 145,56 giây | Dọn 132.254 dòng mưa ERA5 dư |
| 02/2020 | 131,51 giây | Dọn 123.888 dòng mưa ERA5 dư |
| Tổng bảng sau chuyển đổi | — | 1.805.759 dòng, gồm 1.618 dòng mưa ERA5 fallback |

PyArrow kiểm tra lại với snapshot trước chuyển đổi: không có business key trùng,
không còn ERA5 precipitation bị GSMaP hợp lệ phủ trùng, tập khóa fallback khớp
hoàn toàn với tập mong đợi. Số dòng GSMaP vẫn 257.581; soil moisture 1.031.040;
surface và subsurface runoff mỗi biến 257.760. Migration run
`silver-gsmap-migration-5d5d34721503e8b940cf4995` có audit
`succeeded_with_warning` và `retry_count=1`; warning do coverage, không có fatal DQ.

Rà soát còn bổ sung việc loại dòng GSMaP cũ sắp bị ghi đè khỏi tập chọn nguồn.
Nếu kết quả tính lại cùng business key trở thành null/coverage thấp, bản hợp lệ
cũ không được làm mất ERA5 fallback. Fixture Spark tái hiện trước sửa và kiểm tra
selection, publish, cleanup, replay sau sửa. Các snapshot cũ vẫn được giữ; số dòng
hiện hành giảm không đồng nghĩa đã giải phóng toàn bộ dung lượng lịch sử.

### Tháng xử lý càng về sau càng chậm — 07/11/2026

Run `manual__2026-11-07T11:05:55.785057+00:00` cho thấy tổng thời gian application
tăng theo lượng dữ liệu đã publish, dù mỗi application vẫn chỉ xử lý một tháng:

| Tháng | Tổng thời gian trước sửa |
| --- | ---: |
| 03/2020 | 113,75 giây |
| 09/2020 | 172,98 giây |
| 07/2021 | 288,48 giây |
| 10/2021 | 327,12 giây |
| 11/2021 | 321,00 giây |

**Nguyên nhân xác nhận từ code và metadata:** `silver.basin_weather_value` chưa có
partition. `_change_count` và `MERGE` của shared publisher chỉ join bằng hash,
chưa có điều kiện thời gian trên target. Vì vậy source giới hạn một tháng nhưng
hai bước này không có điều kiện tháng để loại file của các tháng khác.
Tại một snapshot đã đo, toàn bảng có 66 file/932,42 MB, còn bộ lọc 07/2021 chọn
3 file/47,81 MB theo metadata Iceberg. Đây là phạm vi file có thể loại bỏ,
không phải phép đo số byte thực đọc hoặc hệ số tăng tốc application.

**Bản sửa:** `shared/spark/publish.py` thêm `TimestampMergeScope` tùy chọn, dùng
cùng khoảng UTC nửa mở cho change detection và MERGE. Publisher kiểm tra mọi
dòng source thuộc khoảng đó trước khi ghi; cột thời gian phải nằm trong khóa
MERGE. Weather truyền `valid_time` của tháng và dùng khóa vật lý
`(business_key_hash, valid_time)`; business key logic vẫn là hash đã bao gồm thời
gian. Các pipeline không truyền scope giữ hành vi cũ. Preference/cleanup đã có
bộ lọc tháng, không đổi chính sách chọn nguồn, schema hay algorithm version v3.

**Kiểm chứng:** 86 unit/contract/integration test qua; Ruff qua. Fixture Spark với
Iceberg tạm xác nhận bounded MERGE giữ nguyên tháng khác, replay không sinh
trùng, source ngoài tháng bị chặn trước commit, và policy GSMaP vẫn đúng. Fixture
qua với driver heap 512 MB; lần chạy heap 1 GB trước đó bị Docker OOM. Máy local
đồng thời dùng gần 8 GB swap, có swap-in/out và I/O wait khoảng 59–61%, nên áp lực
bộ nhớ/đĩa cũng góp phần làm chậm. Chưa xác định toàn bộ nguồn tiêu thụ RAM trên host.

Hai file source được thay nguyên tử lúc khoảng 12:23:48 UTC, publisher trước rồi
weather caller. Không restart DAG/application đang chạy; tháng 12/2021 đã khởi
động trước mốc này nên vẫn dùng code cũ. Application mới đọc source qua bind mount.
Hash hai file nhìn từ container gateway đã khớp source host.

**Số đo sau sửa trong cùng run**, lấy từ log `weather_silver_batch_finished`:

| Tháng | Tổng thời gian | Bản code |
| --- | ---: | --- |
| 12/2021 | 329,01 giây | Cũ, application đã nạp trước cập nhật |
| 01/2022 | 104,20 giây | Có scope tháng |
| 02/2022 | 91,67 giây | Có scope tháng |
| 03/2022 | 93,31 giây | Có scope tháng |
| 04/2022 | 90,94 giây | Có scope tháng |
| 05/2022 | 99,85 giây | Có scope tháng |
| 06/2022 | 110,42 giây | Có scope tháng |

Sáu application mới hoàn tất trong khoảng 91–110 giây/tháng, so với 321–329 giây
của ba tháng ngay trước sửa. Đây là so sánh các tháng khác nhau trong cùng run,
không phải benchmark A/B trên cùng input; không suy ra mức tăng tốc cố định cho
cả 55 tháng. Run tiếp tục bình thường; toàn bộ backfill chưa hoàn tất tại thời
điểm ghi nhận. Không đổi partition hay expire snapshot trong bản sửa này.

## Weather coverage repair — 08/11/2026

Pilot sửa AOI GSMaP chỉ một giờ nhưng nhánh retry ban đầu gọi lookup Bronze cho
mọi object của nguồn. Đã lọc candidate metadata theo window, stream, product,
version, cycle, semantic options và scope trước khi đọc cell evidence. Khi không
có action, không gọi inventory/evidence lookup. Test xác nhận danh sách object ID
truyền xuống query chỉ gồm candidate của batch.

Pilot sau sửa: grid đã có mất 6,22 giây, plan retry mất thêm 19,72 giây và trả về
0 object cần fetch. Vì lần trước đã commit Bronze nhưng audit lỗi khóa DQ, retry
chủ động parse/audit cùng object; replay sau thành công trả `missing=0`,
`reparse=[]`. Đây là phép đo một object trên catalog hiện có, không phải benchmark
A/B hoặc cam kết thời gian mỗi timestamp trong batch lớn.

Metrics của lần recovery ghi `parse=0,002s`, `bronze_commit=3,141s`,
`audit_quality_results=2,749s`, `audit_lineage_edges=2,651s`,
`audit_snapshot_ref=16,070s`, `audit_lifecycle_evidence=109,679s`.
Tổng pilot recovery và replay là 220,65 giây. Nút thắt lifecycle còn tồn tại;
không kết luận toàn pipeline đã nhanh chỉ vì lookup đã được thu hẹp. Đợt này
không expire snapshot hoặc rewrite toàn bảng lifecycle để che chi phí còn lại.

Pilot cũng phát hiện hai check readability/required variables dùng cùng khóa
rule DQ. Đã tách `object_required_variables`; skip repair nay đòi đủ cell/time/
variable **và** bằng chứng publish thành công. Có dữ liệu nhưng audit chưa xong
sẽ hoàn tất lại audit bằng Raw hiện có, không tải provider lần nữa.

## GSMaP Standard coverage repair — 15/11/2026

**Baseline thực tế:** ba run campaign sequence 30/31/32, cùng giới hạn 24 object/run:

| Task | Sequence 30 | Sequence 31 | Sequence 32 |
| --- | ---: | ---: | ---: |
| `continue_weather_repair` | 559,57 s | 512,05 s | 490,78 s |
| `parse_bronze` | 179,41 s | 197,00 s | 191,50 s |
| `fetch_missing_or_revised` | 97,68 s | 50,33 s | 85,26 s |
| Toàn run | 15,79 phút | 14,69 phút | 14,71 phút |

Nút thắt chính: mỗi continuation audit lại toàn phạm vi đã ingest từ 2020 đến
12/2022 (25.920 window gốc), gồm đọc cell evidence Bronze và lifecycle. Lọc window
bằng membership trên list cũng lặp nhiều lần. Chỉ tăng task song song không giải
quyết bước điều phối này.

**Thay đổi:**

- `pipelines/weather_ingest/repair_campaign.py`: lưu `audit_cursor` vào control và
  plan có checksum. Chỉ tiến qua prefix có đủ evidence; audit batch chưa xác minh
  theo execution limit. Continuation vẫn chứng minh batch vừa xử lý trước khi tiến.
- Cuối campaign vẫn đối soát toàn bộ inventory gốc; window thiếu/mất evidence sẽ
  block hoặc mở batch sửa tiếp. Full audit chỉ enrich Raw/cache cho số action có
  thể thực thi trong batch, tránh tải/index đồng loạt tất cả Raw bị lỗi.
- `runtime.py`: eligibility dùng set; đọc Bronze/lifecycle theo candidate của
  batch; GSMaP cap 168 object, ERA5 vẫn 1, IFS vẫn 24.
- `cli/commands/weather_repair.py`: thêm `--next-batch-limit`. Campaign mới có
  thể chọn `--limit 168`; default vẫn 24. Campaign gốc 24 dùng `--limit 24
  --next-batch-limit 168` để tăng batch tương lai, không viết lại plan hay request.
- Pools vẫn một writer mỗi bảng; fetch gom 24 object/task (tối đa 4 slot), Bronze
  gom 96 object/task. Với 168 object Standard, thông thường có 7 task fetch và
  2 task parse, thay vì 7 lượt DAG giới hạn 24. Không đổi phép tính dữ liệu/DQ.

**Rollout:** build image Airflow, recreate ba service khi không có task
running/queued, giữ GSMaP/ERA5 paused. Campaign
`07f992841f8c4be2b2360ad46d2976a1` vẫn sequence 35, request limit 24; chỉ lưu
`next_object_limit=168`. Plan `000035.json` giữ SHA-256
`e515f099df39ca0a3b26e7d93228434f3606cd25bb449b7d377000222095caf1`;
batch 35 vẫn chạy 24, batch chưa chuẩn bị tiếp theo dùng 168. Backup trước thay đổi:
`dataset/lakehouse/staging/repairs/gsmap-perf-before-20261115T132552Z/`.
Không unpause/trigger thêm run, không xóa dữ liệu, không đổi phạm vi campaign.

**Kiểm chứng:** toàn bộ suite 1.001 passed, 2 skipped; có một warning NumPy đã có
ở test subset. Ruff và review đã qua. Có test legacy plan, pilot limit 1, retry,
crash giữa plan/control, missing evidence, final reconciliation và cap enrichment.
Đo chỉ đọc 168 window tiếp theo (prefix sau plan hiện tại: 867): tổng **21,573 s**;
`_coverage_evidence` 4,973 s, `_provider_cache_evidence` 4,036 s; metadata đã audit
168 object, lập 168 action, chưa thực thi download/publish. Evidence tại
`dataset/qa/gsmap_repair_performance_20261115.json`. Ba container có hash source
khớp host, không có DAG import error và vẫn paused. So sánh này khác phạm vi với
toàn task continuation baseline; chưa có số đo toàn run 168 object sau sửa nên
chưa kết luận hệ số tăng tốc hoặc thời gian hoàn tất toàn campaign.

## GSMaP repair worklist — 16/11/2026

Bản kế tiếp tách audit chuẩn bị khỏi dispatch batch. Danh sách cần xử lý được
lưu thành segment có checksum trên shared staging; mỗi batch có receipt sau khi
xác minh Bronze/publication, không dùng offset làm bằng chứng hoàn tất. Campaign
legacy chỉ chuyển ở ranh giới batch khi có yêu cầu migration tường minh.

Phạm vi tối ưu là discovery và lập danh sách thiếu lặp lại. Fetch, scope, parser,
Iceberg writer và quy tắc DQ giữ nguyên. Audit cuối vẫn đối soát toàn phạm vi theo
chunk và tạo generation bổ sung khi phát hiện thiếu. Snapshot chuẩn bị được pin
riêng từng bảng; không coi metadata nhiều bảng là transaction xuyên bảng.

Các phase cần đo: `preparation`, `batch_precheck`, `fetch`, `register_raw_and_meta`,
`parse_bronze`, `batch_proof`, `receipt_commit`, `continuation`, `reconciliation`.
Không dùng số đo 21,573 giây của audit cursor trước đó làm số đo worklist mới.
Kiểm chứng: full suite **1.051 passed, 2 skipped**, một warning NumPy có sẵn;
Ruff và independent review qua. Test integration chạy ba batch với actual local
SQL/Iceberg publication rows, receipt/replay/đối soát, cho cả config Standard và
NOW. Đây là dữ liệu tổng hợp, không phải benchmark tải/parse provider.

Pilot catalog thật: audit sáu window đầu ngày 01/01/2020 mất **27,661 giây**,
đủ sáu window, pending 0, không tải payload và không ghi Raw/Bronze. Control
pilot nằm riêng ở `staging/repairs/worklist-readonly-pilot-20261116/`, không thay
production campaign. Đây là đo chuẩn bị trên phạm vi nhỏ, bao gồm overhead đọc
inventory; không ngoại suy tuyến tính theo số window.

Đã build/recreate ba service Airflow khi không có task chạy, hash code khớp host,
không lỗi import; GSMaP/ERA5 vẫn paused. Campaign thật vẫn giữ ID và sequence 47,
request limit 24, batch limit 168; plan 47 giữ checksum cũ. Đã lưu
`migration_pending=true`: sau khi batch 47 có proof thành công mới chuẩn bị
worklist và chuyển mode. Chưa chuyển mode/trigger/unpause hoặc chạy toàn queue.
Evidence: `dataset/qa/weather_repair_worklist_20261116.json`.
Chưa có benchmark toàn campaign worklist trên dữ liệu thực tế ở mục này.

## GSMaP worklist — số đo production sau chuyển mode, 16/11/2026

Worklist chuyển thành công sau batch47; batch48–50 success, batch51 đang chạy
ở lần kiểm tra. Queue generation0 ban đầu23.037 mục, offset504 xác nhận ba batch
168 mục đã hoàn tất. Control error null. Không can thiệp run đang chạy.

So cùng batch limit168 (khác window, không phải A/B cùng input):

| Nhóm | Run | Tổng run | Continuation |
| --- | --- | --- | --- |
| Cursor trước worklist |43/44/45|849/839/833 s|54,7/57,1/56,1 s|
| Worklist |48/49/50|862/900/890 s|62,9/61,1/68,1 s|

Trung bình tổng run14,01 phút trước và14,73 phút sau: **chưa thấy tăng tốc**,
sau cao hơn khoảng5,2% trên các mẫu này. Không quy chênh lệch hoàn toàn cho code
vì input/window/catalog/network khác nhau. Chuẩn bị worklist lần đầu647,913 s
(~10,8 phút), thực hiện một lần trong continuation batch47. Không dùng tổng elapsed
batch47 làm benchmark vì run này còn bị pause/recreate trong quá trình triển khai.

Nút thắt đo được tại batch50: hai parse task96 và72 objects, tổng phase204,401 và
213,022 s. Parse payload chỉ0,075 và0,060 s; downloadRaw0,138 và0,115 s; commit
Bronze4,969 và4,701 s. **audit_lifecycle_evidence153,363 và160,247 s**,
khoảng75% thời gian nội bộ hai task, là điểm cần tối ưu tiếp. Task span parse toàn
batch423,5 s (~7,1 phút), Raw/meta178,2 s (~3 phút), fetch span112,4 s (~1,9 phút).
Các span có thể overlap, không cộng máy móc để suy total.

Worklist đã loại discovery lặp nhưng vẫn xác minh current batch và resolve Raw/cache
của batch tiếp; continuation thực tế vẫn khoảng1 phút. Thành quả thông lượng do
24→168 object/run ở đợt trước không được gán cho worklist mới.

Evidence: `dataset/qa/gsmap_worklist_performance_observed_20261116.json` và Airflow
logs batch47–50. Chỉ đo/ghi nhận, chưa sửa code hoặc restart task trong lượt này.

## Lifecycle audit — đọc code và probe chỉ đọc 16/11/2026

`mark_bronze_evidence_many` đã batch một commit, không phải96commit. Nó đọc trạng
thái hiện có bằng object IDs, cập nhật snapshot/quality/lineage/checked_at rồi gọi
upsert. `_upsert_keyed_rows` đọc lại keys và dùng `table.overwrite` khi row thay đổi.

Probe tại snapshot2877843403390006817: lấy96IDs từ receipt batch50, tổng898 data
files; predicateIn(object_id) lập kế hoạch554 files chứa29.132 records (toàn bảng
29.476 records). Đây là số records của các file được chọn, không phải số rows
thực tế đã decode hoặc tổng byte đọc. Query trả đúng96rows, không lỗi lọc.
Plan metadata2,677s, read selected query3,626s. File pruning theo batch key kém.

So với153–160s phase lifecycle mỗi parse task, lần đọc probe hiện tại chỉ vài giây;
code xác nhận có read-before-upsert và overwrite sau đó. Chi phí rewrite/overwrite
là nghi phạm chính nhưng chưa đo tách riêng overwrite planning/read/rewrite/commit
trên batch production, và probe dùng snapshot/input khác. Không kết luận chính
xác phần trăm thời gian thuộc từng bước write khi chưa có instrumentation.

Evidence `dataset/qa/lifecycle_read_probe_20261116.json`. Không ghi bảng hoặc sửa
DAG trong lượt kiểm tra.

## River hydrologic DEM — 17/11/2026

Kernel mới build metric routing domain một lần và reuse artifact theo content
signature; không conditioning từng reach/partition. Input archive Raw checksum
và extracted raster checksum được giữ riêng. Single native Spark partition,
array preflight default128MiB, one-thread Numba/OMP, JIT cache riêng ghi được.

Pilot thật hai tile,14reach/15node: domain61,3MB array estimate, native process
RSS peak394,5MB trên host. Cold62,5s, matching parameter variants sau1,9–2,5s khi
reuse routing. Không coi là ETA toàn Sơn La; total RSS JVM/container khác native
RSS và domain completeness vẫn local_to_domain. Cả9 tổ hợp chưa có assignment
full-component đủ tin cậy, giữ null/quality reasons; không hạ QA để chứng minh tốc độ.

Spark smoke trên image Python3.10 đã phát hiện thiếu Shapely và cache JIT root-owned;
đã pin Shapely và tách cache build/runtime, kiểm lại worker ở container riêng.
Chưa restart gateway/worker phục vụ job khác, không trigger/publish production.

## ERA5-Land repair — cursor cho batch kế tiếp, 26/11/2026

Tám batch đã hoàn tất (7–14) có trung vị 20 phút 06 giây mỗi tháng dữ liệu.
Riêng `continue_weather_repair` mất 5 phút 26 giây. Batch 14 mất 6 phút 29 giây
sau bước xác minh để chuẩn bị batch 15 vì vòng audit tìm lại tháng cần sửa từ
đầu phạm vi campaign.

ERA5 lưu `era5_audit_cursor` trong checkpoint và plan có checksum. Với campaign
cũ, cursor lấy theo tháng ghi trong plan sau khi batch hiện tại xác minh thành
công. Audit kiểm tra lại tháng đó để bắt các nhóm logic còn thiếu, sau đó tiến
theo thứ tự tháng. Mỗi lần audit vẫn chỉ giữ bằng chứng của một tháng và vẫn
đọc dependency cuối tháng trước. Khi hết phạm vi, một lượt đối soát toàn phạm vi
có thể mở lại tháng cũ nếu phát hiện thiếu bằng chứng. Retry đọc lại plan kế tiếp
đã lưu nếu tiến trình bị ngắt trước khi ghi control.

Probe chỉ đọc từ checkpoint đã xác minh batch 14 chỉ kiểm tháng 4 và 5/2021,
tổng **52,03 giây** cho bước lập batch tiếp theo. Snapshot đã có thêm Raw tháng 5
tại thời điểm probe, nên kết quả cho thấy số tháng đọc giảm và không phải phép
đo A/B cố định snapshot. DAG đang chạy vẫn dùng image Airflow hiện tại.

### `era5_land_ingest` — OOM khi lập plan catchup ngày 29/11/2026

- **Nguyên nhân:** `landing_raw.plan_expected_windows` đọc `cell_indices` của mọi Raw object từ Bronze trước khi chọn window của run. Lượt manual và scheduled bị SIGKILL ở giới hạn 1.280 MiB của scheduler.
- **Cách sửa:** Chọn window theo limit của catchup trước khi đối chiếu. Dùng cell metadata có sẵn trong manifest Raw. Chỉ đọc bằng chứng Bronze theo từng object legacy đúng window và scope nếu manifest thiếu `cell_indices`. Vẫn giữ điều kiện đủ cell, biến và thời gian cho object legacy.
- **Kết quả đo:** Probe chỉ đọc trên lakehouse thật mất 6,6 giây, peak RSS 242,7 MiB. Manifest đủ bằng chứng cho window tháng 06/2025 nên planner không đọc cell arrays Bronze. Probe chọn 11 file tháng kể từ 07/2025 và 12 file ngày kể từ 01/10/2026.

## `silver_weather_incremental` — cập nhật 02/12/2026

- Run Silver theo tháng duyệt lại lịch sử khi snapshot Bronze đổi. Luồng mới
  nhận manifest từ Bronze và chọn đúng cửa sổ, cycle và revision cần xử lý.
  DAG `silver_weather_backfill` nhả pool ghi giữa các task tháng.
- Log `weather_silver_incremental_timing` ghi mốc thấy nguồn, Bronze commit,
  lập plan, Spark bắt đầu, Silver commit và audit hoàn tất. Result manifest
  giữ thời gian scan Bronze, xác minh trọng số, chọn revision, chuẩn hóa,
  aggregate, DQ, chọn nguồn mưa và MERGE.
- Fixture cô lập trên Spark 4.1.3, Iceberg 1.11 và Sedona 1.9.1 đã kiểm tạo
  trọng số offline, dùng lại trọng số, chọn đúng cửa sổ, giữ các dòng ngoài
  phạm vi và giữ nguyên snapshot Silver khi replay. Airflow 3.3.1 serialize
  được các DAG và cả hai cấu hình lịch legacy/live.
- Phép thử IFS đọc được metadata và dữ liệu mưa của một cycle tại một điểm
  Sơn La. Phép thử listing GSMaP NOW bị FTP từ chối kết nối. Chưa có chuỗi
  24 cửa sổ thực tế để tính p50/p95, nên mục tiêu p95 10 phút vẫn là mốc
  nghiệm thu khi chạy pilot.

## Weather Raw → Bronze → Silver — giới hạn inventory và gộp manifest Iceberg, 14/12/2026

Log Airflow trước khi sửa ghi nhận các mốc dưới đây trên stack cục bộ.

| Bước | Thời gian ghi nhận |
| --- | --- |
| GSMaP NOW `bronze.discover_unparsed_batches` | Trung vị 21 phút 41 giây trên 6 task thành công, dài nhất 28 phút 49 giây. Có các lượt bị hệ thống dừng, Airflow báo nghi thiếu RAM. |
| GFS `bronze.parse_bronze` | Lượt thành công 433 giây. Parse 0,52 giây, commit Bronze 7,57 giây, lifecycle 278,70 giây. |
| `silver_weather_incremental.publish_changed_windows` | Trung vị 233,4 giây trên 40 task thành công. Hai lượt GSMaP NOW lần lượt mất thêm 147 và 169 giây cho audit sau Spark. |

Raw discovery giờ lọc `source_id` và `product` ở Iceberg, đọc riêng
`object_id` cho Bronze. Hai DAG GSMaP có chung nguồn và kiểm riêng Standard
hoặc NOW. Trino đếm 32.667 object Standard và 203 object NOW trước lượt đo.
Catch-up lập số cửa sổ theo limit trước khi tra inventory theo
`valid_time`. Bronze vẫn phát hiện Raw đăng ký từ lượt trước chưa có audit
thành công. Probe chỉ đọc trên stack thật cho GSMaP NOW mất **34,409 giây** và
tìm được hai object cần xử lý. Đây là đo bước discovery riêng, so với log
của các cửa sổ trước đó.

Spark đã gộp manifest trên các bảng inventory, Bronze và Meta trực tiếp
trong lakehouse. Snapshot lifecycle trước và sau bảo trì đều tham chiếu
1.131 file Parquet chứa 33.202 dòng. [Tài liệu Iceberg](https://iceberg.apache.org/docs/latest/spark-procedures/#rewrite_manifests)

| Bảng | Manifest trước | Sau khi gộp |
| --- | ---: | ---: |
| `meta.source_objects` | 1.725 | 2 |
| `meta.object_lifecycle` | 1.131 | 1 |
| `meta.ingest_attempts` | 1.434 | 1 |
| `meta.pipeline_runs` | 1.391 | 1 |
| `meta.table_snapshot_ref` | 1.382 | 1 |
| `meta.quality_results` | 1.527 | 1 |
| `meta.lineage_edges` | 1.358 | 1 |
| `bronze.weather_raster_slice` | 1.130 | 1 |

Thử GFS sau khi gộp manifest vẫn gặp `SIGKILL` ở Bronze. Bộ đếm cgroup của
scheduler lúc kiểm tra ghi nhận `oom_kill=1`. Bước lifecycle còn phải cập
nhật một bảng với hơn 1.100 file Parquet nhỏ. Spark đã gộp các file cũ của
`meta.object_lifecycle` từ **1.132 xuống 10** và `meta.pipeline_runs` từ
**1.393 xuống 16**, theo khóa của từng bảng. Bảo trì theo file cũ tránh
tranh ghi với những dòng run mới. Các task weather mặc định dùng tối đa
bốn worker PyIceberg cho mỗi tiến trình Airflow.

Trong lượt Silver GSMaP NOW chạy cùng lúc bảo trì, audit sau Spark mất
**30,88 giây**. Lượt này phải retry và MERGE trong Spark có một lần kéo dài
399,77 giây. Số đo audit dùng để đối chiếu riêng phần Meta, không dùng làm
tổng thời gian cho một slot Live.

Sau khi gộp file audit, Bronze GSMaP NOW xử lý hai object trong **60,99 giây**,
riêng lifecycle **14,96 giây**. Lượt Bronze GFS cho cycle `2026-12-14T00:00Z`
phục hồi từ Raw đã có và chạy thành công trong **87,24 giây**, với thời gian
lifecycle **18,35 giây**. Hai cycle thử có cùng số slice. So với lượt cycle
18Z, thời gian Bronze GFS giảm từ **432,74 giây**, riêng lifecycle giảm từ
**278,70 giây**. Hai lượt khác cycle và điều kiện tải nên đây là đối chiếu
thực tế theo task.

Lượt GSMaP NOW `scheduled__2026-12-14T08:37:00Z` mất **16 phút 26 giây** từ
lúc Airflow bắt đầu DAG ingest đến lúc Silver audit xong. Discovery mất
15,0 giây, Bronze mất 59,0 giây theo task Airflow và DAG Silver mất **1 phút
55 giây**. Mốc provider được ghi nhận là `08:56:41Z`, đến lúc Silver audit
xong là `09:01:10Z`, tương đương 4 phút 29 giây kể từ khi fetch thấy object.
Có khoảng chờ 10 phút 12 giây giữa `register_dynamic_registry` và
`check_source_grid`. Log ghi nhận PostgreSQL vào recovery và một
`SchedulerJob` kết thúc lỗi trong khoảng này. Task kiểm grid được
schedule ngay sau khi scheduler hoạt động trở lại.

Manifest GFS cycle 00Z được phát lại từ receipt Bronze đã audit sau khi
task phát sự kiện của lượt thử bị ngắt. Silver `weather-performance-gfs-20261214t00z`
hoàn tất trong **1 phút 33 giây**, gồm 25,29 giây audit. Snapshot Silver là
`3339975036868037763`. Trino xác nhận 2.148 dòng cho 179 basin qua 12 giờ,
trong đó 2.146 có giá trị. Hai dòng giờ 05Z được đánh dấu thiếu ô và độ phủ
thấp, lần lượt 70,4% và 70,0%. Đối chiếu Bronze cùng gốc tích lũy cho thấy
một ô có chênh lệch khoảng −0,0008 mm giữa giờ 04Z và 05Z, dưới dung sai của
bước chuẩn hóa. Thời gian Bronze và Silver của GFS được đo riêng vì lượt thử
có khoảng chờ phục hồi Airflow và phát lại manifest.

Các bảng này bật `commit.manifest-merge.enabled` để các lượt ghi mới có thể
gộp manifest tích lũy. Silver bỏ bước đọc và đối chiếu mưa trong bảng đích
khi phạm vi incremental chỉ chứa các biến hoặc nguồn không thay thế mưa
ERA5. Một manifest vẫn được xử lý độc lập, với DQ và audit như trước.

Lệnh bảo trì dùng Spark, chạy khi tải của lakehouse thấp. Mặc định chỉ gộp
bảng có từ 128 manifest. Dùng `--table meta.object_lifecycle` để giới hạn
một bảng.

```bash
docker compose --profile spark run --no-deps --rm spark-submit \
  --master 'local[1]' --driver-memory 640m --conf spark.ui.enabled=false \
  /opt/spark/jobs/optimize_weather_manifests.py
```

Có thể thêm `--compact-keyed-meta --table meta.object_lifecycle --table
meta.pipeline_runs` khi hai bảng audit tích lũy nhiều file Parquet nhỏ. Lệnh
này viết lại dữ liệu vật lý của những file được chọn, giữ dòng logic và
snapshot đọc lịch sử. [Tài liệu Iceberg](https://iceberg.apache.org/docs/latest/spark-procedures/#rewrite_data_files)

Lịch kiểm tra tự động, cách chạy thử có giới hạn và cách đo file mới từ
backfill được mô tả trong [runbook bảo trì Iceberg](runbooks/iceberg_weather_maintenance.md).

## Mẫu bổ sung cho DAG tiếp theo

Sao chép mục này khi có tối ưu mới; ghi rõ baseline và thay đổi nào thực sự được đo.

### `<dag_id>` — `<ngày cập nhật>`

- **Run/môi trường:** `<run_id>`, phạm vi dữ liệu, cấu hình batch và phiên bản code.
- **Triệu chứng và nguyên nhân:** task/phase nào chậm, log hoặc phép đo xác nhận nguyên nhân.
- **Thay đổi:** file code/config đã sửa, hành vi cũ và hành vi mới; cách xử lý run đang dở.
- **Kết quả:** thời gian trước/sau, thống kê dùng (ví dụ trung vị), số mẫu và nguồn log.
- **Kiểm chứng:** test, lint, smoke hoặc chạy DAG thực tế; nêu rõ phần chưa kiểm chứng.
- **Còn lại:** nút thắt mới hoặc rủi ro cần theo dõi.

### `silver_road_access_points` — giảm RAM khi ghép điểm vào mạng đường ngày 16/12/2026

Hai attempt đầu của `snap_to_graph` bị SIGKILL. Task ban đầu chuyển toàn bộ bảng
node và edge thành danh sách Python, giữ tag OSM và dựng chỉ mục cho toàn mạng.
Scheduler dùng chung cgroup 1,25 GiB với tiến trình backfill PDIR. Lần thử
chuyển sang quét theo file vẫn chạm trần khi hai tiến trình chạy đồng thời.

Task giờ chỉ đọc các cột cần thiết theo từng file Iceberg và lô Arrow, giới hạn
luồng Arrow và giữ cạnh trong bán kính ghép của các điểm. Cạnh nối điểm biên
vẫn được chọn trên toàn mạng. Giới hạn scheduler được nâng lên 2 GiB và áp
dụng trực tiếp trong lần kiểm thử, giữ nguyên container.

Lần retry thành công quét 201.339 cạnh, giữ 6.315 cạnh gần điểm và lập chỉ mục
6.310 cạnh sau khi xét quyền đi. Chỉ mục sẵn sàng sau 5,38 giây. Bảng Silver
công bố 2.794 điểm tại snapshot `4676403055844888689`. PDIR bị gián đoạn ở
lần retry trước và được chạy lại từ 72 checkpoint giờ đã ghi của lô đang xử lý.

### `gold_impact_and_publish` — lần replay 03:00 bị OOM ngày 16/12/2026

Mốc 03:00 ngày 27/07/2025 theo giờ Sơn La có hai lần `query_kg_and_compute`
thoát `-9`. Cgroup của `gold-impact-worker` ghi nhận hai lần OOM kill ở giới hạn
3 GiB. Giới hạn worker được tăng lên 4 GiB mà giữ nguyên thời điểm khởi động
container. Tiến trình con giới hạn pool PyIceberg và hai pool Arrow ở 2 luồng.
Khi release chỉ có một giờ và một hồ sơ xe, runtime giải phóng dữ liệu quan hệ
đường và bảng đầu vào đã dùng trước khi dựng đồ thị để đánh giá tiếp cận.

Lần retry đo được 33,81 giây đọc quan hệ đường từ KG, 5,00 giây chạy chính sách
đường, 9,12 giây tính khả năng tiếp cận và 33,80 giây ghi staging. Đỉnh RSS của
tiến trình là 2.754,9 MiB. Các số đo trên chỉ bao gồm các pha đã gắn log. Mốc
01:00 trước đó từng lỗi timeout MinIO khi kiểm tra artifact sau khi tính xong.
Đó là một lỗi khác với OOM của mốc 03:00.

### Gold Impact — dùng lại quan hệ Neo4j và retry riêng thao tác MinIO

Một run replay đã tính xong tác động rồi lỗi `HeadObject` ở bước staging.
Airflow phải tính lại toàn bộ vì lần thử trước chưa có receipt. Worker hiện
ghi checkpoint cục bộ theo checksum của plan trước khi gửi kết quả lên MinIO.
Các lỗi mạng tạm thời được retry ở bước gửi hoặc đọc. Khi chạy lại cùng plan,
worker xác minh checksum và gửi lại chính file kết quả đã tính. Lỗi dữ liệu
và lỗi quyền truy cập vẫn trả lỗi. File gzip dùng mức nén 3.

Cache quan hệ Neo4j được khóa theo graph, phiên bản đường, snapshot Iceberg và
checksum danh sách cạnh. Đo trực tiếp trên graph READY của replay Sơn La cho
201.339 cạnh. Lượt đầu cần 403 truy vấn và 56,92 giây, gồm cả ghi cache.
Lượt thứ hai cần 1,67 giây và 0 truy vấn Neo4j. Checksum kết quả của hai lượt
trùng khớp. Đây là số đo riêng pha lấy quan hệ đường, chưa tính truy vấn phơi
nhiễm, định tuyến, ghi Iceberg và công bố release.

### Silver Static và hydrology ngày 23/12/2026

Phép tìm outlet trước đây lặp qua toàn bộ danh sách reach theo từng lưu vực.
Chỉ mục không gian hiện được xây một lần cho mỗi tập HydroRIVERS đã ghim.
Cùng 43.512 reach và 179 lưu vực, tính outlet giảm từ 163,321 giây xuống
3,066 giây, gồm 2,008 giây dựng chỉ mục. Quyết định của cả 179 lưu vực giữ
nguyên. Đỉnh RSS của phép đo giảm từ khoảng 510 xuống 268 MiB.

Hạt nhân D8 dùng phép toán mảng để lọc nhóm ô phải xét thêm. Ba phép đo
trên lưới 300 × 300 giảm từ 4,44–6,31 giây xuống 0,79–1,35 giây. Có 143 ca
mảng bằng nhau và 45 lưu vực thật cho kết quả giống lần chạy trước. Đợt thử
179 lưu vực mất khoảng 10 phút. Đây là phép đo thử hạt nhân hydrology. Chỉ
một lưu vực đồng thời qua DQ độ phủ đường dòng và đối chiếu hướng dòng chảy
native. Giữ cổng chất lượng khi công bố.

### Bảo trì Iceberg ngày 23/12/2026

Trên bảng Meta cô lập, runtime gom 132 file Parquet cũ. Tổng số file giảm từ
136 xuống 5, số dòng giữ nguyên 136. Phép đo đọc lần lượt trước và sau là
0,403/0,432/0,394 giây và 0,120/0,116/0,119 giây. Đã so khóa và giá trị, đọc
lại được snapshot cũ và chạy lại trả cùng receipt. Thao tác ghi mất 18,972
giây. Phép đo này chưa bao gồm thời gian tranh lượt writer. Trên lakehouse
vận hành chỉ đọc inventory.

### Dashboard Replay và định tuyến ngày 23/12/2026

API liệt kê điểm đi và đến trước đây dựng cả đồ thị tuyến đường. Khi reverse
proxy hết hạn chờ, bản đồ không mở được trình chọn điểm. API giờ chỉ đọc
geometry của cạnh chứa điểm từ snapshot đã ghim. Phép tìm tuyến vẫn dựng mạng
khi có yêu cầu, và tái sử dụng mạng theo phiên bản snapshot.

Cùng hai kịch bản Playwright trên release thật, lượt trước có một ca
timeout và một ca đạt. Sau sửa cả hai đạt, tổng thời gian 2 phút 18 giây.
Đây là thời gian của cả bộ kiểm trình duyệt, gồm cả bản đồ, KG và tuyến.
Lệnh `make query-smoke` cũng giới hạn heap của JVM CLI chạy trong container
Trino. Điều này giảm áp lực RAM khi kiểm kết nối.

[Bằng chứng của đợt 23/12](../dataset/qa/pipeline_review/20261223-acceptance/report.md).

### Chạy bù hàng đợi Silver Weather ngày 23/12/2026

Lượt thử một manifest PDIR mất khoảng 176 giây, trong đó Spark mất 56 giây và
audit mất 114 giây. Vì chi phí audit chủ yếu trả theo lượt, 59 manifest còn
lại được chia thành năm lô theo cùng nguồn, sản phẩm, lưới và phạm vi.
Mỗi lô dùng cùng ứng dụng Spark và một audit có danh sách ID manifest.
Mỗi manifest nhận receipt riêng sau khi kiểm khóa Silver và đọc lại audit.
Các lô chạy tuần tự, không đổi lịch DAG hoặc số writer.

Năm lô ghi nhận khoảng 179–202 giây xử lý mỗi lô, với 2–31 manifest mỗi lô.
Hàng đợi gốc giảm từ 60 xuống 0. Ca thử chạy lại giữ nguyên snapshot.
[Kế hoạch, kết quả và log](../dataset/qa/pipeline_review/20261223-weather-recovery/report.md).

### Bảo trì manifest và độ trễ Live Grid ngày 23/12/2026

Trên stack thử, Spark mất 23,455 giây để gộp 133 manifest Meta thành 1.
Giữ nguyên 133 file dữ liệu và 140 dòng. Retry dùng lại bằng chứng trên
MinIO. Thao tác được hoãn khi backfill giữ khóa hoặc khi snapshot thay đổi
sau bước kiểm. Airflow đợi pool bảo trì rảnh trước khi khởi chạy.
[Nhật ký kiểm bảo trì](../dataset/qa/pipeline_review/20261223-final-operations/maintenance/report.md)

Ca một receipt GSMaP NOW, một ô lưới và một lưu vực đi đến Redis/SSE sau
12,5 giây, gồm thời gian chờ nhận bản tin trùng của fixture. Silver hoàn tất
sau 58,2 giây, Gold Assessment sau 93,1 giây và API đọc được 3,5 mm sau
94,1 giây. Đây là số đo một lượt trên stack thử, chưa dùng làm p95 vận hành.
[Bằng chứng API](../dataset/qa/pipeline_review/20261223-final-operations/e2e/results/one-receipt-result.json)

### Dashboard và cửa sổ đánh giá ngày 25/12/2026

Đường đọc mưa lịch sử gom tối đa sáu giờ vào một truy vấn dữ liệu Silver.
Các giờ dùng cùng snapshot, phiên bản lưu vực và quy tắc chọn revision.
Đường đọc Gold chỉ lấy các trường mưa cần cho lớp hiển thị. API chia sẻ
lượt đọc cùng khóa cho cache Silver và tra release mới qua SSE. MapLibre
cập nhật thuộc tính khi ID và hình học giữ nguyên.

Lượt review trước thay đổi ghi nhận một yêu cầu mưa 6 giờ mất 31,19 giây.
Lượt triển khai kiểm tra số truy vấn và tính đúng của số đo bằng fixture.
Đo p50/p95 trên cùng stack và snapshot để đánh giá mục tiêu giảm 50%.
[Cách chạy công cụ đo](runbooks/dashboard-release-smoke.md#đo-hiệu-năng-trên-stack-thử).
