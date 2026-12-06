# Implementation plan — sửa AOI coverage và phục hồi dữ liệu bị thiếu

> **Dành cho người triển khai:** dùng `executing-plans` để thực hiện từng task,
> giữ checkpoint review sau mỗi phần. Bảng trạng thái bên dưới phân biệt code và
> dữ liệu thật; checklist chi tiết chỉ đánh dấu khi đủ bằng chứng nghiệm thu.
> Không tự trigger backfill toàn lịch sử, drop bảng, reset volume, commit hoặc merge.

**Mục tiêu:** sửa quan hệ bao phủ AOI, bổ sung reach/cell thiếu và chứng minh
Raw → Bronze → Silver dùng revision đầy đủ mà giữ dữ liệu hiện có.

**Kiến trúc:** sửa ba nhóm dùng chung AOI bootstrap, Static Landing, Weather Ingest;
bổ sung gate repair ở Bronze/Silver. Dùng CLI audit/repair-plan, mode có giới hạn
trong DAG nguồn hiện có và Spark application theo tháng; không tạo DAG mới.

**Công nghệ:** GeoPandas/Shapely/PyProj, Rasterio/xarray/NumPy, Airflow,
PyIceberg/Iceberg/Polaris, Spark/Sedona, shared DQ/staging/manifest/audit.

**Spec:** [Thiết kế sửa AOI coverage](../specs/2026-11-08-aoi-coverage-repair-design.vi.md).

## Trạng thái checkpoint 08/11/2026

| Task | Code/kiểm thử | Dữ liệu thật |
| --- | --- | --- |
| 1 — diagnostics/baseline | Có CLI audit và report baseline | Đã lưu snapshot IDs, checksum và bản sao năm AOI trước sửa |
| 2 — AOI bundle | Có gate coverage, manifest/checksum và phát hiện concurrent publication | Đã dựng bundle: 179 local basin, 2.849 national basin, gap 0 m²; core byte-identical |
| 3 — Static subset | Có preflight và đối soát native local IDs | HydroRIVERS revision mới đã vào Raw/Bronze: 43.512 reach, ID unique; revision cũ giữ nguyên |
| 4 — registry/identity | Có full local requirement và selection digest | GSMaP/ERA5 đều đủ 264 local cell; NOW dùng chung grid GSMaP; IFS chưa có ingest pilot |
| 5–6 — Weather repair | Có bounded plan/action, cell/variable/time, dependency và publication proof | GSMaP một giờ và ERA5 tháng 02/2020 thành công; replay 0 fetch/0 reparse; chưa repair toàn lịch sử |
| 7 — Silver selection | Có pin metadata, selection evidence, gate predecessor và invalidation cache | Smoke bảng tạm qua; preview snapshot thật chặn đúng missing predecessor; chưa publish production Silver repair |
| 8 — rollout | Có runbook, image Airflow cuối, baseline/after snapshots và đối soát pilot | Còn positive Silver publish sau khi input/dependency đủ và đối soát lịch sử; chưa hoàn tất |

Policy lưu nhiều revision Silver đang được trao đổi với người dùng. Chưa thay
khóa MERGE hoặc xóa revision cũ; không gộp thay đổi policy vào pilot dữ liệu khi
chưa chốt. Xem [runbook](../../runbooks/aoi_coverage_repair.md).

## 1. Ràng buộc toàn plan

- Giữ tập 179 basin Sơn La trong đợt này; policy bỏ sliver để riêng, không lẫn migration.
- Duy trì năm file AOI, không hồi sinh luồng L10 hoặc tạo DAG AOI.
- Không dùng checksum/version hash như thứ tự revision mới nhất.
- Không đổi cell ID/index/grid version khi chỉ thêm AOI membership.
- Không overwrite Raw, xóa Bronze lịch sử, expire snapshot hoặc xóa Docker volume.
- Không đổi công thức weights, đơn vị weather, policy GSMaP hay retention 7 ngày
  chỉ để sửa coverage. Tăng algorithm version khi đổi selector/normalization input.
- Không bypass DQ bằng cách điền pixel thiếu thành 0 hoặc hạ threshold tùy ý.
- Chỉ test bằng fixture/bảng tạm trước rollout; không restart Spark/DAG đang chạy.
- Chưa cần Spark Spatial Grid refactor cho Population; giữ repair này độc lập
  với plan Exposure để không mở rộng phạm vi ngoài lỗi đã xác minh.

## 2. Thứ tự file và quyền sở hữu

| Nhóm | File sửa/tạo | Trách nhiệm trong bản sửa |
| --- | --- | --- |
| AOI | `pipelines/study_area/hydro.py`, `aoi.py`, `pipeline.py` | Giữ local selection, union vào national, make-valid, validate trước publish |
| AOI audit | `pipelines/study_area/diagnostics.py` (mới) | Area difference, missing basin IDs, manifest report và baseline |
| Static | `pipelines/static_landing/acquisition.py`, `adapters/hydro_subset.py` | Preflight coverage, subset revision và source count/ID evidence |
| Grid | `pipelines/weather_ingest/grids.py`, `models.py` | Expected cell set hoàn chỉnh, digest, DTO tương thích legacy |
| Planner | `pipelines/weather_ingest/planner.py`, `runtime.py` | Reuse theo coverage; không để watermark che gap lịch sử |
| Repair | `pipelines/weather_ingest/coverage_repair.py` (mới) | Audit/plan theo object/window và action recovery xác định |
| Raw/Bronze | `pipelines/weather_ingest/subset.py`, `landing.py`, `bronze.py`, `quality.py` | Kiểm cell alignment, digest evidence, parse/revision và audit |
| DAG shared | `pipelines/weather_ingest/airflow.py` | Mode repair có scope/limit, reuse/fetch route, pool writer hiện có |
| Silver | `pipelines/silver_weather/revisions.py`, `reader.py`, `runtime.py`, `spark_job.py`, `pipeline.py` | Chọn revision đủ coverage, pin evidence, pilot theo tháng và manifest version mới |
| CLI/docs | `cli/app.py`, README, runbook repair mới | Audit/plan và hướng dẫn rollout có thể kiểm chứng |

Các đường dẫn trên có prefix `src/flashflood_data/`. Không tạo thêm module common
tổng quát; diagnostics và repair có domain owner rõ ràng.

```text
baseline audit → AOI fix → static/grid preflight → repair plan
 → pilot Raw/Meta → Bronze coverage check → Silver revision/month repair
 → đối soát → backfill có giới hạn → đối soát cuối
```

## Task 1 — Diagnostics read-only và baseline

**File tạo:** `src/flashflood_data/pipelines/study_area/diagnostics.py`,
`tests/unit/pipelines/study_area/test_coverage_diagnostics.py`.
**File sửa:** `src/flashflood_data/cli/app.py`, `tests/unit/test_makefile.py`
nếu thêm alias Makefile; CLI chính là nguồn chuẩn, alias không bắt buộc.

**Interface dự kiến trong diagnostics.py:**

```python
@dataclass(frozen=True)
class AoiCoverageReport:
    local_basin_ids: tuple[int, ...]
    missing_national_basin_ids: tuple[int, ...]
    uncovered_area_m2: float
    local_geometry_valid: bool
    national_geometry_valid: bool

def inspect_aoi_coverage(local, national, local_ids, national_ids) -> AoiCoverageReport:
    ...
```

Dataclass dùng primitive JSON-safe; geometry input có CRS, area difference tính
EPSG:6933. Report ghi hashes/snapshot refs khi production audit, không log secret.

- [ ] Viết test hai polygon valid có mảnh local ngoài national, và invalid polygon:

```python
def test_report_detects_local_area_outside_national():
    from shapely.geometry import box
    import geopandas as gpd
    local = gpd.GeoSeries([box(103, 20, 103.2, 20.2)], crs=4326)
    national = gpd.GeoSeries([box(103, 20, 103.1, 20.2)], crs=4326)
    report = inspect_aoi_coverage(local, national, (1, 2), (1,))
    assert report.uncovered_area_m2 > 0
    assert report.missing_national_basin_ids == (2,)
```

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/study_area/test_coverage_diagnostics.py -q`; xác nhận fail trước implement.
- [ ] Implement report; CLI `audit-aoi-coverage --root . --output <report.json>`
  chỉ đọc lakehouse/AOI, chỉ ghi artifact report được yêu cầu. Thiếu input báo rõ,
  không tự rebuild AOI hay gọi provider. Test fail/pass và command help.
- [ ] Lưu baseline object/snapshot IDs, checksum AOI và 179 basin IDs. Đối chiếu
  count/hole với spec; checkpoint review trước khi sửa geometry.

## Task 2 — AOI bootstrap bảo đảm national superset

**File sửa:** `src/flashflood_data/pipelines/study_area/hydro.py`, `aoi.py`,
`pipeline.py`, `tests/unit/pipelines/study_area/test_aoi.py`,
`tests/integration/pipelines/study_area/test_lakehouse_aoi.py`.

**Interface:** giữ `select_basins_with_upstream` và `build_study_areas` API cũ;
thêm helper `merge_required_basins(national, local)` trong `hydro.py`, unique theo
`HYBAS_ID`. Diagnostics Task 1 là gate trước ghi file.

- [ ] Test local seed giao core nhưng không giao national admin, cùng một hop:

```python
def test_required_local_basins_are_retained(national_frame, local_frame):
    merged = merge_required_basins(national_frame, local_frame)
    assert set(local_frame.HYBAS_ID) <= set(merged.HYBAS_ID)
    assert not merged.HYBAS_ID.duplicated().any()
```

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/study_area tests/integration/pipelines/study_area/test_lakehouse_aoi.py -q`; xác nhận case mới fail.
- [ ] Union ID selections trước dissolve; make-valid và loại component không
  polygon/zero-area. Canonicalize geometry trước hash, không thêm timestamp vào
  semantic identity. Giữ core/admin nguồn nguyên trạng, giữ 179 IDs.
- [ ] Validate missing IDs rỗng và uncovered area chỉ trong numerical tolerance
  **1 m²** ở equal-area CRS; vượt tolerance block publish, không auto buffer để qua.
- [ ] Ghi cả bộ AOI vào staging trước, validate toàn bộ rồi publish từng file
  atomic và commit bundle manifest cuối. Reader từ chối bundle mismatch/đang dở;
  không công bố manifest trước khi tất cả checksum khớp. Không giả rename nhiều
  file là một transaction filesystem.
- [ ] Test rerun semantic report không đổi, invalid component repaired, lỗi giữa
  publish không cho consumer dùng bundle nửa vời. Fixture cũ không bị trôi ID.
  Sau review mới chạy `make lakehouse-aoi` trên local thật và đối chiếu baseline.

## Task 3 — Static Landing preflight và HydroRIVERS repair

**File sửa:** `src/flashflood_data/pipelines/static_landing/acquisition.py`,
`adapters/hydro_subset.py`, `config/pipelines/static_landing.yaml`;
`tests/unit/pipelines/static_landing/test_hydro_subset.py`,
`test_sources.py`, `test_service.py`.

**Interface:** `build_hydro_subset` giữ input API; selection metadata bổ sung
AOI bundle/version và required-local-coverage evidence. Tăng selection policy
version; parser không đổi nếu format payload không đổi.

- [ ] Test malformed bundle/thiếu local coverage bị block trước đọc source lớn;
  source fixture có hai reach trong required local nhưng ngoài national cũ.

```python
def test_hydro_subset_keeps_required_local_reaches(repaired_subset):
    import pyogrio
    rows = pyogrio.read_dataframe(repaired_subset.path, columns=["HYRIV_ID"])
    assert {101, 102} <= set(rows.HYRIV_ID)
```

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/static_landing/test_hydro_subset.py tests/unit/pipelines/static_landing/test_sources.py tests/unit/pipelines/static_landing/test_service.py -q`; xác nhận fail regression mới.
- [ ] Preflight Task 2 bundle; subset giữ whole reach geometry, so số/ID với
  native source giao AOI, không chỉ đếm file ZIP tồn tại. Source cache hợp lệ dùng
  lại, không download Asia Shapefile chỉ vì scope thay đổi.
- [ ] Publish revision Raw HydroRIVERS mới; ID/manifest mới theo selection/checksum,
  giữ object cũ. HydroBASINS/BasinATLAS audit ID trước, không mặc định phải tải lại.
- [ ] Test retry reuse revision mới; Static Bronze discover object mới và parse,
  không bắt buộc sửa parser. Đối chiếu **16 reach** thiếu baseline đã có trong
  revision mới; external downstream ngoài AOI giữ để Silver phân loại, không tự
  kéo toàn bộ mạng toàn châu Á vào Raw.

## Task 4 — Grid registry hoàn chỉnh và cell-selection identity

**File sửa:** `src/flashflood_data/pipelines/weather_ingest/grids.py`, `models.py`,
`runtime.py`; `tests/unit/pipelines/weather_ingest/test_grids.py`, `test_config.py`.

**Interface:** `GridRegistration` thêm `cell_selection_digest`, `selection_version`
và `required_cell_count` qua DTO có compatibility parser cho document cũ. Expected
cells lấy từ local AOI đầy đủ; national registration lấy union national/local.

- [ ] Test polygon local nhô ra national; mọi local cell phải có trong registration:

```python
def test_selection_digest_depends_on_cell_ids_not_count():
    assert cell_selection_digest("grid-v1", (1, 2)) != cell_selection_digest("grid-v1", (1, 3))
    assert cell_selection_digest("grid-v1", (2, 1)) == cell_selection_digest("grid-v1", (1, 2))
```

`cell_selection_digest(grid_version, indices)` đặt trong `grids.py`, SHA-256 của
canonical JSON, sorted unique indices; duplicate indices bị reject trước hash.

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/weather_ingest/test_grids.py tests/unit/pipelines/weather_ingest/test_config.py -q`; xác nhận fail.
- [ ] Bổ sung cell thiếu, union membership. Giữ mọi cell lịch sử hợp lệ thuộc grid
  definition, không xóa vì scope mới nhỏ hơn. Chỉ block khi immutable geometry/index
  sai definition. Cùng definition/AOI/selection rerun không commit thừa.
- [ ] Serialize writer registry theo pool/guard xuyên các DAG Weather; kiểm actual
  task ghi grid dùng guard, không chỉ đặt pool ở task khác. Không giữ khóa qua fetch.
- [ ] Regression alignment/index weather cũ; baseline GSMaP/ERA5 missing cells đều
  được đăng ký. IFS test bằng fixture, không bắt buộc gọi API thật.

## Task 5 — Historical coverage audit/plan và reuse đúng

**File tạo:** `src/flashflood_data/pipelines/weather_ingest/coverage_repair.py`,
`tests/unit/pipelines/weather_ingest/test_coverage_repair.py`.
**File sửa:** `planner.py`, `runtime.py`, `models.py`, `cli/app.py` trong package
tương ứng; `tests/unit/pipelines/weather_ingest/test_planner.py`, `test_factory.py`.

**Interface dự kiến:**

```python
@dataclass(frozen=True)
class CoverageRepairItem:
    source_id: str
    stream_id: str
    asset_id: str
    object_id: str | None
    window_start: datetime
    window_end: datetime
    requirement_digest: str
    missing_indices: tuple[int, ...]
    action: str

def plan_coverage_repairs(inventory, slice_evidence, grid, *, start, end, limit) -> tuple[CoverageRepairItem, ...]:
    ...
```

Actions hữu hạn: `skip_complete`, `reparse_raw`, `rescope_cached_provider`,
`fetch_provider`, `unrecoverable`. Plan thêm window/variables, input snapshots,
checksum/URI và số byte ước tính; không đưa full raster values vào report/XCom.

- [ ] Test watermark đã ở cuối lịch sử vẫn phát hiện object cũ thiếu cell;
  cùng timestamp/cell count nhưng sai set không được skip. Legacy thiếu digest
  nhưng cell set đầy đủ được reuse sau evidence audit, không fetch oan.

```python
def test_old_window_is_not_hidden_by_time_watermark(repair_plan):
    assert any(item.missing_indices and item.action != "skip_complete" for item in repair_plan)
```

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/weather_ingest/test_coverage_repair.py tests/unit/pipelines/weather_ingest/test_planner.py tests/unit/pipelines/weather_ingest/test_factory.py -q`; xác nhận fail.
- [ ] Planner lookup batch `object_id`/slice IDs, projection chỉ cell indices/metadata,
  cache evidence theo object/checksum/requirement. Không scan mọi value array mỗi lần
  polling, không query lifecycle một lần/object.
- [ ] Thêm selection digest vào request identity/manifest và plan matching. Nếu
  geometry scope cũ giữ nguyên, token repair/asset identity vẫn phân biệt yêu cầu
  cell mới; không thay `source_grid_version` giả để invalidation.
- [ ] CLI `plan-weather-coverage-repair --source <source> --start <UTC> --end <UTC>
  --limit <n> --output <plan.json>` chỉ lập plan. Metadata legacy không đủ chứng
  minh coverage thì audit payload/index, không mặc định pass hay mặc định refetch.
- [ ] Plan không reset/copy watermark; reconciliation lịch sử tách khỏi catch-up
  thời gian. Khoảng chưa từng ingest không tự được thêm vào plan repair lịch sử,
  ngoại trừ predecessor ERA5 cần thiết được ghi rõ thành dependency. Nếu provider
  yêu cầu tải cả ngày/tháng để có một giờ dependency, report thêm bytes/window đó.

## Task 6 — Bounded repair trong bốn DAG Weather và validation Raw/Bronze

**File sửa:** `weather_ingest/airflow.py`, `runtime.py`, `subset.py`, `landing.py`,
`bronze.py`, `quality.py`, `models.py`; các test `test_airflow_factory.py`,
`test_subset.py`, `test_landing.py`, `test_bronze.py`, `test_quality.py` trong
`tests/unit/pipelines/weather_ingest/`, và `tests/contract/infra/test_dynamic_weather_dags.py`.

**Interface:** mode `coverage_repair`, `repair_plan_uri`, `object_limit`,
requested UTC start/end trong factory shared; DAG IDs không đổi. Validate digest
và pinned plan trước chạy; unknown/modified plan bị block.

- [ ] Test missing cell → không publish success; nodata value nhưng cell tồn tại
  được tách finding riêng. Cùng set đảo thứ tự vẫn phải căn values theo index.
- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/weather_ingest tests/contract/infra/test_dynamic_weather_dags.py -q`; ghi nhận fail case repair mới.
- [ ] Routing action theo Task 5: Raw đầy đủ đọc lại; provider cache verify checksum/
  coordinates mới rescope; nếu thiếu thì fetch. Raw NPZ/NetCDF scoped cũ chỉ có cell
  đã chọn nên thường không thể khôi phục cell thiếu từ chính object đó.
- [ ] GSMaP fetch có thể vẫn phải tải file provider toàn cầu cho mỗi giờ dù chỉ
  bổ sung ba ô. ERA5 request theo window/month/bbox provider hỗ trợ; không hứa vá
  vài ô sẽ tương ứng vài KB download. Giữ batch/pool/fetch audit tối ưu hiện có.
- [ ] `ScopedWeatherObject`/manifest giữ selection digest và required/observed counts;
  so actual sorted indices, length arrays, uniqueness và variables trước Raw commit
  và trước Bronze publish. Legacy object thiếu yêu cầu mới được ghi evidence repair,
  không sửa lịch sử thành file corrupt khi nó hợp lệ cho request cũ.
- [ ] Object mới đi qua cùng DQ/lifecycle/Meta. Reparse object đầy đủ có thể cần
  force parser có chủ đích; không đổi mọi object thành pending. Retry cùng plan
  không download/commit lặp sau khi đủ evidence.
- [ ] Pilot config chỉ là **config dự kiến sau implement**, chưa chạy bây giờ:

```json
{
  "mode": "coverage_repair",
  "repair_plan_uri": "s3://staging/repairs/aoi-coverage/pilot-plan.json",
  "object_limit": 24
}
```

Plan JSON phải được publish có checksum qua luồng CLI trước khi DAG dùng. Limit
ERA5 pilot là 1 object tháng; GSMaP là tối đa 24 object giờ. Không dùng mode backfill
không giới hạn như lối tắt cho repair.

## Task 7 — Chọn revision ở Silver và repair tháng có kiểm soát

**File sửa:** `src/flashflood_data/pipelines/silver_weather/revisions.py`, `reader.py`,
`preference.py`, `runtime.py`, `spark_job.py`, `pipeline.py`, `airflow.py`, `config.py`;
`config/pipelines/silver/weather_aggregation.yaml`.
**Test:** `tests/unit/pipelines/silver_weather/test_revisions.py`, `test_runtime.py`,
`test_spark_job.py`, `tests/integration/silver/test_weather_aggregation_pipeline.py`,
`tests/contract/infra/test_silver_weather_dag.py`, `spark/jobs/smoke_weather_preference.py`.

**Interface:** `select_coverage_revisions` trong `revisions.py` nhận Bronze frame,
pinned source-object/coverage evidence và required selection digest; trả frame
eligible trước `normalize_weather_slices`. Runtime pin thêm metadata cần thiết
(ví dụ `meta.source_objects`) và đưa snapshot vào signature/request; sửa contract
ba input hiện tại nếu thêm input thứ tư, không đọc latest ngoài plan.
Evidence legacy nằm trong repair artifact bất biến, truyền URI/checksum và đưa
checksum vào signature; không mở Raw hàng trăm nghìn object trong Spark selector.

- [ ] Test old incomplete/new complete cùng window không sinh hai predecessor
  cho ERA5; old/new hash thứ tự đảo vẫn chọn đúng metadata authority, không MAX hash.
- [ ] Test cùng scope nhưng selection digest mới → không reuse manifest v3.
  Không trộn source product/cycle; giữ policy GSMaP/fallback hiện có.

```python
def test_selected_revision_has_required_cells(selected_slice, expected_indices):
    assert set(selected_slice.cell_indices) == set(expected_indices)
```

- [ ] Chạy `PYTHONPATH=src .venv/bin/pytest tests/unit/pipelines/silver_weather tests/integration/silver tests/contract/infra/test_silver_weather_dag.py -q`; xác nhận fail regression mới.
- [ ] Pin evidence và select trước normalize, index-align predecessor đúng selection;
  nếu hai source candidates ngang authority nhưng values khác thì block/report,
  không chọn tùy thứ tự row. Tăng algorithm version thành
  `weather-normalize-aggregate-v4-coverage`, giữ bounded MERGE/checkpoint.
- [ ] Áp dụng eligibility/supersession cho cả candidate mới và observation target
  mà `preference.py` đọc. GSMaP revision cũ đã bị thay thế không được loại ERA5
  fallback khi revision mới invalid. Giữ lịch sử không có nghĩa cho mọi revision
  cũ cùng tham gia policy hiện hành.
- [ ] Bổ sung weights chỉ các cell/basin/version còn thiếu; cell identity cũ giữ
  nguyên. Scoped repair nhận month allowlist gồm tháng bị sửa và tháng kế tiếp nếu
  predecessor 00 UTC thay đổi; vẫn đọc thêm giờ cuối tháng trước.
- [ ] Audit repair dùng job `silver_weather_coverage_repair`, signature chứa month
  allowlist/repair plan. Không đánh dấu một tháng pilot là cả normal build thành công.
  Manifest ghi selected source objects/slices và coverage requirement.
- [ ] Predecessor ERA5 phải có cell selection tương thích với giờ mới. Pilot
  một tháng có thể cần bổ sung giờ cuối tháng trước; report dependency và chi phí
  fetch bổ sung, không lấy array cũ thiếu cell để ép phép trừ ra kết quả.
- [ ] Giữ Silver old revision như lịch sử theo schema; nghiệm thu query active
  selection, không SUM cả revision. Reader/consumer phải có cách resolve selected
  slice từ evidence đã pin; nếu chưa có thì chưa qua gate production.
- [ ] Test Spark bảng tạm cho boundary hour, replay, fallback, old/new revision,
  source ngoài tháng bị chặn. Sau đó mới pilot một tháng trên catalog thật.

## Task 8 — Rollout, đối soát và bàn giao

**File tạo:** `docs/runbooks/aoi_coverage_repair.md`.
**File sửa:** README, `docs/pipeline_architecture_and_roadmap.md`,
`docs/pipeline_performance_optimization_log.md`, `docs/silver_layer_progress_summary.md`,
`docs/implementation_priority_todo.md`. Chỉ cập nhật trạng thái thực sự đã nghiệm thu.

- [ ] Runbook ghi baseline snapshots/artifacts; liệt kê source/action, scope,
  expected object counts, retention và gap không recover được. Lệnh audit/plan/apply
  phải dùng option đã test trong CLI, không copy JSON dự kiến trước implement.
- [ ] Dừng lịch tạo run mới, chờ task đang ghi kết thúc trước recreate; pause
  không dừng task đang chạy. Rebuild Airflow, cập nhật Spark source theo mount;
  không `down -v` hoặc build mọi image không liên quan.
- [ ] Không resume request v3 đã pin ba input bằng job v4 đòi thêm metadata như
  cùng một build. Tạo repair run mới với plan/signature mới; giữ run/manifest cũ
  như evidence lịch sử. Preflight reject request/config/algorithm không khớp.
- [ ] Rollout theo thứ tự: audit baseline → AOI → registry → HydroRIVERS subset/
  Bronze → GSMaP 1 ngày/ERA5 1 tháng → Silver pilot → đối soát → các batch tiếp.
- [ ] Kiểm Trino: không mất 179 basin; 16 reach baseline đủ; mọi local cell có
  registry; required cell set của pilot đủ, array/value alignment và variable đúng;
  active Silver không duplicate logical observation, ERA5 boundary hour hợp lệ.
- [ ] Đo coverage riêng từng basin/nguồn, nhất là hai basin thiếu; không ép phải
  100% valid-value nếu provider thật sự nodata. Distinguish spatial completeness
  khỏi scientific availability/validity.
- [ ] Retry pilot phải skip/reuse hoặc repair có giới hạn; đang dở không chốt success.
  Report count/thời gian/bytes provider thật, không suy từ count cell.
- [ ] Nếu pilot không qua, giữ snapshots mới/cũ để điều tra; rollback chỉ đúng
  output/version đã kiểm soát và không có concurrent writer. Không rollback toàn stack.

## Gate hoàn tất

- [ ] AOI national phủ local, geometry hợp lệ, missing basin IDs rỗng.
- [ ] Source-grid selection lấy đủ local cells và không đổi ID/index cũ.
- [ ] Planner phát hiện gap cũ kể cả watermark ở hiện tại; không refetch object đủ.
- [ ] HydroRIVERS thiếu được bổ sung, downstream ngoài AOI phân loại đúng.
- [ ] Pilot GSMaP/ERA5 đủ expected cells, có DQ/lineage/manifest và replay đúng.
- [ ] Silver pin/select đúng repaired revisions, không dùng manifest v3 cho input mới.
- [ ] Full repair chỉ được ghi hoàn tất khi mọi item trong phạm vi có evidence;
  item unrecoverable còn gap thì report partial, không tự đổi thành no-data hợp lệ.

**Checkpoint đề xuất:** Task 1–2 (AOI), Task 3 (Static), Task 4–6 (Weather),
Task 7–8 (Silver/pilot). Các task phải qua test trước khi áp dụng dữ liệu thật.
