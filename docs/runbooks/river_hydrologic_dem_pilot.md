# River DEM routing — pilot và điều kiện rollout

Code đã có method mới, **chưa mặc định bật hoặc được duyệt cho production**.
`config/pipelines/silver/river_network.yaml` vẫn dùng `endpoint_pixel` qua default.
Không unpause/recreate hoặc chạy lại Silver tự động trong việc triển khai này.

## Phần đã có

- Shared kernel `shared/geospatial/hydrology.py`: metric grid, conditioning/D8,
  accumulation, physical DEM riêng, resource gate, artifact checksum/lock/cache.
- `silver_river/hydraulics.py`: một snapped cell cho node dùng chung, matching có
  connectivity/corridor/ambiguity/budget, trace path và physical-profile QA.
- `silver_river/hydraulic_job.py`: singleton native Spark-worker job, bounded
  reach metadata, native budget trước đọc Raw, Parquet node/path diagnostics.
- Spark job giữ method cũ và hỗ trợ opt-in method mới; pilot chưa được approve sẽ
  giữ artifact/manifest nhưng block business commit với `pilot_not_approved`.
- Nullable schema evolution chỉ thêm các trường cuối bảng, giữ dữ liệu/version cũ.
- Static Feature có consumer opt-in với artifact signature, matching signature,
  hash geometry nguồn và CRS; legacy `abs()` giữ số liệu cũ, có method/audit rõ.

## Cài và kiểm thử

Dev tùy chọn (không tự cài vào Airflow):

```bash
python -m pip install -e '.[dev,hydrology]'
NUMBA_NUM_THREADS=1 OMP_NUM_THREADS=1 pytest -q tests/unit/shared/geospatial/test_hydrology.py tests/unit/pipelines/silver_river tests/unit/pipelines/silver_static_features/test_hydrology_features.py
```

Spark image pin PySheds0.5, Numba0.61.2, SciPy1.15.3, NumPy2.2.6 và dependency
Python3.10 tương thích. Image đặt cache JIT vào `/tmp/flashflood-numba-runtime`;
cache import lúc build nằm riêng để không tạo thư mục root-owned cho worker.
Native array estimate mặc định bị chặn128MiB trong adapter, độc lập policy budget.
Estimate không bao gồm đầy đủ JVM/JIT/Python imports; phải xem RSS và cgroup thật.

```bash
make spark-build
docker compose run --rm --no-deps \
  -v "$PWD/dataset/lakehouse/staging/spark-checkpoints:/opt/flashflood/spark-checkpoints:z" \
  spark-submit --master 'local[1]' --driver-memory 512m \
  /opt/spark/jobs/smoke_river_hydrology.py
```

Smoke dùng TIFF giả, kiểm DQ bằng chiều dài path khác chiều dài nguồn, kiểm chặn
pilot chưa duyệt và publish/replay bảng Iceberg tạm. Không ghi catalog production.
Build image không tự cập nhật các container đang chạy. Chỉ recreate gateway/worker
sau khi xác nhận không có Spark application đang chạy; ingest Airflow không cần
restart chỉ để thử native kernel.

## Config opt-in

Không bật trong canonical config trước khi review pilot. Ví dụ overlay:

```yaml
hydraulic_method: dem_d8_topology_snap_v1
hydrology:
  domain_id: reviewed-pilot-domain-v1
  domain_bbox_wgs84: [103.229416666666, 21.971083333333, 103.3185, 22.108083333333]
  routing_policy:
    metric_crs: EPSG:32648
    resolution_m: 30.0
    backend_version: '0.5'
    algorithm_version: dem_d8_v1
    max_cells: 350000
    max_memory_bytes: 134217728
    domain_complete: false
  matching_policy:
    search_radius_m: 300.0
    min_contributing_area_km2: 0.1
    max_candidates_per_node: 64
    max_assignment_states: 20000
    max_total_trace_cells: 500000
    max_corridor_deviation_m: 750.0
    max_conditioning_delta_m: 20.0
    max_profile_rise_m: 2.0
    max_profile_ascent_m: 10.0
    allow_local_domain_metrics: true
  max_reaches: 2000
  publish_enabled: false
  approval_version: null
```

Đây là **tham số thử, không phải ngưỡng production đã được duyệt**. Domain bbox
không chứng minh coverage upstream hoàn chỉnh; pilot giữ `domain_complete=false`.
`allow_local_domain_metrics=true` chỉ cho numeric warning khi trace nội miền đã
được chứng minh; boundary/nodata/negative/profile bất thường vẫn null. Không dùng
flag domain_complete như cách né việc kiểm tra upstream ngoài domain.

DAG hiện giữ hai task plan/publish; các phase prepare artifact/matching chạy trong
Spark application. Airflow chỉ pin snapshots/config và nhận refs/counters, không
chạy conditioning trong scheduler, không đưa raster arrays qua XCom.

## Pilot thật 17/11/2026

Đã thử 14 reach/15 node gồm seed41125576,41124438,41126903 và context hai hop.
Dùng hai Raw tile N21_E103/N22_E103 đã có; kiểm SHA256 archive và raster input.
Pilot đầu domain nhỏ có node ngoài coverage nên cả component bị giữ null. Đã
mở domain để phủ toàn geometry context + khoảng buffer, giữ nguyên max snap500m.

Chạy9 tổ hợp radius100/300/500m × threshold0,1/0,5/1km². Mạng D8/artifact có thể
build và reuse, nhưng **chưa có assignment toàn component đạt đủ ràng buộc**:

| Thử nghiệm | Kết quả |
| --- | --- |
| Radius100m | Có node không có channel candidate |
| Radius300m, threshold0,1km² | Không có assignment nối đúng tất cả nhánh (`wrong_branch`) |
| Radius300m, threshold0,5/1km² | Có node không có candidate |
| Radius500m, threshold0,1km² | Vượt candidate budget64/node; không tự cắt bớt rồi coi là chắc chắn |
| Radius500m, threshold0,5/1km² | Có node không có candidate |

Các reason trên áp dụng ở component: một node thiếu có thể block toàn component,
không có nghĩa cả14 endpoint đều không có candidate. Xem `candidate_count` từng
node trong Parquet để phân biệt. Không tự nới radius/budget hoặc hạ QA để lấy số.

Cold thử đầu62,5s; các tổ hợp sau1,9–2,5s khi reuse routing artifact; đây không phải
benchmark toàn pipeline. Array estimate61.297.920bytes, native process RSS đỉnh
394.543.104bytes trên host; khác với RSS JVM và tổng memory Spark worker/container.
Accumulation vẫn `local_to_domain`, không phải area upstream toàn hệ thống.

Evidence:
- `dataset/qa/river_hydrology_pilot_20261117.json`
- `dataset/qa/river_hydrology_pilot_20261117.png`
- `dataset/lakehouse/staging/spark-checkpoints/river-hydrology-pilot-20261117/output-covered/pilot-results.json`
- Artifact routing và Parquet matching nằm dưới `output-covered/artifacts/`.

Script `spark/jobs/pilot_river_hydrology.py` nhận JSON metadata reach và tile đã
pin (`--input`), lưu artifacts/summary (`--output`), không gọi publisher. Credentials
chỉ lấy từ environment, không ghi vào input JSON. Endpoint và local paths phải
phù hợp nơi thực thi; JSON trong host pilot không tự dùng được trong container.

## Gate chưa đạt và việc tiếp theo

Chưa chốt production thresholds, chưa đổi method default, chưa publish lại
River/Static Feature/Tc. Cần review vị trí node không có candidate và sự khác biệt
mạng D8 với topology HydroRIVERS (đặc biệt vùng hồ/phẳng); nếu cần thay domain,
DEM conditioning hoặc nguồn hydro-conditioned DEM thì phải tạo pilot/version mới.
Không đảo geometry hoặc lấy abs để ép pass. Ghi lại các trường hợp chưa giải được.

Chỉ khi có assignment/profile đáng tin cậy trên cả seed và holdout mới pin matching
policy/approval_version, duyệt publish_enabled và tạo River version mới. Existing
Silver snapshots vẫn giữ để so sánh/rollback; không reset Raw hoặc Bronze.

## Verification release

Full suite1.125passed/2skipped; warnings gồm8deprecation từ PySheds và1NumPy
binary-size warning có sẵn. Ruff/diffcheck qua. Spark image thực tế đã chạy
worker/DQ/Parquet join và publish/replay bảng Hadoop-Iceberg tạm thành công; native
worker high-water RSS474.521.600bytes ở smoke, container không bị OOM.

Pilot dữ liệu thật được lặp trên đúng image Python3.10: routing signature và
matching kết quả trùng host; peak native RSS459.251.712bytes. Gate topology vẫn
không đạt, không chọn production thresholds. Đây là domain nhỏ, không chứng minh
RAM/thời gian cho toàn Sơn La. Không restart gateway/worker hoặc Airflow đang chạy.

Image Spark và Airflow mới được build sẵn; service hiện tại chưa được recreate.
Trước khi cập nhật runtime phải đợi các job đang chạy hoàn tất. Image Spark đọc
source bằng bind mount, Airflow package cần image mới khi recreate. Default
River vẫn legacy; không trigger mới chỉ để biến mọi null thành có số.
