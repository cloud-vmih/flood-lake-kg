# Silver Facilities

Pipeline này chuẩn hóa các cơ sở thiết yếu từ OSM Bronze và tạo quan hệ giữa
facility với basin L12. DAG chỉ điều phối; Spark/Sedona đọc snapshot đã pin,
xử lý hình học, kiểm tra chất lượng và ghi hai bảng Silver.

Để nạp thêm cao đẳng và đại học từ PBF đã lưu, trigger `static_source_to_bronze` với `{"source_id":"geofabrik_vietnam_snapshot"}`. Phiên bản policy OSM mới khiến Bronze parse lại đối tượng nguồn đã có ở Raw. Chờ Bronze thành công rồi trigger `silver_facilities` với `{}` để đưa `amenity=college` và `amenity=university` vào nhóm `education` và gán basin. Đối chiếu kết quả trong `silver.dim_facility` và `silver.facility_basin`.

## Luồng xử lý

```text
plan input snapshots + OSM revision
  → submit Spark/Sedona
  → normalize OSM facility + filter exposure AOI
  → spatial link to silver.dim_basin
  → DQ + quarantine
  → MERGE silver.dim_facility + silver.facility_basin
  → write complete-bundle manifest
  → Meta audit/lineage
```

## Bảng

- `silver.dim_facility`: một dòng cho mỗi facility ID/version; `capacity` và
  `criticality_level` chỉ có giá trị nếu nguồn cung cấp trực tiếp.
- `silver.facility_basin`: một dòng cho mỗi cặp facility/basin version; facility
  nằm trên ranh giới có thể liên kết với nhiều basin.
- `quarantine.rejected_rows`: evidence cho dòng bị loại bởi quality rule.

Không cần River Network. Khoảng cách tới stream/outlet để null ở phiên bản đầu.
Chạy lại cùng input/config sẽ skip sau khi Meta ghi nhận đủ hai output; retry sau
partial commit dùng MERGE theo business key và chỉ được xem là hoàn tất khi manifest
xác nhận cả bundle.

Nếu không có facility hợp lệ trong AOI hoặc không tạo được quan hệ facility-basin
hợp lệ, run được ghi trạng thái `no_data` kèm lý do và quality evidence. Run này
không publish hay mượn snapshot Silver cũ để giả làm bundle mới; dữ liệu bị reject
vẫn có thể được lưu riêng trong quarantine. Log Spark ghi thời gian đọc input,
chuẩn hóa/spatial join, DQ, publish và ghi manifest; runtime ghi thời gian audit
Meta. Trước khi merge, danh sách facility ID của batch được dùng để giới hạn các
version hiện hành cần đóng; MERGE vẫn dùng business key để retry an toàn.

## Cấu hình và thứ tự đọc

1. `config/pipelines/silver/facilities.yaml`: source OSM, tag allowlist, AOI và version.
2. `airflow.py`: DAG manual gồm plan và execute.
3. `runtime.py`: pin input, chọn revision, submit, xác minh manifest và audit Meta.
4. `spark_job.py`: Spark application boundary, DQ, publication và manifest.
5. `reader.py`: đọc đúng OSM/Meta/basin snapshots trong request.
6. `transform.py`: chuẩn hóa facility và spatial join với basin.
7. `quality.py`: quality plans và exact output projections.

## Chạy và kiểm tra

DAG ID: `silver_facilities` (manual trigger). DAG tạo mới ở trạng thái pause; bật
nó trong Airflow khi Spark gateway, Polaris, MinIO và bảng đầu vào đã sẵn sàng.

### Chạy sau khi checkout hoặc merge nhánh

Mã nguồn và YAML được mount từ repo vào Airflow và Spark container. Với thay đổi
hiện tại không cần build lại Docker image. Trên máy đã có dữ liệu lakehouse:

```bash
make lakehouse-init
make lakehouse-up
make spark-up
docker compose exec -T airflow-api-server airflow dags trigger silver_facilities
```

Máy mới cần dựng AOI trước (`make lakehouse-aoi`, xem hướng dẫn ở README gốc),
và nạp các input cần thiết vào `bronze.osm_feature_raw`, `meta.source_objects`
và `silver.dim_basin`. DAG sẽ tự đọc cấu hình mới sau khi checkout/merge; nếu DAG
processor chưa nhận file mới thì khởi động lại `airflow-dag-processor`.

`algorithm_version` hiện là `facilities-normalization-v2`. Version này nằm trong
build signature và `facility_version`: với lakehouse đang có output v1, lần chạy
đầu sẽ tạo output version mới và giữ lịch sử cũ; chạy lại cùng input/config v2 sẽ
skip. Chỉ tăng version khi thay đổi logic làm đổi ý nghĩa hoặc giá trị output.
Đổi README, log hay tối ưu không làm thay đổi output thì không cần bump version.
Chỉ cần build lại image nếu thay Dockerfile hoặc dependency, không phải khi sửa
Python/YAML đang được bind-mount.

Kiểm thử hẹp:

```bash
.venv/bin/pytest tests/unit/pipelines/silver_facilities tests/integration/silver/test_facilities_transform.py tests/integration/silver/test_facilities_publish.py tests/contract/infra/test_silver_facilities_dag.py -q
```

Integration tests cần PySpark/Sedona; nghiệm thu dữ liệu thật cần chạy DAG trên AOI
và kiểm tra hai bảng cùng các quality/lineage rows trong Meta.

## Kết quả nghiệm thu lakehouse

Chạy thủ công ngày 2026-11-28 trên Spark 4.1.3/Sedona 1.9.1 với các input
snapshot đã pin:

| Bảng | Snapshot | Số dòng đã publish |
| --- | ---: | ---: |
| `silver.dim_facility` | `4164424479999938243` | 136 |
| `silver.facility_basin` | `2751715342912570993` | 128 |

- Nguồn OSM được chọn: `7e4e77742438750f8087c97439b1fe19cad90f27cd07a498e1036ed3b4c49449`.
- Đã đọc 3,681 OSM rows; 136 facility được giữ và 128 quan hệ basin được tạo.
- Meta ghi run `silver-facilities-4a0817e78c9ac45e50da` là
  `succeeded_with_warning`; quality evidence, ba input refs và hai output refs
  đều được lưu.
- Trino xác nhận 0 duplicate facility key, 0 orphan facility relation,
  0 orphan basin relation và 0 capacity được điền khi nguồn không cung cấp.
- Replay cùng build hoàn tất thành công trong khoảng 2 giây, không submit Spark
  application mới và không tạo thêm pipeline run; kết quả được skip theo build
  signature đã hoàn tất.
- Thời gian task execute của lần publish đầu khoảng 131 giây, gồm thời gian
  submit/chạy Spark. DAG được trả về trạng thái paused sau hai lần chạy thủ công.

Cảnh báo quality được giữ nguyên để tra cứu trong `meta.quality_results`; chúng
không chặn publish. Đây là nghiệm thu trên dữ liệu lakehouse hiện có, không phải
cam kết về độ mới của snapshot nguồn.

### Xác nhận sau khi sửa bước publish

Ngày 2026-11-28, bản sửa checkpoint DataFrame trước khi so sánh/merge đã chạy
thành công trên cùng build signature:

| Bảng | Snapshot mới | Số dòng trong snapshot |
| --- | ---: | ---: |
| `silver.dim_facility` | `3852501225576457953` | 272 |
| `silver.facility_basin` | `2618608380447759386` | 256 |

- Run Airflow `facilities-root-cause-20261128` thành công; thời gian task
  execute khoảng 191 giây. Manifest:
  `s3://staging/silver/silver_facilities/silver-facilities-24f984336fbba721bfb2/result.json`.
- Run kế tiếp `facilities-compact-publish-20261128` được skip theo cùng build
  signature; không tạo Spark application hay ghi thêm snapshot.
- Unit/contract suite sau bản sửa: 27 test pass. `git diff --check` pass.
- Số dòng snapshot gồm các phiên bản lưu trong bảng; không nên hiểu là số
  facility/basin relation hiện hành nếu chưa lọc theo cờ phiên bản hiện hành.

### Chạy lại trên lakehouse theo algorithm v2

Ngày 2026-11-30, DAG `silver_facilities` chạy với
`algorithm_version: facilities-normalization-v2` để không skip bundle theo
signature của v1. Run Airflow `manual__2026-11-30T12:36:39.783661+00:00`
hoàn tất thành công; Meta audit ghi trạng thái `succeeded_with_warning`.

| Bảng | Snapshot | Số dòng trong snapshot |
| --- | ---: | ---: |
| `silver.dim_facility` | `8782246258710677052` | 408 |
| `silver.facility_basin` | `103576176707231818` | 384 |

- Manifest `s3://staging/silver/silver_facilities/silver-facilities-d02dca7be75783fb6dd7/result.json`
  xác nhận bundle đủ hai output.
- Các kiểm tra fatal/reject trong manifest đều pass. Warning capacity thiếu có
  136 dòng và warning khoảng cách stream/outlet thiếu có 128 dòng; các giá trị
  này giữ null đúng thiết kế.
- Số dòng snapshot có cả các version lịch sử. Vì version thuật toán đổi từ v1
  sang v2, các facility được tạo version mới; cần lọc version hiện hành khi
  thống kê nghiệp vụ.
