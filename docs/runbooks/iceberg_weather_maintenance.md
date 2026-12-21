# Bảo trì manifest và Parquet của weather Iceberg

DAG `iceberg_weather_maintenance` kiểm vào phút 35 mỗi giờ, chỉ có một run hoạt động và không chạy bù lịch cũ khi Docker được bật lại. Mặc định DAG được tạo ở trạng thái pause và lịch chạy dùng `inspect`. Chế độ này đo file và lưu báo cáo, không khởi tạo job Spark. [Kế hoạch và baseline](../superpowers/plans/2026-12-16-iceberg-manifest-parquet-maintenance.vi.md).

## Chạy kiểm tra trước

Khi Airflow và Trino đã sẵn sàng, tạo pool một slot cho các lượt bảo trì Meta. Stack mới có pool này trong bước `airflow-init`.

```bash
docker compose exec airflow-scheduler airflow pools set weather_maintenance 1 \
  'Iceberg weather maintenance'
docker compose exec airflow-scheduler airflow dags unpause iceberg_weather_maintenance
docker compose exec airflow-scheduler airflow dags trigger iceberg_weather_maintenance \
  --conf '{"mode":"inspect"}'
```

Xem `inspect_tables` và `verify_and_record` trong Airflow. Báo cáo chi tiết nằm ở `staging/maintenance/weather_iceberg/<run_key>/inspection.json`. Chỉ số gồm manifest, file dữ liệu, delete file, số commit trong 24 giờ và số file thêm trên mỗi 1.000 dòng. Lượt kiểm tra thủ công vẫn đo lại khi lượt scheduled đã đo trước đó.

## Chạy thử gom một bảng

Khi backfill PDIR đã hoàn tất và stack ít tải, bật Spark gateway riêng. Lệnh này dùng lại image Spark hiện có và không cần recreate Airflow.

```bash
docker compose --profile maintenance up -d --no-deps spark-maintenance-gateway
docker compose exec airflow-scheduler airflow dags trigger iceberg_weather_maintenance \
  --conf '{"mode":"apply","tables":["meta.pipeline_runs"]}'
```

Job chỉ chọn một thao tác trong mỗi run. Nếu cùng cần gom cả hai loại file, gom Parquet trước và xét lại manifest ở run sau. `meta.source_objects` và `meta.quality_results` có thể chọn thủ công sau khi đã kiểm thử trên `meta.pipeline_runs`. Mỗi thao tác `rewrite_data_files` giới hạn tối đa 256 file, một nhóm chạy đồng thời và 5 phút thời gian Spark. `rewrite_manifests` chỉ chạy từ 128 manifest. File thời tiết lần lượt vẫn được xuất bản theo các lượt ingest hiện tại.

Để thử Parquet Bronze, chọn một nguồn và tháng cũ. Chỉ thực hiện khi file sống thuộc rõ nguồn và tháng theo bảng metadata của Iceberg. `bronze_scope_unverified` nghĩa là còn file lẫn nguồn hoặc tháng, bounds thiếu hoặc chưa đủ file nhỏ trong phạm vi.

```bash
docker compose exec airflow-scheduler airflow dags trigger iceberg_weather_maintenance \
  --conf '{"mode":"apply","tables":["bronze.weather_raster_slice"],"bronze_scope":{"source_id":"gsmap","month":"2023-07"}}'
```

`offline_backfill_active`, `writer_busy` và `low_memory` là trạng thái hoãn. Lượt `apply` kế tiếp có thể kiểm lại. `commit_outcome_unknown` yêu cầu kiểm tra `$history`, `$snapshots` và biên nhận trước khi chạy tiếp. Cơ chế hiện tại giữ audit, file Raw và snapshot đã ghim cho replay. Bảo trì chỉ ghi biên nhận riêng vào `staging`, nên Silver incremental nhận tiếp manifest từ ingest như trước.

## Bật ghi theo lịch sau pilot

Đổi `scheduled_mode` trong [cấu hình](../../config/maintenance/weather_iceberg.yaml) thành `apply` khi số file giảm, số dòng/khóa đối chiếu bằng nhau và latency đọc/ghi đạt các tiêu chí trong plan. Lúc đó Meta trong danh sách tự động và manifest Iceberg được xét mỗi ngày. Bronze Parquet vẫn dùng trigger chỉ định phạm vi; Silver Parquet tiếp tục đo cho tới khi có đủ benchmark. Muốn quay về chỉ đo, đặt lại `scheduled_mode: inspect`. Muốn dừng lịch, pause DAG.

Backfill thủ công PDIR và GSMaP Standard đã có kích thước batch Raw riêng. Với đủ object, PDIR gộp 12 object/lượt publish và GSMaP Standard gộp 48. Kiểm tra `weather_raw_publish_timings` và chỉ số file mới theo ngày để biết số commit và file ghi giảm thế nào trên tập thật. Live, catchup tự động và repair dùng giới hạn hiện tại. Các lần backfill offline xuất Parquet riêng để hiệu chỉnh ngưỡng dùng job khác.

## Đối soát lượt Weather còn `running`

Khi Airflow đã báo lỗi mà `meta.pipeline_runs` vẫn ghi `running`, kiểm tra log cuối lượt. Các DAG dùng chung `meta.pipeline_runs` và `meta.lineage_edges` nên có thể xung đột khi chốt audit dù đã commit dữ liệu. Khi hai bảng này gặp lỗi xung đột commit, writer đọc lại snapshot và chờ có giãn cách trước khi thử tiếp, tối đa sáu lần ghi.

- Ghi nhận `succeeded` khi manifest kết quả khớp run và đầu vào, các snapshot đã công bố vẫn tồn tại, đồng thời có đủ DQ và lineage.
- Ghi nhận `failed` nếu Airflow đã kết thúc với lỗi và có bằng chứng lượt Silver bị gián đoạn. Giữ nguyên manifest đang chờ và receipt hiện có để lần chạy lại tiếp tục hoặc bỏ qua đúng dữ liệu đã xử lý.
- Giữ trạng thái để theo dõi nếu Airflow còn xử lý hoặc bằng chứng chưa đủ để kết luận. Đối chiếu thêm audit, snapshot và receipt trước khi sửa trạng thái hay trigger lại.

Với `tomorrow_forecast_archive`, audit ghi theo từng receipt. Nếu DAG cha thất bại, vẫn có thể chốt audit cho receipt có ID khớp, checksum Raw, snapshot Bronze, DQ và lineage đã được đối chiếu. Duy trì trạng thái của DAG cha và offset Kafka riêng để lần chạy sau xử lý phần còn lại.
