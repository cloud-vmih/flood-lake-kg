# Tách DAG River Silver

1. Định nghĩa hợp đồng cho ba Spark stage. Core đăng ký ba bảng như trước. OSM
   chỉ ghi reach dimension, thủy lực chỉ ghi edge. Unit test kiểm tra tập snapshot,
   khóa build riêng và đường tương thích cho request cũ.
2. Airflow lập kế hoạch nguồn một lần, ghi core trước và cho hai enrichment đọc
   snapshot core có audit thành công. Mỗi stage có audit, manifest và retry riêng.
3. Spark giữ QA topo và overlay trong core. OSM chạy spatial match trên reach
   đã chuẩn hóa. Thủy lực lấy edge đã xác minh, đọc DEM và chạy QA của metrics.
4. Chạy unit, contract, integration và smoke trên Iceberg tạm. Kiểm tra DAG parser
   trong image Airflow. Ghi rõ cách clear từng task và điều kiện skip trong README.
