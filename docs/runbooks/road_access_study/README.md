# Độ phủ điểm tiếp cận và đường đến cơ sở y tế tại Sơn La

Phép đo dùng mạng ô tô `road-6f0fce19456259cfe362`, trạng thái CURRENT 3h trong [bản phát lại 01 giờ ngày 27/07/2025](http://127.0.0.1:8097/routing?release=risk-release-41cddc13efda9d92abd9ff93bb9275e88d8021c03abf850ebe19b3b0d09c76e1&target=2025-07-26T18%3A00%3A00Z) theo giờ Việt Nam, địa giới 75 xã/phường và WorldPop 2025. Danh mục bổ sung được ghép thử trên phiên bản đường này. Kết quả dùng cho đồ án. Chưa xác minh khả năng đi lại thực tế, cổng vào, sức chứa hay tình trạng hoạt động của cơ sở tại thời điểm đó.

## Xem trên web

Trong **So sánh tuyến**, mở **Tìm thêm bản, trường học theo xã**. Gõ tên bản, trường hoặc xã, có thể bỏ dấu. Chọn A hoặc B. Web gửi tọa độ như ghim tự chọn để API kiểm tra lại trên đúng mạng của giờ đang xem. Giữ nguyên danh sách gốc và cách bấm trực tiếp trên bản đồ. Mỗi lần chỉ hiện tối đa 25 kết quả, nhập thêm để thu hẹp.

## Từ điểm nguồn đến ghim mô phỏng

| Nhóm trong ranh tỉnh | Điểm xét | Ghép được | Quá 100 m | Nhiều cạnh gần ngang nhau |
|---|---:|---:|---:|---:|
| Dân cư có sẵn | 70 | 47 | 12 | 11 |
| Công trình có sẵn | 105 | 73 | 17 | 15 |
| Dân cư bổ sung sau lọc trùng | 1.923 | 878 | 939 | 106 |
| Trường học bổ sung sau lọc trùng | 5 | 4 | 0 | 1 |

Từ [GeoNames Việt Nam](https://download.geonames.org/export/dump/) và [OpenStreetMap qua Geofabrik](https://download.geofabrik.de/asia/vietnam.html), bộ [GeoJSON nguồn](../../../config/pipelines/silver/road_candidates.geojson) giữ 2.250 địa danh và 39 công trình có tên. Bộ đọc Silver lọc trùng trước khi ghép. [Danh mục hiển thị](../../../web/dashboard/public/geography/route-candidates.json) có 882 ghim bổ sung tại 74 xã, phường. Xã Phiêng Khoài dùng một điểm dân cư có sẵn. Tính cả 47 điểm dân cư gốc đã ghép, có 925 điểm dân cư trong 75/75 xã, phường, so với 26/75 trước đây. Một xã có điểm đại diện vẫn có thể còn nhiều bản chưa có điểm.

- [55 điểm cũ cần rà soát](access_review.csv) và [1.046 ứng viên mới chưa ghép](candidates_review.csv) có tọa độ, mã cạnh, khoảng cách và kết quả. Khi chỉ có một ứng viên trong bán kính hoặc toàn bộ đều quá xa, cột cạnh thứ hai để trống. Ưu tiên kiểm tra cổng của 6 cơ sở y tế mơ hồ. Chỉ gộp các cạnh sát nhau nếu cùng chiếu vào đúng một nút đồ thị. Giữ bán kính 100 m và ngưỡng chênh lệch 3 m.
- [Danh sách 45 công trình cần xác minh](destinations.csv) gồm 22 cơ sở y tế (16 ghép được), 14 cơ sở giáo dục (10), 7 công trình công cộng (5) và 2 nơi có nhãn trú ẩn (1). Có 32 điểm đã ghép và **0 điểm sơ tán được xác minh**. Các nhóm này là tập con của danh mục công trình. Phép đo đường đến y tế chỉ dùng 16 cơ sở y tế đã ghép trong tỉnh.
- [Quyết định 2749/QĐ-UBND](https://storage-vnportal.vnpt.vn/sla-ubnd/5329/SAM2023/2026/Q%C4%90/2749-Q%C4%90.pdf) và [bản tin về sơ tán tại Sơn La](https://phongchongthientai.mard.gov.vn/Pages/son-la-lu-quet-bat-ngo-khien-hang-tram-ho-dan-phai-di-so-tan.aspx) chưa đủ để xác nhận từng tọa độ trong danh mục. Đưa điểm đã đối chiếu riêng vào `reviewed_points_path`. Danh mục bổ sung không được tự gắn cờ đã xác minh.

## Vì sao ba xã mất nhiều đường kết nối?

[Bảng theo xã](population_access.csv) tính tỷ lệ chiều dài đường trong mỗi xã từ đó không thể đến bất kỳ cơ sở nào trong tập 16 điểm y tế. Duyệt ngược đồ thị có hướng từ vị trí trên cạnh ở từng cơ sở, cho phép tuyến đi qua phần đệm ngoài tỉnh. Tính phần chiều dài còn nối được theo vị trí cắt dọc cạnh, rồi tổng hợp theo chiều dài trong xã ở EPSG:32648. Cạnh cắt ranh được phân bổ theo tỷ lệ. Mẫu số gồm cả chiều dài các đoạn bị loại.

| Xã | Mạng cơ sở | Chỉ loại vì thiếu đánh giá lưu vực | Chỉ loại các chiều có trạng thái chưa rõ | Bản công bố |
|---|---:|---:|---:|---:|
| Kim Bon | 35,37% | 94,17% | 94,17% | 94,17% |
| Ngọc Chiến | 0,56% | 23,46% | 89,80% | 89,80% |
| Tân Phong | 40,27% | 87,04% | 87,04% | 87,04% |

Thử bỏ giới hạn một chiều trên mạng cơ sở cho cùng tỷ lệ ở ba xã. Chỉ loại các chiều thuộc `EXCLUDED_UNKNOWN` đã tái hiện mức thiếu của bản công bố. Tại Kim Bon và Tân Phong, riêng `BASIN_ASSESSMENT_UNKNOWN` đủ tạo ra chênh lệch. Tại Ngọc Chiến, phải xét thêm `KG_ROAD_COVERAGE_MISSING` hoặc `ROAD_MAPPING_INCOMPLETE` mới tái hiện mức 89,80%. Các nhóm có thể chồng lấp. Không cộng các tỷ lệ thành phần. Cần rà soát phạm vi Assessment và quan hệ đường với lưu vực trước khi kết luận về cô lập.

## Bao nhiêu dân cư có đường đến y tế?

Lấy tâm các ô WorldPop có dân số dương trong tỉnh. Tìm đường đủ điều kiện gần nhất trong 100 m trước khi xét đóng đường. Nếu chênh lệch với cạnh thứ hai không quá 3 m, phép đo dân số giữ ô đó trong nhóm mơ hồ, kể cả tại nút chung. Không chuyển sang đường khác khi cạnh gần nhất bị loại. Cách này thận trọng hơn phép ghép ghim. Chưa mô hình hóa đường đi bộ từ nhà ra đường hay năng lực tiếp nhận của cơ sở.

| Chỉ tiêu | Dân số ước tính, làm tròn | Tỷ lệ toàn tỉnh |
|---|---:|---:|
| Tổng trong ranh | 1.314.282 | 100% |
| Quá xa đường phù hợp | 241.303 | 18,36% |
| Có nhiều cạnh khó phân biệt | 117.291 | 8,92% |
| Ghép được với đường | 955.687 | 72,72% |
| Đến được y tế trên mạng cơ sở | 942.628 | 71,72% |
| Đến được y tế ở mốc phát lại | 928.946 | 70,68% |

Hai dòng cuối là hai phép đo trên cùng tập đã ghép. Chênh lệch ước tính 13.683 người. Phần 29,32% còn lại ở giờ phát lại gồm cả các ô thiếu bằng chứng để ghép vào đường. Không thể dùng tỷ lệ này làm tỷ lệ dân số bị cô lập. Trong CSV, cột kết thúc bằng `_missing_pct` đo chiều dài đường. Các cột `base`, `published` và các biến thể loại trừ đo dân số đi tới được cơ sở y tế. `expanded` thử thêm cơ sở y tế ghép mới, hiện chưa có thêm điểm đủ điều kiện.

## Áp dụng vào lakehouse

Dưới đây là cách công bố theo luồng thử nghiệm hiện có. [Kiến trúc đích](../../pipeline_architecture_and_roadmap.md#26-danh-mục-dân-cư-và-công-trình-dùng-chung-cho-kg-và-định-tuyến) bổ sung danh mục dân cư qua Raw → Bronze → Silver và đưa các cơ sở đủ căn cứ qua `silver_facilities`. Với luồng đã triển khai, [chạy theo trình tự này](../../../src/flashflood_data/pipelines/silver_settlements/README.md#chạy-lần-đầu) để KG và định tuyến ghim cùng phiên bản hai danh mục.

Dùng hai DAG hiện có `silver_road_access_points` và `silver_road_routing_profile` trên cùng phiên bản Road. Sau khi cả hai đã audit thành công, chạy `kg_graph_sync` rồi `gold_impact_and_publish` cho khung giờ cần công bố. [Runbook định tuyến](../road_routing_accessibility.md) mô tả cách chọn đầu vào. Không cần nạp lại PBF hay DEM khi các đầu vào giữ nguyên. Bản phát lại cũ giữ snapshot và ETA cũ. Ghim bổ sung trên web có thể thử ngay. Kiểm tra lại số điểm sau khi Silver công bố vì phép thử dùng mạng của một release cụ thể.

Hồ sơ ô tô mới dùng hệ số giả định theo độ phẳng và dốc lên. Trong toàn vùng định tuyến, 425 cạnh có nhãn độ phẳng khớp hệ số, 90.352 chiều thuận và 85.029 chiều ngược có dốc lên dương và đủ DEM trước khi lọc quyền đi. Đây là độ phủ đầu vào, chưa đo độ chính xác ETA bằng GPS.

## Tái lập

Chạy từ gốc dự án, có môi trường Python địa không gian, Docker profile `query` và Trino. Lấy PBF ngày 27/09/2026 từ MinIO theo [lệnh sao chép PBF](../road_coverage_son_la.md#chạy-lại-phép-đo). Giữ file GeoNames đã dùng cùng mã băm trong GeoJSON để tái lập đúng phiên bản. Bản tải mới có thể thay đổi. Dùng lại file xuất nếu cùng release, giờ và cấu trúc. Bước xuất mạng dùng nhiều RAM, nên chạy riêng khi máy còn đủ bộ nhớ.

```bash
work=dataset/.routing-check
mkdir -p "$work"
release=risk-release-41cddc13efda9d92abd9ff93bb9275e88d8021c03abf850ebe19b3b0d09c76e1
stamp=2025-07-26T18:00:00Z
docker compose --profile query exec -T dashboard-routing python - "$release" "$stamp" \
  < tools/routing/export_release.py > "$work/release.zip"
docker compose --profile query exec -T dashboard-routing python - "$release" "$stamp" \
  < tools/routing/export_reasons.py > "$work/reasons.csv"
test -s "$work/VN.zip" || curl -fLsS https://download.geonames.org/export/dump/VN.zip -o "$work/VN.zip"
.venv/bin/python tools/routing/extract_destinations.py "$work/vietnam.osm.pbf" "$work/sites.json"
.venv/bin/python tools/routing/build_candidates.py "$work/VN.zip" "$work/sites.json"
OPENBLAS_NUM_THREADS=1 PYTHONPATH=src .venv/bin/python tools/routing/access_study.py \
  "$work/release.zip" "$work/sites.json" --reasons "$work/reasons.csv" \
  --web-preview web/dashboard/public/geography/route-candidates.json
.venv/bin/python tools/routing/destination_inventory.py "$work/release.zip"
```

Các lệnh tạo lại tệp cấu hình, CSV và danh mục web trong kho mã. Kiểm tra thay đổi trước khi phát hành. Nếu đã có GeoJSON đúng phiên bản, bỏ qua bước tải GeoNames và tạo lại danh mục. Thông tin giấy phép nằm trong [ghi công dữ liệu](../../../web/dashboard/public/geography/credits.txt).
