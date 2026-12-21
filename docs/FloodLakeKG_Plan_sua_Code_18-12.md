# FloodLakeKG | Kế hoạch sửa source code

**Mục tiêu** — Từ bản đồ toàn tỉnh, người dùng chọn được một lưu vực, xem căn cứ gắn cờ, mở quan hệ với đường và sông, rồi so sánh các phương án di chuyển ở cùng thời điểm.

Kế hoạch dựa trên [main tại ccd9aa6](https://github.com/cloud-vmih/flood-lake-kg/tree/ccd9aa690521512fbadcd843132794cd8cd290a1) và góp ý ngày 18/12. Các đường dẫn tính từ thư mục gốc của repo. Đối chiếu thay đổi mới trên main trước khi triển khai.

## Trạng thái đối soát ngày 20/12/2026

Mốc triển khai đầu là commit cục bộ `044073b`. Sau đợt đối soát tiếp theo, trong **28 đầu việc gốc** có **27 đã xong** và **1 còn nghiệm thu Live với Gold vận hành**. Đã lưu đủ bốn đầu ra A–D.

`[x]` đánh dấu mục đã hoàn thành. `[ ]` giữ lại những mục còn phần triển khai hoặc còn ca nghiệm thu. Các mô tả hiện trạng trong bản 18/12 được giữ để đối chiếu trước và sau sửa.

### Thứ tự xử lý các mục còn mở

1. Kiểm tra số đếm và revision Live, rồi nghiệm thu Replay 12 giờ, bộ lọc 03:00 và lớp địa hình khi đổi giờ.
2. Giải thích theo từng đoạn bị loại trên tuyến đối chứng khi chế độ strict không tìm được tuyến.
3. Thêm bộ lọc loại quan hệ KG và kiểm tra đổi `release_id` khi đang mở liên kết.
4. Rà nhãn phơi nhiễm, phương pháp và thông báo lỗi trên dashboard.
5. Lưu ảnh hai góc nhìn nghiệp vụ và nghiệm thu Live IFS, Tomorrow.io cùng các trạng thái dữ liệu đến trễ, trùng và hết hạn.

Đối soát ngày 21/12 xác nhận đăng nhập OIDC bằng IdP thử, lưu kịch bản từ Replay thật, và xử lý báo cáo đường trên Iceberg cách ly. Gold local vẫn chưa có release operational ở tháng 12. [Ca nghiệm thu và cách chạy lại](runbooks/dashboard-access.vi.md#nghiệm-thu-đăng-nhập-và-kịch-bản-trên-máy-local).

## Thứ tự thực hiện

| Thứ tự | Công việc | Khi nào hoàn thành |
|---|---|---|
| 1 | Sửa phép đo tuyến và đồng bộ Live | Ca trùng tuyến cho cùng số đo, KPI khớp với bản đồ đang xem |
| 2 | Mở rộng Historical Replay | Kiểm tra đủ 12 slot và trạng thái từng giờ, lưu dữ liệu đối soát |
| 3 | Chỉnh dashboard, KG và dự báo | Hoàn thành hai luồng sử dụng, kiểm tra trên trình duyệt |
| 4 | Chạy lại các ca thực nghiệm | Lưu kết quả có thể tái lập để cập nhật Chương 3 |

**Phạm vi đề xuất** — Ưu tiên 12 mốc Historical Replay. Việc hiển thị dự báo thời tiết đến +12 giờ được tách riêng ở mục 2.4. Giữ nguyên các window 1, 3 và 6 giờ cùng quy tắc phân loại của từng nguồn.

## 1. Sửa những điểm ảnh hưởng trực tiếp tới kết quả

### 1.1. Đo cùng chỉ số cho mọi phương án tuyến

- [x] Giữ tiêu chí chọn tuyến cơ sở là quãng đường ngắn nhất trên mạng hợp lệ theo chính sách cơ sở. Sau khi đã chọn tuyến, tính riêng chiều dài qua lưu vực được gắn cờ và phần thuộc mức ưu tiên cho chính các đoạn thực đi. Dùng cùng tập lưu vực, hình học và thời điểm với tuyến đề xuất.
  - **Đã xong** — Đo trên từng phần cạnh đã đi, sau khi chọn tuyến, với ranh lưu vực của cùng release. Tiêu chí chọn tuyến cơ sở vẫn là quãng đường ngắn nhất.
- [x] Phân biệt 0 m đã xác định với chưa đo được. Nếu thiếu dữ liệu để đo, trả trạng thái kèm lý do và hiển thị “Chưa xác định”. Giữ nguyên tiêu chí chọn tuyến khi bổ sung phép đo.
  - **Đã xong** — API trả `null` và lý do nếu thiếu căn cứ đo. Giao diện hiện “Chưa xác định” và vẫn hiển thị 0 m khi đã đo được.
- [x] Bổ sung regression test cho hai phương án trùng hành trình, hai tuyến khác nhau, đoạn chỉ giao một phần, ghim giữa cạnh và trường hợp thiếu hình học. Với cùng hành trình và cùng dữ liệu, hai chỉ số phải bằng nhau trong sai số đo. Chiều dài qua vùng ưu tiên không vượt tổng chiều dài qua vùng gắn cờ.
  - **Đã xong** — Có ca trùng hành trình, tuyến khác nhau, cắt một phần cạnh, ghim giữa cạnh, đi ngược và thiếu hình học. Ca trùng trước đây trả 0/500 m, sau sửa trả khoảng 500 m ở cả hai phương án.

- [x] Chạy lại Xốp Cộp – Bệnh viện Đa khoa khu vực Phù Yên lúc 03:00 ngày 27/7/2025. Xuất cùng một bảng gồm chiều dài, ETA, km trong vùng gắn cờ, km trong vùng ưu tiên và chênh lệch so với tuyến cơ sở. Có thể ghi nhận bằng nhau nếu phép đo cho kết quả bằng nhau.
  - **Đã xong** — Đã đo lại trên release 03:00. Tuyến cơ sở, đề xuất và tuyến vòng đều qua 148,276 km vùng gắn cờ, trong đó 110,807 km ở vùng ưu tiên. Strict không tìm được tuyến hợp lệ. [CSV so sánh](../dataset/replay_evidence/2025-07-27-0300/routes.csv).

**Hiện trạng khi lập kế hoạch 18/12.** Trong `src/flashflood_data/serving/routing/release.py`, tuyến cơ sở được tìm trước khi tạo hàm đo phần giao. Hai trường chưa tính được gán mặc định 0. Trong ca mô phỏng rút gọn từ `tests/unit/serving/test_route_exposure.py`, giữ hai cạnh east và end, cả hai phương án đi cùng 1.400 m. API trả lần lượt 0 m và khoảng 500 m qua vùng gắn cờ, trong đó 0 m và khoảng 100 m qua vùng ưu tiên. Đây là số liệu kiểm thử tổng hợp. Giao diện hiện ẩn giá trị 0 của tuyến cơ sở. Xem thêm `graph.py`, `exposure.py` và `web/dashboard/src/features/routing/RoutingPanel.tsx`.

**Lưu ý khi sửa** — Đo lại từng phần tử của `ordered_edge_refs` theo hướng đi và hai vị trí đầu cuối. Nếu đưa hàm tính `arc_exposure` vào bước tìm tuyến cơ sở, thứ tự tối ưu sẽ thay đổi. Giữ riêng bước chọn tuyến và bước đo sau khi chọn. Rà cả trường hợp thiếu dữ liệu và kiểu trả về trong `web/dashboard/src/api/client.ts`.

### 1.2. Đồng bộ bản đồ, số đếm và bảng lưu vực

- [ ] Ở Live thử nghiệm, tạo một tập dữ liệu hiển thị dùng chung cho KPI, danh sách, bộ lọc, chú giải và bản đồ. Hiện bản đồ có thể đọc `trialMap.mapped` trong khi Summary và Overview vẫn đọc `geometry` hoặc `layer` của bản công bố. Kiểm tra cả khi có và chưa có Gold release, khi ngoài mùa, đổi giờ và khi worker gửi revision mới.
  - **Một phần** — KPI, danh sách, bộ lọc, chú giải và bản đồ cùng nhận một revision, đã kiểm thử khi Gold đang công bố, khi thiếu Gold và khi phản hồi cũ đến muộn. API thật trả `OUT_OF_SEASON` và chưa có Gold operational để nghiệm thu đồng thời hai luồng. [Trạng thái ngoài mùa](../dataset/replay_evidence/live-threshold-status-2026-12-20.json).
- [x] Tách rõ căn cứ của Live PDIR-Now và Replay. Hiện đúng nguồn, thời điểm, window, trạng thái dữ liệu và phiên bản. Nếu bảng tác động lấy từ release khác với đánh giá thử nghiệm, ghi rõ mốc riêng hoặc tạm ẩn chức năng ghép hai kết quả.
  - **Đã xong** — Đã hiện nguồn và giờ hiệu lực của thử nghiệm. Khi sang Tác động hoặc Định tuyến, dashboard dùng bản Gold công bố và ghi giờ Gold riêng. Replay đọc release ghim theo slot.

- [x] Với release Replay 03:00 dùng trong Bảng 3.4, số đếm mong đợi là 78 ưu tiên, 17 theo dõi, 78 không gắn cờ và 6 thiếu dữ liệu. Xác nhận tổng 179 và từng bộ lọc trả đúng số dòng. Với cùng release này, 84 bản ghi gốc không gắn cờ gồm 6 bản ghi thiếu tín hiệu. Kiểm tra riêng nhánh xử lý PARTIAL trong `priority.ts`.
  - **Đã xong** — Đã bấm đủ bốn bộ lọc trên release thật 03:00. Danh sách, KPI và chú giải khớp 78 ưu tiên, 17 theo dõi, 78 không gắn cờ, 6 thiếu dữ liệu, tổng 179. Nhóm thiếu dữ liệu gồm 6 dòng `NOT_FLAGGED + PARTIAL`. [Ảnh tổng quan](../dataset/replay_evidence/2025-07-27-0300/monitoring-role.png).

**Điểm sửa trong bản 18/12.** Trong `web/dashboard/src`, xem `App.tsx` cùng `features/basins/Overview.tsx`, `mapData.ts` và `priority.ts`. API `src/flashflood_data/serving/live/threshold_trial.py` hiện trả mức theo lưu vực cho bản đồ. Nếu danh sách cần thêm giá trị và ngưỡng Live, trả các trường tóm tắt theo lô, tránh gọi riêng từng lưu vực.

### 1.3. Phát lại đủ 12 mốc

- [x] Theo ngữ cảnh bản báo cáo, ưu tiên mở rộng Historical Replay. Một phương án là từ 19:00 ngày 26/7 đến 06:00 ngày 27/7/2025, theo UTC+7. Khoảng này bao trùm cả trước và sau bốn mốc 01–04 giờ. Giữ window đánh giá chính là 3 giờ.
  - **Đã xong** — Phạm vi công bố từ 19:00 ngày 26/07 đến 06:00 ngày 27/07/2025, giờ Việt Nam. Mỗi slot dùng cửa sổ đánh giá chính CURRENT 3 giờ.
- [x] Trong cấu hình mẫu ở `docs/runbooks/historical-replay.md`, giữ thông tin sự kiện và release còn hợp lệ, thay các trường dưới đây. Mốc kết thúc được loại trừ. Kiểm tra snapshot, nguồn mưa, warmup và bộ ngưỡng trước khi chạy.
  - **Đã xong** — Đã kiểm tra cấu hình 12 giờ và 168 giờ đọc lùi. Runbook giữ ví dụ 4 mốc cũ và bổ sung ID, snapshot và lệnh xuất của bản 12 mốc mới. [Runbook](runbooks/historical-replay.md).

```json
{
  "timeline_start": "2025-07-26T12:00:00Z",
  "timeline_end": "2025-07-27T00:00:00Z",
  "warmup_start": "2025-07-19T12:00:00Z",
  "fill_missing": true
}
```

- [x] Chạy DAG `gold_flood_replay`. Đối soát 12 mốc, trạng thái từng mốc, giờ hiệu lực và release tương ứng. Đánh dấu phần thiếu, điều tra và tính bù nếu có nguồn phù hợp. Chỉ báo cáo đủ kết quả cả 12 giờ sau khi kiểm tra dữ liệu từng giờ.
  - **Đã xong** — Run `replay_son_la_20250726_12h` đã công bố `READY`, 12 slot, 0 slot thiếu release. Dùng lại 4 release và tính bù 8 release. Mỗi giờ có 168–173 trên 179 lưu vực đủ cả hai tỷ số.
- [x] Sửa `web/dashboard/src/features/replay/ReplayControls.tsx`. Component đang giảm mật độ nhãn theo số mốc chia cho 7. Với 12 mốc, hiện đủ 12 nhãn trên màn hình trình chiếu, đánh dấu đổi ngày lúc 00 giờ, hỗ trợ cuộn khi hẹp. Kiểm tra phát, dừng, tua nhanh và đổi giờ khi đang tính tuyến.
  - **Đã xong** — Đã kiểm tra phát ở 2× qua đủ 12 mốc thật, đổi ngày, tua nhanh và mở lại mốc 03:00. Khi đang xem chi tiết lưu vực, bộ phát chờ dữ liệu của bản đồ và chi tiết trước khi chuyển giờ. Đã kiểm thử phát, tạm dừng và đổi mốc khi định tuyến.

**Dữ liệu cần xuất** — Với mỗi slot, lưu giờ địa phương, UTC, trạng thái, lý do thiếu, release_id, số lưu vực có đủ hai tín hiệu và số lượng từng nhóm hiển thị. Xuất thêm chuỗi mưa, mưa dư, runoff, ngưỡng và nguồn của lưu vực Chiềng Sơ (`4121025390`).

## 2. Tổ chức dashboard và mở rộng KG

Các file frontend của mục này nằm trong `web/dashboard/src/`. Phần xử lý bản đồ và KG nằm trong `features/basins/`.

### 2.1. Tổng quan và người dùng

- [x] **Tổng quan toàn tỉnh.** Giữ các thẻ KPI hiện có. Đặt cạnh bản đồ một danh sách luôn nhìn thấy gồm địa danh và mã lưu vực, mức ưu tiên, chỉ số thực tế so với ngưỡng, biến động so với giờ trước. Cho phép lọc theo mức và chọn dòng để zoom. Ghi rõ đang thống kê toàn tỉnh hay vùng bản đồ đang xem. Chỉ tính thay đổi khi hai mốc so sánh được.
  - **Đã xong** — Bảng tổng quan cạnh bản đồ hiển thị địa danh nếu có, mã, nhóm, lượng mưa và tỷ số. Chọn hàng để mở lưu vực và zoom. Biến động từng lưu vực chỉ hiện khi hai mốc Replay đủ tín hiệu và có căn cứ so sánh.
- [x] **Phân theo người dùng.** Màn hình “Theo dõi địa bàn” cho cán bộ phòng chống thiên tai cần bản đồ, chỉ số, xu hướng và KG. Màn hình “Điều phối di chuyển” cho lực lượng điều phối cần điểm đi, đích đến, tuyến, cơ sở y tế, đoạn cần lưu ý và lý do loại đường. Dùng chung dữ liệu và giữ giờ khi chuyển màn hình. Live và Replay là lựa chọn thời gian trong từng màn hình. Có thể thêm chế độ tra cứu đơn giản cho người dân nếu thuộc phạm vi đề tài.
  - **Đã xong** — Ba góc nhìn Theo dõi địa bàn, Điều phối di chuyển và Tra cứu người dân giữ chế độ thời gian, giờ và lưu vực khi chuyển. Tra cứu có đường dẫn `/tra-cuu`, bản đồ địa danh và mức ưu tiên 3 giờ đã công bố. Khi strict không tìm được tuyến, bảng hiện lý do theo chiều đường đã đi trên tuyến đối chứng, kèm giờ và mã lưu vực liên quan. Đã đối chiếu cả ba góc nhìn trên release thật 03:00. [Hướng dẫn dashboard](../web/dashboard/README.md) · [Ảnh điều phối](../dataset/replay_evidence/2025-07-27-0300/routing-role.png) · [Ảnh tra cứu](../dataset/replay_evidence/2025-07-27-0300/resident-role.png).

- [x] Thêm biểu đồ biến động 12 giờ theo từng nhóm trên trang tổng quan. Hiện khoảng trống tại mốc thiếu dữ liệu, tránh vẽ số 0 giả. Khi chọn một điểm trên biểu đồ, đồng bộ timeline, bảng và bản đồ.
  - **Đã xong** — Đã có biểu đồ nhóm theo giờ trong Tổng quan Replay. Mốc thiếu để trống, chọn cột sẽ đổi mốc chung. API chỉ trả số đếm, không tải lại polygon cho từng giờ.
- [x] Trong `App.tsx` và `Overview.tsx`, giữ lưu vực, giờ và chế độ đang chọn khi đổi góc nhìn. Khóa hoặc ẩn thao tác cần release nếu giờ đó chưa được công bố.
  - **Đã xong** — Đã kiểm thử giữ giờ và lưu vực khi chuyển hai góc nhìn. Mốc Replay chưa có release sẽ bỏ đánh giá và kết quả tuyến của mốc trước.

### 2.2. Chồng lớp và khả năng đọc

- [x] **Địa hình và nguy cơ.** Nền relief và thanh độ đậm đã có. Trong `features/basins/BasinMap.tsx`, việc chọn raster độ cao đang đưa độ đậm phần tô lưu vực về 0. Cho phép giữ lớp DEM hoặc hillshade phía dưới và bật màu hoặc đường viền ưu tiên phía trên. Thêm cách bật nhanh “Địa hình + nguy cơ”. Khi xem DEM có giá trị độ cao, giữ chú giải mét riêng với chú giải mức ưu tiên. Kiểm tra thứ tự lớp, tooltip và trạng thái sau khi đổi giờ.
  - **Đã xong** — Đã giữ lớp độ cao, viền nguy cơ và chú giải theo mét khi chuyển từ 03:00 sang 00:00. Tooltip tại lưu vực 4121021400 vẫn hiện dải 600–1.000 m và đổi mức ưu tiên theo đúng release. [Ảnh tooltip mốc 00:00](../dataset/replay_evidence/2025-07-26-12h/terrain-tooltip-midnight.png).
- [x] **Khả năng đọc.** Thử chữ chú giải 15–16 px, ô màu 16–18 px, tăng nhãn thời gian và độ tương phản. Kiểm tra full screen, ảnh đưa vào A4 và khi chiếu ở 1366 × 768. Tránh che danh sách, tràn khung hoặc chỉ phân biệt trạng thái qua màu. Xem `styles.css` và `features/basins/mapLayers.css`.
  - **Đã xong** — Chú giải 15 px, ô màu 16 px, nhãn giờ kèm chữ và trạng thái. Đã kiểm tra bố cục 1366 × 768, toàn màn hình và bản in thử A4 ngang một trang.

- [x] **Ngôn ngữ.** Rà nhãn trong `ImpactExplorer.tsx`, `BasinPanel.tsx`, `Methods.tsx` và thông báo lỗi. Giữ các định danh kỹ thuật như `exposure` nếu API đang sử dụng. Tránh gọi một tuyến là an toàn tuyệt đối hay một lưu vực được gắn cờ là đã ngập.
  - **Đã xong** — Đã rà nhãn trong ba tệp được nêu và thông báo lỗi liên quan. Chi tiết dùng cùng nhóm thiếu dữ liệu với bản đồ khi `NOT_FLAGGED + PARTIAL`. Đã làm rõ phơi nhiễm tiềm năng, bằng chứng ngập, ngưỡng thử nghiệm, tuyến đối chứng và các chính sách định tuyến.

### 2.3. Mở rộng quan hệ trong Knowledge Graph

- [x] **Mở rộng quan hệ.** Hiện có chế độ liên quan, thượng lưu và hạ lưu 1–2 bước. Nút “Mở rộng” trong `ImpactGraph.tsx` phóng lớn khung. Đề xuất thêm thao tác “Xem liên kết” trên node đường để gọi API lấy điểm giao cắt, rồi chọn điểm giao để mở đoạn sông. Giữ các node đã mở, khử trùng theo ID, cho phép thu gọn và lọc loại quan hệ. Giữ `graph_version` của release và thông báo khi kết quả bị giới hạn.
  - **Đã xong** — Canvas chính hiển thị mạng bắt đầu từ lưu vực, gồm dòng chảy, đường, sông, công trình và các đối tượng có quan hệ. Bấm nút để nối thêm nhánh nhiều bước và tải tiếp khi vượt một trang kết quả. **Bản đồ quan hệ** biểu diễn các nút có vị trí, có thể bấm để mở tiếp mà vẫn giữ mạng đã khám phá. Viền nút lưu vực phản ánh mức ưu tiên theo mốc. Phiên mô phỏng tạm vẫn ghim đúng revision. [Hướng dẫn dashboard](../web/dashboard/README.md) · [Đồ thị Chiềng Sơ](../dataset/replay_evidence/2025-07-27-0300/kg-network.png) · [Bản đồ quan hệ](../dataset/replay_evidence/2025-07-27-0300/kg-network-map.png).
- [x] **Kiểm tra KG.** Đối chiếu `src/flashflood_data/pipelines/knowledge_graph/projection.py` với `src/flashflood_data/serving/impact/explain.py`. Các quan hệ ON_ROAD, CROSSES, HAS_ACCESS_POINT và SNAPPED_TO đã có trong mô hình. API phục vụ giao diện hiện truy từ lưu vực với tập quan hệ hẹp hơn và giới hạn 80 dòng. Chọn một đường có liên kết thật để demo. Số giao cắt trong toàn lưu vực không đồng nghĩa tất cả đều nối tới một đoạn đường cụ thể.
  - **Đã xong** — Đã đối chiếu mô hình và chạy API thật theo graph của release 03:00. Ca Chiềng Sơ có đường nối tới một điểm giao và đoạn sông `hydrorivers_v10:41158444`. Hai quan hệ điểm tiếp cận đã có trong mô hình.

- [x] Trong `ImpactExplorer.tsx`, `ImpactGraph.tsx` và API, tách thao tác phóng to khỏi mở rộng quan hệ. Test trường hợp mở cùng node hai lần, node không có liên kết, đổi release khi đang tải và lỗi kết nối Neo4j. Khi graph chưa tải được, giữ số liệu Gold có ghi rõ nguồn.
  - **Đã xong** — Đã kiểm thử trên hai `release_id` và hai `graph_version` khác nhau. Phản hồi mở liên kết cũ không xuất hiện sau khi đổi release. Đã kiểm tra mở lại, graph trống, lỗi Neo4j và giữ lại số liệu Gold khi đồ thị không khả dụng.

### 2.4. Theo dõi dự báo ngắn hạn

- [x] **Tương lai gần.** Tách dữ liệu hiện tại, dự báo IFS/GFS theo giờ và Tomorrow.io theo phút tại điểm đã cấu hình. Hiện thời điểm phát hành nếu có, giờ hiệu lực, nguồn, đơn vị và trạng thái cập nhật. Không gán dự báo một điểm cho cả lưu vực. Gold Impact đang yêu cầu CURRENT 3 giờ. Khi chưa có release dự phóng phù hợp, ẩn hoặc giải thích lựa chọn PROJECTED.
  - **Đã xong** — Hai bộ chọn dự báo theo giờ đến +12 dùng cùng giờ hiệu lực và đánh dấu mốc thiếu. Đã kiểm chứng IFS 12 cửa sổ từ Silver, GFS 12 cửa sổ và Tomorrow.io 60 mốc tại điểm. Dashboard giải thích khi chưa có bản công bố PROJECTED. [Ảnh IFS](../dataset/replay_evidence/live-ifs-2026-12-20.png) · [Ảnh Tomorrow.io](../dataset/replay_evidence/live-tomorrow-2026-12-20.png).

**Phân biệt yêu cầu theo bản 18/12.** Nếu 12 mốc là 12 giờ tương lai, API trong `src/flashflood_data/serving/live/grid.py` đã truy vấn tối đa 12 giờ cho nguồn dự báo. Hai bộ chọn `LivePanel.tsx` và `MapTools.tsx` hiện mới cho chọn +1 đến +6. Đồng bộ danh sách giờ theo dữ liệu thực có, hiển thị rõ mốc thiếu hoặc hết hạn. Không suy ra 12 giờ dự báo nguy cơ từ 12 giờ dữ liệu thời tiết.

## 3. Kiểm thử và bàn giao kết quả

### 3.1. Kiểm thử tự động

Chạy từ thư mục gốc với môi trường Python và Node.js của dự án đã cài dependencies. Các lệnh dưới đây kiểm tra những phần liên quan đến kế hoạch.

```bash
python -m pytest -q tests/unit/serving/test_route_exposure.py \
  tests/unit/pipelines/gold_flood_replay/test_models.py \
  tests/unit/serving/test_replay_chart.py

cd web/dashboard
npm run build
npm test
```

- [x] Bổ sung ca trùng tuyến vào `test_route_exposure.py` và kiểm tra lỗi xuất hiện trước khi sửa. Xác nhận kết quả sau sửa cho hai chiều đi và ghim giữa đường.
  - **Đã xong** — Đã tái hiện lỗi trước sửa và giữ ca hồi quy cho hai phương án cùng hành trình, hai hướng đi và phần cạnh giữa hai ghim.
- [x] Mở rộng test Playwright trong `web/dashboard/tests/`. Ưu tiên `published-data.spec.ts`, `live-weather.spec.ts`, `silver-replay-dashboard.spec.ts`, `basin-analysis.spec.ts` và `workspace.spec.ts`. Thêm ca kiểm tra mở rộng KG từ node đường và giữ đúng phiên bản.
  - **Đã xong** — Đã thêm ca Replay 12 mốc, Live trùng/muộn, mở KG, lỗi KG và đổi góc nhìn. Đợt đối soát có 52 ca Python đạt, 1 bỏ qua. Bộ chuẩn Playwright có 37 ca đạt. Hai ca dữ liệu thật chạy riêng trên dashboard production đều đạt.

### 3.2. Kiểm tra thủ công trên dữ liệu Sơn La

- [x] Phát qua nửa đêm, đổi giờ liên tục rồi mở lại một slot. So khớp thời gian, release và kết quả giữa bản đồ, bảng chi tiết và tuyến.
  - **Đã xong** — Trên dashboard cổng 8097, bản đồ và chi tiết lần lượt dùng đúng 12 release khi phát qua nửa đêm. Đã tua nhanh qua nhiều giờ rồi trở về 03:00. Đã xác nhận truy vấn định tuyến dùng release 03:00 và tự tính lại theo release 00:00 khi đổi giờ.
- [x] Mở Chiềng Sơ lúc 03:00 ngày 27/7. Kiểm tra hai tín hiệu, lớp địa hình và một đường có điểm giao với sông. Chụp graph trước và sau khi mở rộng.
  - **Đã xong** — Đã mở Chiềng Sơ ở 03:00, xuất hai tín hiệu và nguồn, chụp lớp địa hình, mở graph tới đoạn sông. [Ảnh KG trước](../dataset/replay_evidence/2025-07-27-0300/kg-before.png) · [Ảnh KG sau](../dataset/replay_evidence/2025-07-27-0300/kg-after.png).
- [x] Chạy riêng tuyến Xốp Cộp – Bệnh viện Đa khoa khu vực Phù Yên. So sánh tuyến cơ sở, tuyến đề xuất và tuyến vòng nếu có. Thử chế độ strict, ghi nhận cả trường hợp không còn đường hợp lệ.
  - **Đã xong** — Đã chạy ca thật với cùng hai điểm, profile ô tô và release 03:00. CSV có tuyến cơ sở, đề xuất, tuyến vòng và kết quả strict `NO_VERIFIED_ROUTE`. [Ảnh so sánh tuyến](../dataset/replay_evidence/2025-07-27-0300/routing.png).
- [x] Trong Live, kiểm tra giờ thiếu dữ liệu, ngoài mùa, bản tin trùng, bản tin đến muộn và dự báo điểm hết hạn. Xác nhận dữ liệu mô phỏng được ghi nhãn rõ.
  - **Đã xong** — Đã thấy mốc +12 thiếu dữ liệu IFS, trạng thái ngoài mùa và nhãn mô phỏng. Chạy lại relay Tomorrow.io trả `archived_polls=0`, `sent=0`. Đã phát trễ snapshot Sơn La cũ trong trình duyệt, kiểm tra hai thông báo trùng chỉ kích hoạt một lần đọc lại và kết quả IFS mới được giữ. Đã tua đồng hồ trình duyệt qua hạn của bản Tomorrow.io thật và xác nhận biểu đồ ẩn. Các ca kiểm thử pipeline về đến muộn, trùng và hết hạn đều đạt. [Mốc thiếu](../dataset/replay_evidence/live-missing-hour-2026-12-20.png) · [Nhãn mô phỏng](../dataset/replay_evidence/live-trial-labelled-2026-12-20.png) · [Đối soát revision](../dataset/replay_evidence/live-revision-check-2026-12-20.json) · [Ảnh hết hạn](../dataset/replay_evidence/live-tomorrow-expired-2026-12-20.png).

### 3.3. Đầu ra cần giữ cho báo cáo

| Mã | Bằng chứng | Nội dung tối thiểu |
|---|---|---|
| A | Replay 12 giờ | 12 slot, release từng giờ, bảng toàn tỉnh và chuỗi Chiềng Sơ |
| B | So sánh tuyến | Cùng thời điểm, phương tiện, hai đầu tuyến và chỉ số đo của từng phương án |
| C | Giao diện và KG | Ảnh hai màn hình, bản đồ chồng lớp, graph trước và sau khi mở rộng |
| D | Live | Nguồn, giờ hiệu lực, revision và ảnh kết quả theo dõi tại điểm |

Lưu kèm commit, mã lần chạy và cấu hình dùng để tái lập. Tại thời điểm lập kế hoạch, 10 unit test sẵn có đã pass. Ca trùng tuyến bổ sung vẫn tái hiện sai lệch. Cấu hình Replay đã được kiểm tra về số mốc, còn lần chạy DAG và kiểm tra trực tiếp trên dashboard nằm trong kế hoạch này.

#### Trạng thái các đầu ra bàn giao

- [x] **A · Replay 12 giờ.** Đã có [bảng slot](../dataset/replay_evidence/2025-07-26-12h/slots.csv), [chuỗi Chiềng Sơ](../dataset/replay_evidence/2025-07-26-12h/basin_signals.csv), [ngữ cảnh nguồn](../dataset/replay_evidence/2025-07-26-12h/context.json) và [ảnh mốc 00:00](../dataset/replay_evidence/2025-07-26-12h/timeline-midnight.png).
- [x] **B · So sánh tuyến.** Đã có [CSV](../dataset/replay_evidence/2025-07-27-0300/routes.csv) và [cấu hình truy vấn](../dataset/replay_evidence/2025-07-27-0300/route_context.json) của ca 03:00.
- [x] **C · Giao diện và KG.** Đã lưu ảnh hai góc nhìn nghiệp vụ ở 03:00, lớp địa hình và tooltip khi đổi giờ, cùng KG trước và sau khi mở rộng. [Theo dõi địa bàn](../dataset/replay_evidence/2025-07-27-0300/monitoring-role.png) · [Điều phối di chuyển](../dataset/replay_evidence/2025-07-27-0300/routing-role.png) · [KG trước](../dataset/replay_evidence/2025-07-27-0300/kg-before.png) · [KG sau](../dataset/replay_evidence/2025-07-27-0300/kg-after.png).
- [x] **D · Live.** Đã lưu nguồn, giờ hiệu lực, mã revision và ảnh dashboard. IFS chạy cycle `2026-12-20T00:00:00Z`, Airflow run `manual__2026-12-20T09:05:31.339299+00:00`, Silver snapshot `8434495812286260143`. Bản Tomorrow.io đã qua MinIO, Kafka, Spark và Redis. [Bản ghi GFS](../dataset/replay_evidence/live-2026-12-19.json) · [Bản ghi IFS](../dataset/replay_evidence/live-ifs-2026-12-20.json) · [Bản ghi Tomorrow.io](../dataset/replay_evidence/live-tomorrow-2026-12-20.json) · [Biểu đồ điểm](../dataset/replay_evidence/live-tomorrow-2026-12-20.png).

Hai ca tích hợp Replay đã chạy trên dashboard production build ở cổng 8097. Dữ liệu và ảnh đối soát A–D nằm trong `dataset/replay_evidence`. Các ca có revision đến muộn trên Live được ghi riêng với điều kiện kiểm thử.
