# Công bố Historical Replay

DAG `gold_flood_replay` dựng timeline tối đa 72 giờ theo bước 1 giờ. Mỗi release Gold hồi cứu đầu vào ứng với một giờ. DAG kiểm tra hồ sơ lũ đã duyệt trong Silver, phiên bản cấu hình và những snapshot được tham chiếu. Slot được ghi vào `gold.flood_replay_slot` trước. Sau audit, DAG ghi run `READY` vào `gold.flood_replay_run` cùng mã snapshot của bảng slot. Dashboard dùng đúng snapshot này để đọc từng mốc và dùng release của mốc đó để truy vấn bản đồ.

Replay ưu tiên mưa GSMaP Standard, sau đó dùng ERA5-Land cho cửa sổ còn thiếu. Quy tắc này áp dụng cả trong đoạn đọc lùi khởi tạo SCS–CN. PDIR-Now là nguồn dự phòng của Live. Danh sách Replay trên web chỉ hiện timeline đã qua kiểm tra nguồn. Timeline cũ vẫn được lưu trong Iceberg theo ID phục vụ audit.

Khi bật `fill_missing`, cần ít nhất một release hồi cứu trong timeline để làm mốc cấu hình. DAG tìm release đã audit cùng phạm vi, phiên bản basin, Curve Number, ngưỡng, graph và chính sách Impact, rồi kiểm nguồn từng khoảng mưa và đoạn khởi tạo. Các giờ chưa có release phù hợp được gom theo nhóm liên tiếp và chạy Assessment với cùng snapshot Silver Weather đã ghim. Chế độ chỉ công bố các release được chỉ định vẫn dùng được bằng cách bỏ `fill_missing` hoặc đặt `false`.

Giờ được tính tiếp Impact khi có ít nhất một basin có đủ mưa, mưa dư và runoff theo kiểm tra của Assessment CURRENT 3 giờ. Khi bộ ngưỡng chưa áp dụng được cho nguồn mưa, release vẫn giữ các số liệu đã tính và đánh dấu mức ưu tiên chưa xác định. Các basin thiếu dữ liệu giữ cờ riêng. Nếu toàn bộ basin chưa đủ ba tín hiệu, slot nhận `NO_DATA` với lý do `INSUFFICIENT_ASSESSMENT_INPUT`. Lỗi Spark, Iceberg hay KG được báo ở task tương ứng để retry.

Release có thể ghim thêm cửa sổ 1/6 giờ khi chúng thuộc cùng nhóm đã audit với bộ 3 giờ và cùng tồn tại trong snapshot Gold của release. Impact, Routing và thống kê ưu tiên dùng bộ 3 giờ. Timeline hiện có tiếp tục đọc manifest theo snapshot đã ghim.

Để bổ sung cửa sổ cho timeline cũ, dùng cấu hình của timeline đó, truyền các `release_ids` hiện có cùng `"fill_missing": true` và `"upgrade_assessment_windows": true` vào DAG `gold_flood_replay`. DAG tìm release cùng ngữ cảnh đã có đủ 1/3/6 giờ, tính lại Assessment cho mốc còn thiếu rồi chạy Impact trên bộ 3 giờ mới. Timeline hoàn tất yêu cầu mọi release được ghim có đủ ba tham chiếu cửa sổ. Một mốc thiếu dữ liệu vẫn có trạng thái riêng. Timeline cũ tiếp tục mở theo ID cũ.

Policy A của ca Sơn La có ngưỡng mưa dư và runoff cho cửa sổ 3 giờ. Các cửa sổ 1 và 6 giờ công bố tín hiệu đã tính với ngưỡng để trống khi chưa có bộ tham chiếu tương ứng.

## Phát lại dự phóng theo lưu vực

Trong góc nhìn Khí tượng thủy văn, mở một Historical Replay, chọn lưu vực rồi chọn **Dự phóng** trong biểu đồ. Mỗi giờ đối chiếu giá trị hồi cứu với mưa IFS hoặc runoff GFS. Phản hồi ghim snapshot Silver đã audit và trả cycle, giờ bản tin khả dụng, giờ chốt, giờ hiệu lực và độ phủ. Khi đổi tín hiệu hay thời hạn dự báo trong cùng biểu đồ, các lượt đọc tiếp tục dùng snapshot đó.

**Đã ghi nhận** chọn bản tin khả dụng trước giờ chốt. **Cho phép ước tính** bổ sung các cycle tải bù theo giả định phát hành sau khởi tạo 7 giờ với IFS và 4 giờ với GFS. Form ghi cả giờ ước tính và giờ tải về thực tế. Mỗi cửa sổ 1/3/6 giờ cần đủ các lát thuộc cùng cycle, lưới và revision. Mốc thiếu để trống. ERA5-Land là dữ liệu tái phân tích dùng cho đường hồi cứu. [ERA5-Land](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-land?tab=overview), [IFS Single Runs](https://open-meteo.com/en/docs/single-runs-api)

Mưa IFS được so với ngưỡng tham chiếu PDIR-Now. Runoff GFS có ngưỡng tham chiếu ở cửa sổ 3 giờ khi lưới và phiên bản lưu vực khớp. Chỉ số thử nghiệm cho biết giờ vượt ngưỡng. KG dùng đúng phiên bản replay để đếm công trình và cạnh đường liên quan cần rà soát ở mốc vượt ngưỡng. Các kết quả được lưu trong release đã công bố tiếp tục làm căn cứ cho Impact và Routing.

Với ca Sơn La 26–27/07/2025, chọn lưu vực `4121025390`, cửa sổ 3 giờ, hạn 3 giờ và **Cho phép ước tính** để xem **Mưa IFS** hoặc **Runoff GFS** đã tải bù. Với IFS, đã đối chiếu được 12/12 mốc ở chế độ ước tính và 0/12 mốc ở chế độ ghi nhận. Để nạp lại khoảng IFS này, trigger DAG `ifs_ingest` với cấu hình dưới đây, đợi Silver ghi audit rồi mở lại biểu đồ. Giới hạn bốn cycle và khoảng chạy bù này giữ nguyên lịch ingest thường lệ.

```json
{
  "mode": "backfill",
  "start": "2025-07-26T00:00:00Z",
  "end": "2025-07-27T00:00:00Z",
  "object_limit": 4
}
```

## Mẫu Sơn La 26–27/07/2025

Trong Airflow, bỏ pause DAG `gold_flood_replay` rồi trigger với cấu hình dưới đây. Chế độ tự tính bù dùng Spark và service `gold-impact-worker` cùng Neo4j. `timeline_end` là cận loại trừ. `warmup_start` là mốc đọc lùi để khởi tạo trạng thái đợt mưa.

```json
{
  "flood_event_id": "6461f218d063ce397746dd0f182884036cdb2ef4199fd304132ba28101d4e327",
  "event_revision": 1,
  "timeline_start": "2025-07-26T18:00:00Z",
  "timeline_end": "2025-07-26T22:00:00Z",
  "warmup_start": "2025-07-19T18:00:00Z",
  "release_ids": ["risk-release-e734ec255baf1fc5596576248013fda832ef9dfd87915399601d73f823d80a51"],
  "fill_missing": true
}
```

Sau khi DAG thành công, mở [dashboard](http://127.0.0.1:8097/), chọn **Phát lại lịch sử** và mở timeline mới nhất ngày 27/07/2025. Timeline có bốn mốc từ 01:00 đến 04:00 theo giờ Việt Nam. Mốc 02:00 dùng release đã công bố. DAG tìm hoặc tính bù 01:00, 03:00 và 04:00. Hồ sơ sự kiện Silver ghi thời gian lũ theo khoảng. Các mốc theo giờ trên web là giờ hiệu lực của kết quả đánh giá.

Lượt `replay_son_la_historical_sources` đã công bố đủ bốn mốc bằng mưa ERA5-Land, dùng lại release 02:00. Số basin có đủ hai tỷ số Policy A ở cửa sổ 3 giờ lần lượt là 168, 171, 173 và 173 trên 179 basin. [Mở timeline đã kiểm tra](http://127.0.0.1:8097/?replay=replay-a64f858302231d403c6244b3e7e90220f41f12ca17b4e5e43c453a1a6ab2dc75)

Dùng `GET /api/v1/replays?scope_id=basins-2c75c47118ca1bb22cf92dbd` để tìm ID timeline và `GET /api/v1/replays/<replay_run_id>/slots` để xem trạng thái từng giờ. Có thể chia sẻ đường dẫn web qua `?replay=<replay_run_id>`. Trigger lại với cùng đầu vào dùng lại timeline đã công bố.

Khi dữ liệu được bổ sung, có thể trigger lại với cấu hình trên. DAG dùng lại các release phù hợp và công bố timeline mới khi đầu vào hoặc trạng thái slot đổi. Timeline đã xác minh nguồn vẫn mở theo ID nếu các snapshot tham chiếu còn được giữ trong Iceberg. Chế độ operational as-of và cơ chế tự giữ snapshot nằm ở các bước tiếp theo.

Khi đổi `routing_policy_id` của Gold Impact, trigger `gold_flood_replay`
với `fill_missing: true` và các `release_ids` của timeline cần cập nhật.
DAG dùng lại Assessment đã công bố cho những giờ đã có trong danh sách,
chạy lại Impact theo policy mới và công bố timeline với các release mới.

## Đối soát 12 giờ ngày 26–27/07/2025

Lượt `replay_son_la_20250726_12h` dùng cấu hình trong
[kế hoạch triển khai](../superpowers/plans/2026-12-19-dashboard-routing-replay-kg.vi.md).
Khoảng phát lại từ 19:00 ngày 26/07 đến hết mốc 06:00 ngày 27/07 theo UTC+7.
Timeline có thể chứa giờ thiếu dữ liệu. Số lưu vực có cả hai tín hiệu ở mỗi
slot là một chỉ số riêng.

Lượt này đã công bố **12/12 mốc**, dùng lại 4 release và tính bù 8 release.
Snapshot bảng slot là `5714127477979783284`.
[Mở timeline 12 giờ trên dashboard](http://127.0.0.1:8097/?replay=replay-0d82cdeae035dbc438c81695d1b797f42e5bc1b6f3c819bd2c98ed6c710d9c99).

Lượt nâng cấp cửa sổ của cùng ca công bố đủ **12/12 mốc**, mỗi mốc ghim ba bộ đánh giá 1, 3 và 6 giờ. Chiềng Sơ có giá trị mưa dư ở cả ba cửa sổ tại đủ 12 mốc. Ngưỡng của Policy A có ở cửa sổ 3 giờ. [Mở timeline đủ ba cửa sổ](http://127.0.0.1:8097/?replay=replay-c49b75ca9a609a29539c3a1e23b64691564160fe4d91f2e612fd9d04cd4adec1).

```bash
.venv/bin/python tools/replay_demo/export_replay_evidence.py \
  --replay-id replay-0d82cdeae035dbc438c81695d1b797f42e5bc1b6f3c819bd2c98ed6c710d9c99 \
  --basin-id 4121025390 \
  --out dataset/replay_evidence/2025-07-26-12h
```

`slots.csv` chứa số đếm và trạng thái từng giờ. `basin_signals.csv` có chuỗi
mưa, mưa dư, runoff, nguồn và ngưỡng của Chiềng Sơ. `context.json` giữ các mã
snapshot và cấu hình của timeline. Mỗi giờ có 179 lưu vực, trong đó 168–173
lưu vực có cả hai tỷ số Policy A. Chuỗi Chiềng Sơ dùng mưa và runoff ERA5-Land
ở cả 12 mốc. Đã kiểm tra chuyển ngày tại 00:00 và lưu ảnh `timeline-midnight.png`.

Nếu `publish_missing_assessments` đã thành công và lỗi xảy ra ở
`compute_missing_impacts`, kiểm tra log Gold Impact worker và MinIO. Lượt
12 giờ từng gặp lỗi Polaris 500 khi đọc `silver.road_access_point` do ổ
`/data` của MinIO tạm offline vì đọc ghi chậm. Kiểm tra lại khả năng đọc
bảng sau khi dịch vụ phục hồi. Trong Grid của đúng run, clear
`compute_missing_impacts` và các task công bố phía sau để dùng lại
Assessment đã ghi.

### Ca tuyến Xốp Cộp – Bệnh viện Đa khoa khu vực Phù Yên

```bash
.venv/bin/python tools/replay_demo/export_route_comparison.py \
  --release-id risk-release-3fd72545aa47760ea4ba0acfd53a06bdb4e145486e82cb02898e1832b87b4f1f \
  --target-time 2025-07-26T20:00:00Z \
  --origin 9a4cf0e954a33c32109f4f7c04f4ef06dac20d899ccc110d659a042c7fec8738 \
  --destination 64ed5f3cb0c8591b8d40af1668b892acd9a28e14336d3deef495160c664d3272 \
  --out dataset/replay_evidence/2025-07-27-0300
```

| Phương án | Chiều dài (km) | ETA (phút) | Qua lưu vực gắn cờ (km) | Qua vùng ưu tiên (km) |
| --- | ---: | ---: | ---: | ---: |
| Cơ sở | 180,090 | 247,23 | 148,276 | 110,807 |
| Đề xuất | 180,211 | 247,17 | 148,276 | 110,807 |
| Tuyến vòng | 180,136 | 249,12 | 148,276 | 110,807 |

Chế độ strict trả `NO_VERIFIED_ROUTE`. Ca thử dùng profile ô tô của release
03:00. Số liệu được đo trên các phần cạnh đã đi, cùng bộ ranh giới và mức
đánh giá. Hai phương án có thể khác chiều dài mà vẫn đi qua cùng số km được
gắn cờ.
