# Cách hoạt động của demo Historical Replay Sơn La

Dashboard tái dựng đợt lũ **26–27/07/2025** trên **179 lưu vực HydroBASINS L12**. Trong số đó, **21 basin** có liên hệ không gian với ba hồ sơ đã duyệt ở Chiềng Sơ, Sông Mã và Sốp Cộp. Timeline có **96 mốc giờ**, từ **00:00 ngày 25/07** đến **23:00 ngày 28/07** theo giờ Việt Nam. Mỗi mốc đồng bộ bản đồ, biểu đồ, mức ưu tiên rà soát, phơi nhiễm tiềm tàng và kết quả định tuyến.

## 1. Dữ liệu đi từ đâu đến dashboard

```mermaid
flowchart LR
    B["Bronze<br/>ERA5-Land theo ô lưới và giờ"] --> N["Đổi mưa/runoff tích lũy thành lượng từng giờ"]
    W["Silver<br/>Lưới và trọng số grid–basin"] --> A["Tổng hợp theo basin"]
    N --> A
    C["Silver<br/>CN II nền"] --> S["Tính mưa dư SCS–CN và đánh giá 3 giờ"]
    A --> S
    S --> J["Bundle Replay<br/>replay.json"]
    E["Hồ sơ lũ, tên xã/huyện, basin,<br/>dân số, công trình và mạng đường"] --> J
    J --> API["API local<br/>Đọc timeline và so sánh tuyến"]
    API --> UI["Dashboard<br/>Map, biểu đồ, tác động, tuyến"]
```

| Dữ liệu | Nguồn trong lakehouse | Dashboard dùng để làm gì |
| --- | --- | --- |
| Hồ sơ lũ | Workbook `Lu_Son_La_2020_2026.xlsx` đã qua Bronze và Silver. Demo đọc `silver.observed_flood_event`, `event_basin`, `event_evidence` và `flood_event_mention`. | Chọn các hồ sơ được duyệt theo đúng revision, lấy tên địa phương, đánh dấu khoảng sự kiện và basin liên quan. Đây là liên kết theo địa danh hành chính vì hồ sơ chưa có ranh ngập đã xác minh. |
| Vùng nghiên cứu | `silver.dim_basin` từ HydroBASINS L12. | Vẽ polygon, chọn basin và truy vết quan hệ thượng–hạ lưu. |
| Mưa, độ ẩm đất và runoff | `bronze.weather_raster_slice` từ ERA5-Land. Demo chọn `total_precipitation`, `volumetric_soil_water_layer_1` và `surface_runoff`. | Tạo chuỗi mưa, độ ẩm **0–7 cm** và dòng chảy bề mặt ước tính theo basin. |
| Trọng số tổng hợp | `silver.source_grid` và `silver.grid_basin_weight`. | Nối chỉ số ô trong Bronze đến đúng ô lưới và diện tích giao với basin. |
| CN nền | `silver.basin_curve_number`, bản `native-overlay-tr55-v3` toàn vùng nghiên cứu. | Lấy `cn_ii` làm tham số cố định để tính mưa dư. |
| Địa danh | `bronze.admin_boundary_raw` từ GADM 4.1 và Sơn La 2025. | Gắn **12 nhãn cấp huyện cũ** và **74 nhãn xã/phường** trong phạm vi hiển thị. Nhãn lấy từ phần ranh giới giao vùng nghiên cứu. |
| Dân số, công trình | `silver.population_by_basin`, `dim_facility` và `facility_basin`. | Hiện dân số WorldPop theo năm và độ phủ. Gắn công trình vào basin để tính phơi nhiễm theo mốc. |
| Mạng đường | `silver.dim_road_edge` và `road_basin`, bổ sung tag truy cập từ `bronze.osm_feature_raw`. | Tạo mạng đường có hướng, gắn cạnh đường với basin và so sánh hai tuyến. Bundle đang dùng OSM thu nhận năm **2026** và dân số WorldPop **2025**. |

Script [build.py](../tools/replay_demo/build.py) đọc các bảng trên qua Trino và ghim **Iceberg snapshot ID** của mỗi bảng cho cả lần build. Chuỗi khí tượng đi từ **Bronze → tổng hợp theo basin trong batch demo**, vì Silver Weather vẫn đang backfill. Các trọng số và dữ liệu tĩnh lấy trực tiếp từ Silver. Batch chạy một lần cho cả đợt, xuất `dataset/replay_demo/replay.json`. Bundle lưu `run_id`, revision sự kiện, tham số và danh sách snapshot để truy lại nguồn. Job chỉ đọc lakehouse, còn đầu ra của demo nằm trong file local.

## 2. Từ ERA5-Land đến mưa theo giờ của basin

### 2.1 Quy đổi thời gian và đơn vị

Giá trị mưa và surface runoff trong Bronze là dạng **tích lũy**, đơn vị mét nước. Để lấy lượng của một giờ, batch lấy tích lũy lúc kết thúc trừ tích lũy của giờ liền trước, rồi nhân **1.000** để ra mm. Ở **01:00 UTC**, tích lũy ERA5-Land đã reset nên dùng trực tiếp giá trị giờ đầu. Ở **00:00 UTC**, dữ liệu là tổng đến hết ngày UTC trước, nên vẫn lấy sai phân với giờ 23:00 trước đó. Nếu thiếu giờ trước hoặc hai slice không khớp lưới, scope, cycle và revision theo quy tắc, lượng giờ được giữ null. [Quy ước tích lũy ECMWF](https://confluence.ecmwf.int/pages/viewpage.action?pageId=212460134) · [weather.py](../tools/replay_demo/weather.py)

Độ ẩm lớp 0–7 cm là giá trị tại thời điểm, đơn vị **m³/m³**. Batch dùng trực tiếp giá trị hợp lệ trong khoảng 0–1 rồi tổng hợp theo basin.

### 2.2 Tổng hợp từ ô lưới lên basin

Mỗi `cell_indices[i]` trong raster slice chỉ đến ô lưới có giá trị ở `values[i]`. Trọng số của ô là **diện tích ô giao với basin / diện tích toàn basin**. Với từng tín hiệu và từng giờ:

```text
coverage = tổng trọng số của các ô có giá trị hợp lệ
giá trị basin = tổng (trọng số × giá trị ô hợp lệ) / coverage
```

Demo chỉ trả giá trị nếu **coverage ≥ 80%**. Ô thiếu dữ liệu bị loại khỏi phép tính. Ví dụ, coverage 50% cho ra null dù các ô còn lại có mưa. Mưa thực sự bằng 0 vẫn là giá trị hợp lệ. Dashboard hiển thị riêng coverage của mưa, runoff và độ ẩm.

### 2.3 Đọc giờ trên timeline

`slot_time` là mốc **kết thúc** của cửa sổ. Dashboard đổi timestamp UTC sang giờ Việt Nam, **UTC+7**. Ví dụ **02:00 ngày 27/07** có:

- Mưa **1 giờ** ứng với **[01:00, 02:00)**.
- Mưa, mưa dư và runoff **3 giờ** ứng với **[23:00 ngày 26/07, 02:00 ngày 27/07)**.

Đổi bộ chọn biểu đồ từ **1 giờ** sang **3 giờ** thay cách hiển thị chuỗi. Mức ưu tiên trong demo luôn dùng cửa sổ **3 giờ**.

## 3. SCS–CN tính mưa dư như thế nào

### 3.1 CN nền đến từ đâu

**Curve Number (CN)** là hệ số không đơn vị mô tả xu hướng sinh dòng chảy trực tiếp của bề mặt. Với cùng lượng mưa, CN cao thường cho mưa dư lớn hơn.

1. Lấy **nhóm đất thủy văn A/B/C/D** từ HYSOGs250m và **lớp phủ mặt đất** từ ESA WorldCover 2021.
2. Chồng hai raster lên polygon basin. Với từng phần diện tích giao, tra CN II theo tổ hợp đất và lớp phủ trong bảng ánh xạ dựa trên **TR-55**.
3. Lấy **trung bình theo diện tích đã ánh xạ**. Ví dụ rừng điều kiện tốt với đất nhóm A dùng CN II = 30, với nhóm D dùng CN II = 77. Mặt nước thường xuyên dùng CN 100 theo policy của pipeline. CN nền để null nếu diện tích có mapping dưới **95%**.

```text
CN II của basin = Σ (diện tích tổ hợp × CN II của tổ hợp) / Σ diện tích tổ hợp có mapping
```

Silver lưu cả **CN I, CN II và CN III**, tương ứng điều kiện tiền kỳ khô, trung bình và ẩm. **Demo dùng CN II cố định** cho từng basin. Độ ẩm ERA5-Land hiển thị để tham chiếu và chưa tham gia chọn CN theo từng đợt. [Bảng tra CN của dự án](../config/pipelines/silver/curve_number_lookup.yaml) · [Contract CN Silver](schema_contract/data.md#silverbasin_curve_number--basin_id-basin_version-cn_build_version)

### 3.2 Tính theo đợt mưa rồi mới tính cửa sổ 3 giờ

Batch đọc thêm đoạn khởi tạo từ **07:00 ngày 18/07/2025 giờ Việt Nam**, trước phần timeline hiển thị. Quy tắc thử nghiệm coi **sáu giờ liên tục có mưa không quá 0,1 mm/giờ** là một khoảng khô để đưa tích lũy đợt về 0. Lượng mưa nhỏ vẫn có mặt trong chuỗi khí tượng. Giờ mưa bị thiếu làm mất trạng thái đợt cho đến khi có khoảng khô hợp lệ tiếp theo.

Từ CN II và **P**, lượng mưa tích lũy từ đầu đợt, tính các đại lượng sau bằng mm:

```text
S  = 25400 / CN − 254            khả năng giữ nước tiềm năng sau khi bắt đầu có dòng chảy
Ia = 0,2 × S                     lượng tổn thất ban đầu

E(P) = 0                         nếu P ≤ Ia
E(P) = (P − Ia)² / (P − Ia + S)   nếu P > Ia
```

`E(P)` là **mưa dư tích lũy theo đợt**. Mưa dư của một giờ là **E cuối giờ − E đầu giờ**. Mưa dư 3 giờ là tổng của ba phần tăng theo giờ, nên trạng thái tích lũy từ trước cửa sổ vẫn ảnh hưởng đến kết quả. Surface runoff 3 giờ được cộng riêng từ chuỗi ERA5-Land. Mỗi tín hiệu 3 giờ đòi hỏi đủ cả ba giá trị theo giờ. [assessment.py](../tools/replay_demo/assessment.py)

### 3.3 Ví dụ thật trên dashboard

Basin **`4121025390`**, tại vị trí nhãn Chiềng Sơ, có **CN II ≈ 75,88**. Suy ra **S ≈ 80,74 mm** và **Ia ≈ 16,15 mm**. Lúc **02:00 ngày 27/07**, P cuối giờ khoảng **81,01 mm** và E cuối giờ khoảng **28,90 mm**. E ở mốc **01:00** khoảng **22,46 mm**. Vì vậy lượng mưa dư của giờ kết thúc lúc 02:00 là **28,90 − 22,46 ≈ 6,44 mm**. Tổng mưa dư cả cửa sổ 3 giờ lúc này là **7,81 mm**.

| Mốc giờ Việt Nam | Mưa 1 giờ | Mưa 3 giờ | Mưa dư 3 giờ | Surface runoff 3 giờ | Kết quả của basin |
| --- | ---: | ---: | ---: | ---: | --- |
| 26/07 22:00 | 0,55 mm | 1,94 mm | 1,21 mm | 0,16 mm | Không gắn cờ |
| 27/07 02:00 | 9,59 mm | 11,73 mm | 7,81 mm | 5,50 mm | Theo dõi |
| 27/07 03:00 | 9,38 mm | 20,21 mm | 13,91 mm | 7,88 mm | Ưu tiên rà soát |

## 4. Ngưỡng thử nghiệm và cách gắn cờ

Demo dùng hai ngưỡng cho **cùng một basin và cùng một cửa sổ 3 giờ**:

- **Mưa dư SCS–CN ≥ 8 mm.** Tín hiệu tính từ mưa ERA5-Land và CN II.
- **Surface runoff ERA5-Land ≥ 3 mm.** Tín hiệu dòng chảy bề mặt từ mô hình khí tượng. Demo giữ riêng hai lượng này trong kết quả đánh giá.

| Điều kiện | Mức trên dashboard |
| --- | --- |
| Cả hai tín hiệu đạt ngưỡng. | **Ưu tiên rà soát** |
| Một tín hiệu đạt. Tín hiệu kia dưới ngưỡng hoặc thiếu. | **Theo dõi** |
| Có ít nhất một tín hiệu hợp lệ, và mọi tín hiệu hợp lệ đều dưới ngưỡng. | **Không gắn cờ** |
| Cả hai tín hiệu đều thiếu hoặc không hợp lệ. | **Chưa đánh giá** |

Khi chỉ có một tín hiệu, kết quả mang trạng thái **Thiếu một phần** và bản đồ phủ vạch chéo lên màu mức ưu tiên. Ví dụ lúc **02:00**, basin Chiềng Sơ có mưa dư **7,81 < 8 mm** và runoff **5,50 ≥ 3 mm**, nên vào mức **Theo dõi**. Đến **03:00**, cả hai cùng đạt nên chuyển sang **Ưu tiên rà soát**. Giá trị dùng để phân loại là số chưa làm tròn. Các ngưỡng này là cấu hình thử nghiệm, chưa được hiệu chỉnh trên tập sự kiện độc lập. Chúng phục vụ xếp nhóm rà soát, còn xác suất lũ và diện tích ngập cần mô hình và dữ liệu kiểm chứng riêng.

## 5. Dashboard làm gì ở mỗi lần Play hoặc tua

### Bản đồ, biểu đồ và tác động

API local `GET /api/v1/replay` đọc bundle đã chuẩn bị và trả polygon, điểm địa danh, cơ sở hạ tầng và kết quả theo slot. Khi Play hoặc tua, giao diện chọn một slot để tô màu basin, cập nhật số lượng theo mức ưu tiên và vẽ chuỗi đến mốc đang xem. Có thể đổi lớp bản đồ sang mưa, mưa dư, runoff hoặc CN. Hồ sơ sự kiện và các lớp hành chính dùng để đối chiếu không gian.

Tab **Tác động** lấy các basin liên quan sự kiện đang được gắn cờ ở slot hiện tại, cộng dân số có dữ liệu và đếm công trình theo ID duy nhất. Tab cũng hiển thị độ đầy đủ dữ liệu, các chỉ số tĩnh của basin được chọn và liên kết thượng–hạ lưu. Đây là **phơi nhiễm tiềm tàng** dựa trên vùng giao và hạ tầng đã lưu.

### So sánh tuyến đường

API `POST /api/v1/routing/compare` nhận slot, điểm đi, điểm đến và hệ số phạt **λ**. Backend dùng Dijkstra trên cùng một mạng đường có hướng để tính:

| Tuyến | Chi phí trên một cạnh đường |
| --- | --- |
| **Ngắn nhất** | Chiều dài cạnh đường. |
| **Có trọng số** | `chiều dài cạnh × (1 + λ × trọng số nguy cơ)`. Mặc định **λ = 4**. |

Trọng số lần lượt là **0** cho Không gắn cờ, **0,5** cho Theo dõi và **1** cho Ưu tiên rà soát. Cạnh đi qua nhiều basin lấy mức cao nhất. Đoạn thiếu đánh giá hoặc đi qua basin chỉ có dữ liệu một phần được áp trọng số chưa biết **0,75** nếu chưa có mức phạt cao hơn. Chiều dài phơi nhiễm cộng chiều dài các cạnh đi qua basin đủ dữ liệu và có cờ. Chiều dài thiếu đánh giá được báo riêng. Đây là kết quả trên mạng đường OSM đã ghim, với chi phí phạt theo trạng thái từng slot. [routing.py](../tools/replay_demo/routing.py) · [server.py](../tools/replay_demo/server.py)

## 6. Đọc chênh lệch với ghi nhận thực tế

Hồ sơ tại **bản Công, xã Chiềng Sơ** ghi nhận mưa trở nên dữ dội khoảng **22:00 tối 26/07**. Mưa ERA5-Land ở basin chứa nhãn Chiềng Sơ chỉ khoảng **0,55 mm** cho giờ kết thúc lúc 22:00 và **0,88 mm** cho giờ kết thúc lúc 23:00. Kiểm tra trực tiếp các ô Bronze cho kết quả khớp dashboard. ERA5-Land ở đây là dữ liệu lưới và dashboard hiển thị trung bình diện tích theo giờ, trong khi lời kể mô tả một vị trí và thời khắc cụ thể. Cần số đo mưa theo giờ cùng vị trí để định lượng độ lệch. [Ghi nhận tại bản Công](https://mattran.sonla.gov.vn/content-1876-khan-truong-khac-phuc-thiet-hai-do-mua-lu.html) · [Tài liệu ERA5-Land](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-land?tab=overview)

Trạm **Xã Là trên sông Mã** ghi nhận đỉnh mực nước khoảng **01:00–02:00 ngày 27/07**, đạt **282,96 m**. Đây là bằng chứng thủy văn tại trạm, dùng để đối chiếu timeline. Mưa dư và runoff trang dashboard là lượng nước tính theo **mm**, còn số đo trạm là **mực nước theo mốc cao độ của trạm**. [Bản tin VOV Tây Bắc](https://vov.vn/xa-hoi/mua-lu-tai-son-la-lam-4-nguoi-chet-hang-chuc-ngoi-nha-bi-sap-do-post1218069.vov)

## 7. Mở demo và đọc code theo thứ tự

Từ thư mục gốc của project:

```bash
.venv/bin/python -m tools.replay_demo.build
.venv/bin/python -m tools.replay_demo.server
```

Lệnh build cần Trino đang chạy. Khi đã có bundle, có thể chạy riêng lệnh server và mở <http://127.0.0.1:8098/>. [Hướng dẫn chạy Replay](../web/replay_demo/README.md)

1. [build.py](../tools/replay_demo/build.py) chọn sự kiện, ghim snapshot, đọc dữ liệu và xuất bundle.
2. [weather.py](../tools/replay_demo/weather.py) xử lý đơn vị, giờ tích lũy và tổng hợp theo trọng số basin.
3. [assessment.py](../tools/replay_demo/assessment.py) tính trạng thái đợt mưa, SCS–CN và gắn cờ theo cửa sổ 3 giờ.
4. [labels.py](../tools/replay_demo/labels.py) đặt nhãn xã/huyện trong phạm vi bản đồ.
5. [routing.py](../tools/replay_demo/routing.py) tìm và so sánh hai tuyến.
6. [server.py](../tools/replay_demo/server.py) đọc bundle, phục vụ API local và chạy router theo slot.
7. [app.js](../web/replay_demo/static/app.js) nối timeline với bản đồ, các tab phân tích và biểu đồ.
