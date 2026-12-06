# Kiểm tra chênh cao âm River Network — 16/11/2026

Chỉ đọc và phân tích, chưa sửa kernel hoặc dữ liệu Silver.

## Phạm vi và số liệu

Đối chiếu HydroRIVERS local với DEM mosaic `dataset/harmonized/rasters/dem_glo30.tif`:
5.904 reach giao bbox DEM, 3.068 cặp endpoint có giá trị hợp lệ, 322 cặp chênh cao
âm. Đây là phạm vi nhỏ hơn, không phải replay toàn bộ 1.215 reach âm của preview
10 tile Raw ngày 15/11. Không dùng 322 thay cho count 1.215 trước đó.

Trong 5.803 reach có NEXT_DOWN nằm trong subset, toàn bộ endpoint cuối trùng
endpoint đầu của downstream (tolerance 1e-7 độ); 0 nối ngược/không khớp.
101 downstream nằm ngoài subset nên không kết luận. Riêng các reach âm: 321 có
hướng geometry khớp NEXT_DOWN, 1 không có downstream trong subset. Vì vậy không
có bằng chứng lỗi đảo hướng geometry trong tập kiểm tra này. Đây là consistency
check theo topology nguồn, không độc lập chứng nhận hướng dòng chảy tự nhiên.

322 drop âm trên mosaic có median -20,735 m, min -279,176 m; 61 trường hợp có
|drop| <=5 m, 215 <=30 m. Median 3x3 làm 15/322 trường hợp trở thành không âm;
190/322 có khoảng min/max hai neighborhood giao nhau. Các con số neighborhood
chỉ đo độ nhạy với pixel, không chứng nhận endpoint thay thế hay đường dòng chảy.

## Xác nhận bằng tile Raw

Reach HYRIV_ID 41125576, NEXT_DOWN 41124439:
- Đầu: lon 103.28958333333256, lat 22.04791666666629.
- Cuối: lon 103.27708333333263, lat 22.072916666666323.
- Cuối reach trùng đầu downstream theo topology HydroRIVERS.
- Tile Raw `cop-dem-2024_1-N22_E103`, object_id
  `b2bf8aa27ad671c69a190e234a6a86acf8115235ed8e73792c25ce0c030667e3`.
- Dùng chính `_open_dem` của kernel, kiểm checksum archive, lấy pixel native:
  đầu 239,797 m; cuối 478,440 m; drop **-238,643 m**.
- Neighborhood native 3x3: đầu 201,409–278,763 m; cuối 466,686–482,132 m.
  Hai khoảng không giao nhau; median vẫn âm khoảng -238,3 m.
- Mosaic cùng điểm cho -279,176 m. Resampling/lưới mosaic có thay giá trị,
  nhưng không tạo ra hiện tượng âm của trường hợp này: tile gốc vẫn âm lớn.

## Kết luận và giới hạn

Công thức và dấu trừ đúng với hướng topology ở tập đã kiểm. Chênh cao âm tồn tại
ngay trên DEM gốc tại endpoint HydroRIVERS; không chỉ là một lỗi mosaic hay sai
số làm tròn. Median 3x3 không giải quyết đa số trường hợp trong sample.

Tài liệu đi kèm `dataset/HydroRIVERS_v10_as_shp/HydroRIVERS_TechDoc_v10.pdf`
trang đánh số 2 mô tả mạng sông được vector hóa từ HydroSHEDS flow-direction grid
15 arc-second (~500 m tại xích đạo), có cảnh báo bất định biểu diễn hình học.
Dữ liệu thực nghiệm phù hợp giả thuyết đường vector/endpoint thô đi qua vị trí
không đại diện cao độ lòng sông trên DEM 30 m. Chưa có đối chiếu imagery,
flow-direction/accumulation hoặc ground truth để chứng minh nguyên nhân từng
reach, hoặc tách riêng ảnh hưởng công trình, cây cối, hồ chứa và thay đổi địa hình.

Giữ null/warning cho negative_drop. Không đảo geometry theo dấu DEM, không lấy
abs hoặc clamp0, không mặc định dùng minimum cửa sổ. Muốn elevation drop phục vụ
routing cần chọn dòng chảy/điểm snap có ràng buộc topology và continuity trên DEM
đã xử lý thủy văn, kiểm tra profile dọc tuyến trước khi công bố giá trị.

Evidence: `dataset/qa/river_negative_drop_check_20261116.json` gồm thống kê,
ví dụ/profile trên mosaic và xác nhận một reach bằng tile Raw.

## Kiểm tra không gian tiếp theo: ESA WorldCover và địa hình

Đối chiếu ba reach âm lớn trong cùng khu vực với lớp WorldCover 2021 hiện có.
Class 80 (`permanent_water`) theo `config/features.yaml`; class 10 là tree cover,
30 là grassland. Tính khoảng cách geodesic tới tâm pixel class80 gần nhất trong
cửa sổ khoảng 500 m quanh endpoint. Cả sáu cửa sổ có valid fraction 100%.

| Reach | Class đầu | Class cuối | Đầu → pixel nước gần nhất | Cuối → pixel nước gần nhất |
| --- | ---: | ---: | ---: | ---: |
| 41125576 | 10 | 30 | 90,4 m | 349,8 m |
| 41124438 | 10 | 30 | 21,3 m | 349,8 m |
| 41126903 | 80 | 10 | 4,3 m | 327,2 m |

Hai reach đầu cùng hội tụ tại một endpoint cuối. Trên bản đồ địa hình/WorldCover,
endpoint này nằm ngoài hành lang class80 và ở sườn cao hơn; đường HydroRIVERS
đi dạng đoạn bậc theo lưới thô, cắt qua vùng đất cạnh mặt nước. Pixel class80 gần
endpoint cuối có DEM mosaic khoảng 213,3 m, thấp hơn nhiều so với pixel endpoint
khoảng 480,6 m (Raw xác nhận 478,4 m). Reach thứ ba có endpoint cuối ở class10,
cách vùng nước khoảng 327 m; DEM mosaic ở pixel nước gần nhất khoảng 210,1 m,
so với endpoint khoảng 397,1 m.

Đây là bằng chứng không gian cụ thể hỗ trợ nguyên nhân mismatch giữa endpoint
vector và vị trí mặt nước/địa hình, không chỉ suy đoán từ drop. Nhưng không phân
biệt được lỗi vị trí gốc, biến động dòng sông/hồ theo thời gian và khác niên đại
sản phẩm. Ba reach cùng khu vực không đại diện cho toàn bộ 1.215 reach âm. ESA
class80 không phải ground truth hướng dòng chảy hay độ sâu lòng sông.

Không dùng điểm nước gần nhất để tự thay endpoint hoặc tính slope trong production:
đó có thể là nhánh khác hoặc mặt hồ; cần ràng buộc topology, flow accumulation và
profile để chọn đúng đường. Không thay đổi code/kernel/dữ liệu Silver ở đợt kiểm tra.

Artifacts:
- `dataset/qa/river_negative_drop_spatial_20261116.json`
- `dataset/qa/river_negative_drop_map_20261116.png` (địa hình + WorldCover, không phải ảnh vệ tinh)

Kế hoạch khắc phục: [River DEM hydrologic routing](superpowers/plans/2026-11-16-river-dem-hydrologic-routing.vi.md). Mới lập kế hoạch, chưa đổi kernel hoặc dữ liệu.
