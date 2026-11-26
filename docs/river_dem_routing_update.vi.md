# Sửa lỗi định tuyến D8 trên DEM trong pipeline River Silver

## Lỗi quan sát được

River Silver cần nối các node của HydroRIVERS với đường chảy D8 trên DEM để tính chiều dài dòng chảy, chênh cao và slope cho từng reach. Pilot dùng 14 reach, 15 node và hai tile Copernicus DEM 30 m đọc từ Raw đã kiểm tra checksum.

Ở bán kính snap 300 m và ngưỡng diện tích góp nước 0,1 km², cả 15 node đều có ít nhất một ô ứng viên nhưng chỉ 4/14 reach có cặp ô đầu–cuối nối được. Chẳng hạn, với reach `41126531`, cả 47 ô đầu nguồn trong bán kính 500 m đều dẫn tới cùng một ô dừng, cách hợp lưu HydroRIVERS khoảng 923 m.

Khi kiểm tra giá trị DEM sau khi chiếu sang lưới 30 m, các ô thuộc cùng vùng bằng ở 210 m mang các giá trị như `209.99999999999997`, `210.0` và `210.00000000000003`. Chênh lệch cỡ 10⁻¹³ m làm bước xử lý vùng bằng của PySheds coi các ô này có cao độ khác nhau. Sau bước xử lý, một số ô trong vùng bằng vẫn mang mã D8 báo ô bằng hoặc hố, nên đường chảy bị ngắt. Phạm vi miền tính cũng ảnh hưởng đến những tuyến chảy sát mép lưới, như reach `41125763`.

## Thay đổi trong code

| File | Thay đổi và lý do |
| --- | --- |
| [hydrology.py](../src/flashflood_data/shared/geospatial/hydrology.py) | Làm tròn DEM đầu vào đến 1 mm trước khi PySheds lấp hố, xử lý vùng bằng và tính D8. Bản DEM vật lý `original_dem` được giữ nguyên để lấy cao độ đầu và cuối đường chảy. |
| [hydrology.py](../src/flashflood_data/shared/geospatial/hydrology.py) | Thêm `conditioning_version = millimetre_rounding_v1` vào phần tính chữ ký artifact. Cùng tile và miền tính sẽ tạo artifact có chữ ký mới, tránh dùng lại lưới D8 tạo trước bản sửa. Artifact cũ vẫn đọc được để đối chiếu. |
| [config.py](../src/flashflood_data/pipelines/silver_river/config.py) | Đưa phiên bản xử lý vùng bằng vào phiên bản thuật toán của nhánh D8 để chữ ký build Silver phản ánh thay đổi. |
| [test_hydrology.py](../tests/unit/shared/geospatial/test_hydrology.py) | Tạo một mặt bằng có lối thoát, rồi thêm nhiễu số thực cỡ 10⁻¹³ m. Test xác nhận bản có nhiễu cho cùng hướng D8 với bản sạch, đường chảy tới được lối thoát và DEM vật lý giữ nguyên từng giá trị. |

Khi một reach được xác minh, chênh cao được tính bằng cao độ gốc đầu đường chảy trừ cao độ gốc cuối đường chảy. Slope bằng chênh cao đó chia cho chiều dài đường D8 tính theo mét. Cao độ đã xử lý vùng bằng dùng để chọn đường đi.

## Kết quả pilot

Bảng dưới dùng bán kính snap thử nghiệm 500 m và ngưỡng diện tích góp nước 0,1 km². Phép kiểm tra xét đủ ứng viên trong phạm vi thử. Cột kết quả đếm reach có ít nhất một cặp ô đầu–cuối nối được theo D8.

| Miền DEM và cách xử lý | Reach nối được |
| --- | ---: |
| Miền pilot ban đầu | 10/14 |
| Mở miền chủ yếu về phía nam, giữ cách xử lý cũ | 10/14 |
| Miền ban đầu, làm tròn DEM định tuyến | 12/14 |
| Mở về phía nam và làm tròn DEM định tuyến | 13/14 |
| Mở thêm về phía tây và chạy kernel đã sửa | 14/14 |

Trên cùng miền mở về phía nam, bước làm tròn giảm số ô quanh cao độ 210 m không có hướng D8 từ **429 xuống 6**. Khi mở thêm về phía tây, reach `41125763` có đường nối sau khi miền tính bao phủ thêm phần tuyến đi về phía mép tây cũ.

Kiểm tra từng hợp lưu dùng thêm bộ lọc thử nghiệm độ dài đường D8 từ **0,5 đến 2 lần** chiều dài geometry HydroRIVERS. Bộ lọc loại được các đường quá ngắn, chẳng hạn đường D8 dài 30 m ứng với reach dài khoảng 645 m. **5/6 hợp lưu** có ít nhất một ô mà các nhánh có thể gặp nhau lần đầu tại đó. Tại hợp lưu khoảng **103,28542°E, 22,04375°N**, ba nhánh vào `41125763`, `41126531` và `41126903` có 16 ô chung phù hợp xét riêng từng reach, nhưng mọi phép ghép tại đó đều có ít nhất hai nhánh nhập dòng trước ô được chọn.

Nhóm kiểm tra kernel, River Silver và Static Feature đã chạy **142 test thành công**. Kết quả pilot 14/14 đo khả năng nối từng reach. Kết quả 5/6 đo từng cụm hợp lưu và chưa chứng minh một phép gán node nhất quán trên cả mạng.

## Trạng thái và phần còn lại

DAG River Silver vẫn dùng cách lấy cao độ ở endpoint. Phương pháp D8 đã sửa chưa được bật để ghi slope mới vào Silver. Các giá trị thử nghiệm 500 m, 0,1 km² và tỷ lệ chiều dài 0,5–2 chưa được chốt cho production.

Cần đối chiếu vị trí ba nhánh ở hợp lưu còn vướng với mạng D8 và nguồn tham chiếu, sau đó kiểm tra phép ghép chung trên cả component. Kết quả trên một mẫu độc lập sẽ dùng để đánh giá ngưỡng snap, độ lệch tuyến, chiều dài và chất lượng profile cao độ trước khi ghi slope. Reach còn bất định tiếp tục giữ `null/warning`.

Xem cách dựng pilot và các tham số thực thi trong [runbook River DEM](runbooks/river_hydrologic_dem_pilot.md).

## Kiểm tra chiều dài và xác minh hợp lưu ba nhánh

Bộ ghép hiện so sánh chiều dài D8 với chiều dài geometry của reach sau khi chiếu sang hệ mét. Hai tham số `min_path_length_ratio` và `max_path_length_ratio` mặc định là 0,5 và 2,0 cho nhánh D8 thử nghiệm. Cặp ô ngoài khoảng bị loại ngay khi tìm phép ghép. Bước tính slope cũng kiểm tra lại nếu nhận node từ bên ngoài bộ ghép. Kết quả bị loại mang mã `path_length_out_of_range` và slope rỗng.

Trên lưới pilot đã mở sang tây, 16 ô chung còn lại ở hợp lưu ba nhánh đều có ít nhất hai nhánh đi vào từ cùng một ô ngay trước đích. Một ví dụ khi chọn ô chung gần node HydroRIVERS nhất cho thấy hai lần nhập dòng cách nhau khoảng 127 m dọc đường D8. Reach `41125763` và `41126903` gặp nhau trước ở khoảng 103,28510°E, 22,03864°N. Reach `41126531` nhập vào sau ở khoảng 103,28597°E, 22,03946°N. Đây là kết quả trên miền DEM pilot và bộ tham số thử. Quy tắc giữ một ô snap chung cho mỗi node HydroRIVERS vẫn được áp dụng, nên cụm này chưa đủ điều kiện để ghi slope.

Lần chạy bộ ghép trên cả 14 reach với giới hạn 160 ứng viên mỗi node và 20.000 trạng thái tìm kiếm trả về `assignment_budget_exceeded`. Phép kiểm tra riêng hợp lưu ở trên xác định lý do cụm ba nhánh không đạt trong phạm vi thử. Hai kết quả này cần được đọc riêng khi đánh giá bộ ghép.

## Xử lý đoạn nhập dòng chung trong bộ ghép

`max_shared_confluence_length_m` mặc định bằng 0. Khi pilot đặt giá trị dương, bộ ghép cho phép hai reach cùng đi vào một node HydroRIVERS có đoạn D8 cuối trùng nhau, nếu phần trùng là đoạn liên tục sát đích và chiều dài trong giới hạn đã cấu hình. Các nhánh chồng nhau nhận `split_confluence` và giữ slope, chênh cao ở `null`. Reach khác có thể giữ kết quả nếu phép ghép toàn component và các kiểm tra cao độ đều đạt. Các đường đi qua một node khác hoặc chồng nhau ngoài phạm vi hợp lưu vẫn bị loại.

Bộ ghép lập chỉ mục tuyến D8 theo ô bắt đầu, kiểm tra đường chồng nhau ngay khi có đủ hai đầu reach, và thử lựa chọn có điểm tốt trước. Giới hạn trạng thái và quy tắc cảnh báo khi có hai nghiệm gần bằng vẫn áp dụng.

Pilot mới dùng giới hạn thử 150 m cho đoạn nhập dòng chung. Lần chạy cả 14 reach vẫn chạm giới hạn 20.000 trạng thái. Khi tách riêng bốn reach quanh hợp lưu ba nhánh và cho phép tối đa 100.000 trạng thái, bộ ghép trả về `ambiguous_snap` thay vì chọn một trong các nghiệm gần điểm nhau. Test tổng hợp xác nhận trường hợp nghiệm rõ ràng giữ được slope của reach đi ra và để rỗng slope của hai nhánh chồng nhau. Cấu hình production tiếp tục dùng cách hiện tại.

### Pilot toàn mạng với 100.000 trạng thái

Giữ nguyên miền DEM mở sang tây, 14 reach, bán kính snap 500 m, ngưỡng diện tích góp nước 0,1 km², giới hạn 160 ô/node và đoạn nhập dòng chung tối đa 150 m. Tăng riêng giới hạn tìm kiếm từ 20.000 lên 100.000 vẫn trả `assignment_budget_exceeded` cho 14/14 reach sau 242 giây và không xuất slope.

Thử lọc trước theo kết nối D8, phạm vi bên trong miền, độ lệch tuyến và tỷ lệ chiều dài của từng reach giảm tổng số ô ứng viên từ 1.157 xuống 626 trên 15 node. Bộ ghép sau lọc vẫn chạm cả hai giới hạn thử 20.000 và 100.000 trạng thái. Ở mức 100.000, riêng bước ghép mất 77 giây sau khi đã tạo danh sách rút gọn và chưa tìm được phép ghép toàn mạng. Kết quả này chưa xác định mạng có nghiệm hợp lệ hay không.

Hướng tiếp theo là tiền kiểm tra các tổ hợp nhánh ngay tại từng hợp lưu, rồi truyền tập ô còn khả thi dọc mạng để loại tiếp các lựa chọn thiếu hỗ trợ trước khi tìm phép ghép toàn mạng. Các phép thử trên đây chưa thay đổi cấu hình hoặc ghi slope vào Silver.

### Pilot lọc theo cả hợp lưu (20/11/2026)

Dựng lại đúng lưới DEM của pilot mở sang tây từ hai tile Raw đã kiểm tra SHA-256. Ngoài các điều kiện của từng reach, phép thử chỉ giữ ô có ít nhất một tổ hợp đường D8 hợp lệ cho tất cả reach kề tại node. Tổ hợp phải dùng các ô riêng cho các node khác nhau, tránh đi xuyên node khác và tuân thủ giới hạn 150 m cho đoạn nhập dòng chung. Tập còn lại được truyền sang các node kề đến khi ổn định.

Số ô ứng viên trên 15 node giảm từ 1.157 xuống 626 sau lọc từng reach và xuống 535 sau lọc cả hợp lưu. Lọc cả hợp lưu mất 16 giây trên lần chạy này. Bộ ghép trên danh sách đã lọc tìm được hai phép ghép đầy đủ cho 14 reach trong 17 giây nhưng vẫn chạm giới hạn 20.000 trạng thái. Hai nghiệm tốt nhất đã gặp có điểm 16,33638 và 16,33830. Khoảng cách 0,00192 nhỏ hơn ngưỡng phân biệt 0,01. Bộ ghép chưa chứng minh đây là hai nghiệm tốt nhất toàn cục, và chưa có slope được chấp nhận.

Giữ `elevation_drop_m` và `channel_slope_m_m` từ phương pháp D8 ở `null` cho các reach pilot chưa xác minh. Không bật kết quả thử nghiệm trong cấu hình Silver.

Đối chiếu thêm hai phép ghép tìm được bằng chính bước kiểm tra profile cao độ. Chỉ ô đầu của reach `41126532` thay đổi, dịch 30 m. Chênh cao gốc và chiều dài D8 lần lượt là 174,88 m / 863,97 m và 176,64 m / 833,97 m. Tỷ số thô đổi từ 0,2024 sang 0,2118 m/m. Cả hai trường hợp đều giữ slope rỗng vì reach có đoạn nhập dòng chung. Trong mỗi nghiệm, tổng cộng 10 reach mang `split_confluence`, 2 reach mang `excessive_conditioning`, 1 reach mang `negative_physical_drop` và 1 reach mang `original_profile_anomaly`. Trong hai nghiệm đã gặp, cả 14 reach đều giữ slope rỗng sau kiểm tra riêng từng reach.
