# Thiết kế sửa tính nhất quán AOI và phục hồi coverage dữ liệu

**Ngày:** 08/11/2026. **Phạm vi:** thiết kế sửa lỗi đã xác minh. Code đã được triển
khai và đang kiểm thử rollout có giới hạn; trạng thái dữ liệu thật xem
[runbook](../../runbooks/aoi_coverage_repair.md), không suy toàn lịch sử đã repair.

## 1. Bằng chứng và nguyên nhân

Core Sơn La lấy từ hành chính 2025, ranh quốc gia lấy GADM 4.1. Hai nguồn lệch nhau:
core có khoảng 17,01 km² nằm ngoài polygon GADM. `select_basins_with_upstream`
chọn mọi basin có `intersects`, kể cả mảnh giao nhỏ, rồi thêm một hop upstream.

Basin `4121032040` giao core khoảng 0,003813 km², được chọn toàn bộ; basin upstream
`4121550250` được thêm tiếp. AOI quốc gia dựng độc lập không chứa phần diện tích
này. Chênh hydrological AOI khoảng 336,22 km²; make-valid không tự giải quyết
chênh phạm vi đó. Hai AOI hydro hiện còn geometry component không hợp lệ.

Kết quả đọc catalog/source ngày 08/11:

| Kiểm tra | Kết quả |
| --- | --- |
| HydroBASINS/BasinATLAS Bronze | Mỗi nguồn 3.196 row, có cả hai basin trên |
| HydroRIVERS Bronze | 43.496 reach; ID unique, 14 field nguồn đủ, LineString hợp lệ |
| HydroRIVERS gốc giao AOI Sơn La | 2.047 reach; 16 reach không giao AOI quốc gia |
| 16 reach thiếu | 9 thuộc `4121032040`, 7 thuộc `4121550250` |
| Grid GSMaP | 264 cell giao AOI local; thiếu 3 cell do national scope |
| Grid ERA5-Land | 264 cell giao AOI local; thiếu 4 cell do national scope |
| Grid IFS theo definition | 265 cell giao AOI local; 3 bị loại nếu dùng national scope cũ; chưa có grid IFS trong catalog đã kiểm tra |
| Weather Bronze | 23.832 slice GSMaP, 281.232 slice ERA5; không có các index thiếu đã kiểm tra |

Các count là baseline của dữ liệu hiện tại, không là constant hard-code cho AOI khác.

## 2. Quyết định sửa trong đợt này

1. Giữ 179 basin Sơn La hiện tại. Không tự loại hai basin dựa trên một threshold
   diện tích mới, không đổi ranh hành chính nguồn để ép chúng khớp.
2. National basin selection phải chứa local basin selection bằng ID; national
   hydro geometry phải phủ local hydro geometry sau chuẩn hóa.
3. Sửa geometry bằng make-valid, chỉ giữ polygon có diện tích dương, normalize
   biểu diễn trước hash. Không dùng buffer lớn để che lỗi coverage.
4. Grid registry bổ sung cell còn thiếu, giữ ID/index/grid version và membership
   cũ; expected cell set lấy trực tiếp từ local AOI, không lấy giao hai AOI.
5. Tách identity geometry grid, logical AOI và yêu cầu cell selection. Cell selection
   digest thay đổi phải vô hiệu hóa reuse không đủ cell, ngay cả khi AOI geometry
   và timestamp không đổi. Watermark thời gian không thay thế coverage audit lịch sử.
6. Reuse theo thứ tự: Raw đầy đủ → provider payload cache đầy đủ → provider.
   Raw scoped hiện tại của GSMaP/ERA5 đã chọn cell riêng; không chứa pixel bị loại
   thì phải dùng bản provider còn cache hoặc fetch lại.
7. Giữ Raw/Bronze revision cũ và Iceberg snapshots. Tạo object/revision mới cho
   payload thay đổi, ghi lineage replacement; không ghi đè payload bất biến.
8. Downstream chỉ chọn revision đủ coverage và authoritative theo policy xác định.
   Source revision là hash identity, không phải số thứ tự để chọn MAX.

Rà soát policy chọn basin theo mảnh giao nhỏ là việc riêng sau đợt repair. Nếu
thay đổi tập basin tương lai, phải tăng policy/build version và đo blast radius.

## 3. Ranh giới cần sửa

- **AOI bootstrap:** validate/union local–national selection, ghi báo cáo coverage.
- **Static Landing:** preflight AOI, chuẩn bị subset HydroRIVERS mới từ local;
  audit HydroBASINS/BasinATLAS trước quyết định republish.
- **Weather Ingest shared cho bốn DAG:** grid, selection fingerprint, reuse,
  historical coverage reconciliation, scope validation và bounded repair.
- **Bronze/Silver gates phục hồi:** Bronze phải chứng minh cell set; Silver phải
  chọn revision đúng và không ghép old/new ERA5 accumulation tùy tiện.

Ba nhóm đầu là sửa nguyên nhân. Các gate downstream là phần bắt buộc của migration
để bản mới không dùng lại input thiếu hoặc manifest cũ như bằng chứng đã sửa.
Không xây thêm DAG AOI hay DAG Weather Repair riêng; dùng CLI audit/plan và DAG hiện có.

## 4. Contract coverage

`cell_selection_digest = SHA256(canonical_json(grid_version, sorted(cell_indices)))`.
Đây là digest cell membership, không phải checksum values. Cùng số cell nhưng
khác cell indices phải tạo digest khác. Không đưa Airflow run ID vào digest.

Một object đủ spatial coverage khi metadata/payload chứng minh có mọi expected
cell cho đúng grid/window/variables; nodata value vẫn là một cell có trong payload.
Missing cell và nodata value là hai DQ finding khác nhau.

Thêm field metadata selection có version trong planned/scoped DTO và Raw manifest;
không bắt buộc đổi physical Bronze schema. Legacy thiếu digest phải kiểm cell set
thực tế qua index/metadata rồi cache audit evidence theo object/checksum/requirement.
Không tự nâng metadata object bất biến thành “đã đủ” nếu chưa có evidence.

Coverage repair chỉ xét khoảng đã ingest hoặc khoảng được chỉ định rõ ràng, có
object limit; không tự mở rộng từ 2020 đến hiện tại ngoài request. Không reset
watermark cũ. Kết quả no-data/unrecoverable không được tính là đã lấp coverage.

## 5. Silver và revision

Trước normalization, chọn một authoritative slice cho từng logical source/product/
cycle/window/grid/variable/layer/scope. Cần coverage evidence và metadata công bố/
retrieval/supersession đã pin; không xếp hạng hash. Không trộn NOW với Standard,
không thay cả cycle IFS bằng product khác.

Giữ lịch sử Silver revision theo schema hiện có. Repair run công bố selected
object/slice manifest và output snapshot để consumer xác định bản được dùng;
không SUM cả old/new revision thành mưa gấp đôi. Nếu consumer chưa có selector,
gate nghiệm thu không được coi là qua. Không xóa lịch sử để tạo cảm giác đã hết trùng.

Giữ chia tháng, bounded MERGE và checkpoint. Đổi revision selection phải tăng
algorithm version, không dùng lại manifest v3. Tháng bị sửa accumulation cuối
tháng có thể làm dirty 00 UTC tháng kế tiếp, phải đưa tháng kế tiếp vào repair plan.

## 6. Rollout và phục hồi

- Lưu baseline snapshots, checksum AOI và report trước khi thay file.
- Audit/plan mặc định read-only đối với lakehouse; apply là thao tác riêng có scope.
- Pilot 1 ngày GSMaP và 1 tháng ERA5, chưa fan-out full lịch sử.
- Các source ổn không fetch lại; không xóa volume, không expire snapshot trong repair.
- IFS/NOW cũ hết availability hoặc Raw 7 ngày không recover được phải báo gap thật,
  không giả lập data hoặc thay timestamp bằng dữ liệu hiện tại.
- Rerun pilot phải skip/reuse đúng; rollback dùng artifact/snapshot đã ghi nhận,
  không tự rollback toàn catalog khi có writer mới hơn.

Plan: [AOI coverage repair](../plans/2026-11-08-aoi-coverage-repair.vi.md).
