# Pipeline Gold Impact và công bố release

**Mục tiêu.** Tính tác động và khả năng tiếp cận trên toàn AOI routing khi assessment hoặc bằng chứng thay đổi, rồi công bố một release nhất quán. [Roadmap](2026-12-07-gold-serving-kg-rollout.vi.md) · [Thiết kế đa basin](2026-12-07-gold-kg-impact-evacuation-routing.vi.md#2-quy-tắc-tính-tác-động-và-định-tuyến)

**Đầu vào.** Assessment set đã audit, `graph_version` READY, snapshots Silver và road evidence đúng chiều, phiên bản, thời hiệu và as-of. **Đầu ra.** `gold.basin_impact`, `gold.road_segment_impact`, `gold.release_settlement_accessibility`, `meta.risk_release_manifest` và asset `impact_release_published`.

## Thứ tự làm file

| Thứ tự | File | Trách nhiệm và nơi gọi |
| --- | --- | --- |
| 1 | `src/flashflood_data/shared/gold_impact_tables.py` · mới | Khai báo grain, schema và khóa ba bảng Impact và manifest. Đăng ký qua `src/flashflood_data/storage/iceberg_schemas.py` và `config/shared/metadata.yaml`. |
| 2 | `config/pipelines/gold/impact.yaml`, `config/quality/gold_impact.yaml` · mới | Policy theo scope, nhóm đích, profile xe, freshness và DQ. `inputs.py` chọn cấu hình theo context. |
| 3 | `src/flashflood_data/pipelines/gold_impact/models.py` · mới | Kiểu yêu cầu, snapshot đã ghim và model manifest. |
| 4 | `src/flashflood_data/pipelines/gold_impact/inputs.py` · mới | Chọn assessment, graph và evidence đủ điều kiện. Xác định `fact_digest`, `release_id` và nhóm target bị ảnh hưởng. |
| 5 | `src/flashflood_data/pipelines/gold_impact/exposure.py` · mới | Gọi KG theo lô, dedup ID, tính dân số/công trình/cầu/chiều dài đường và giữ coverage, evidence. |
| 6 | `src/flashflood_data/pipelines/gold_impact/road_policy.py` · mới | Hợp ảnh hưởng của toàn bộ basin một cạnh đi qua, ghép báo cáo đường, tạo tập cạnh bị đóng/cần tránh/thiếu dữ liệu và bằng chứng coverage. |
| 7 | `src/flashflood_data/pipelines/gold_impact/accessibility.py` · mới | Duyệt ngược từ nhiều đích theo nhóm/profile, tính baseline và tiếp cận sau tác động. Dùng kernel của Gold Road và `serving/routing/graph.py`. |
| 8 | `src/flashflood_data/pipelines/gold_impact/publish.py` · mới | Một writer commit đầu ra, kiểm count, version, lineage và ghi manifest cuối. |
| 9 | `src/flashflood_data/pipelines/gold_impact/runtime.py` · mới | Gọi inputs, KG, kernel và publisher để dùng chung cho DAG live và replay. |
| 10 | `src/flashflood_data/pipelines/gold_impact/airflow.py`, `airflow/dags/gold_impact_and_publish.py` · mới | `plan_impact → query_kg_and_compute → commit_impacts → publish_release`. Nhận asset assessment, road evidence, KG và dùng reconcile cho thay đổi còn sót hoặc báo cáo hết hạn. |

## Task và điều kiện đạt

- [ ] Kiểm schema bằng `tests/contract/storage/test_gold_impact_schema.py`. Kiểm `test_exposure.py`, `test_road_policy.py`, `test_accessibility.py` trong bộ unit mới của `gold_impact`. Một cạnh vẫn phải tránh nếu basin A hết nguy cơ nhưng basin B còn nguy cơ. `OPEN` chỉ cập nhật trạng thái báo cáo theo chiều, còn policy né lũ giữ căn cứ độc lập.
- [ ] Kiểm bản ở ngoài basin có hazard phải đi vòng hoặc đổi cơ sở y tế. Tách trường hợp mất tiếp cận có bằng chứng và trường hợp không biết do ngoài coverage. Đối chiếu baseline trên cùng graph và profile với Gold Road cũ.
- [ ] Kiểm `tests/integration/pipelines/test_gold_impact_publish.py` khi retry, hỏng giữa các commit, evidence hết hạn và update đến muộn. Phần đọc chỉ thấy release đủ ba đầu ra qua `meta.risk_release_manifest` ở trạng thái `PUBLISHED`.
- [ ] Chạy `tests/contract/infra/test_gold_impact_dag.py` và trigger tay một assessment set 3h. Sau đó bật asset/reconcile và kiểm một thay đổi đầu vào tạo đúng một release ngay cả khi dashboard đóng.

**Bàn giao.** Serving đọc được ba bảng qua cùng `release_id`. Bản đồ và route thấy nguồn tác động từ nhiều basin, với căn cứ truy lại được trong Neo4j. [Contract công bố](../../schema_contract/data.md#metarisk_release_manifest--một-dòng--release_id-đích)
