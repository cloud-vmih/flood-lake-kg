# Gold Road Accessibility

DAG [`gold_road_accessibility`](../../../../airflow/dags/gold_road_accessibility.py)
so sánh khả năng đến công trình thiết yếu hoặc cổng ra vào khi một số đoạn
đường hay giao cắt bị gián đoạn. Mô phỏng tính trên cả mạng đường đã chọn,
bao gồm các cạnh có thể đi vòng giữa nhiều basin.

## Đầu vào và cách chạy

Cần bản Road Silver đã audit, [hồ sơ địa hình và ETA](../silver_road_routing_profile/README.md)
và [điểm tiếp cận](../silver_road_access_points/README.md) khớp phiên bản.
DAG có thể đọc thêm giao cắt, [bằng chứng trạng thái đường](../road_status_ingest/README.md)
và đánh giá nguy cơ Gold theo chế độ chạy.

Để mô phỏng một đoạn đường bị đóng, trigger thủ công như sau. Có thể truyền
`crossing_ids` để mô phỏng ở cầu hoặc ngầm, và `road_version` để ghim graph.

```json
{
  "mode": "scenario",
  "vehicle_profile_id": "car",
  "close_edge_ids": ["<road_edge_id>"]
}
```

DAG cũng đăng ký hai asset `road_status_updated` và `flood_assessment_updated`.
Lượt chạy theo sự kiện cần asset tương ứng được pipeline nguồn phát.
[Cấu hình trigger và sự kiện](../../../../docs/runbooks/road_routing_accessibility.md#2-chạy-kịch-bản-gián-đoạn).

## Flow và đầu ra

| Task | Công việc |
| --- | --- |
| `plan_gold_accessibility` | Đọc yêu cầu hoặc thông tin từ asset, xác định thời điểm và bộ snapshot dùng cho kịch bản. |
| `publish_gold_accessibility` | Dựng graph có hướng, áp dụng gián đoạn, so sánh với điều kiện cơ sở và ghi kết quả, audit vào Iceberg. |

`gold.road_scenario` lưu danh tính và thông tin kịch bản.
`gold.road_disruption_scenario` ghi các gián đoạn được áp dụng.
`gold.settlement_accessibility` lưu khả năng tiếp cận của từng khu dân cư,
chi phí đi cơ sở và chi phí theo kịch bản. Kết quả truy vấn theo `scenario_id`.
Luồng công bố bản đồ theo `release_id` đọc `gold.release_settlement_accessibility`
do [Gold Impact](../gold_impact/README.md) ghi.

## File để đọc

1. [airflow.py](airflow.py) định nghĩa trigger. [runtime.py](runtime.py) chọn
   snapshot có audit, dựng mạng đường và công bố các bảng.
2. [scenario.py](scenario.py) áp dụng gián đoạn và so sánh khả năng tiếp cận.
   [graph.py](../../serving/routing/graph.py) chứa thuật toán định tuyến dùng chung.
