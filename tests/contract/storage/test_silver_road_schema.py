import pyarrow as pa

from flashflood_data.pipelines.silver_road.models import BASIN_COLUMNS, EDGE_COLUMNS, NODE_COLUMNS
from flashflood_data.storage.iceberg_schemas import table_schema


def test_road_contract_preserves_crossing_evidence():
    node = table_schema(("silver", "dim_road_node"))
    edge = table_schema(("silver", "dim_road_edge"))
    overlap = table_schema(("silver", "road_basin"))
    assert node.names == list(NODE_COLUMNS)
    assert edge.names == list(EDGE_COLUMNS)
    assert overlap.names == list(BASIN_COLUMNS)
    assert edge.field("osm_way_id").type == pa.int64()
    assert edge.field("ford").type == pa.bool_()
    assert edge.field("ford").nullable
    assert edge.field("osm_layer").type == pa.string()
    assert edge.field("osm_layer").nullable
    assert not edge.field("source_object_id").nullable
