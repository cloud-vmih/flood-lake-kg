"""Keep physical River output nullability and types aligned with domain contracts."""

import pyarrow as pa

from flashflood_data.storage.iceberg_schemas import table_schema


def test_river_physical_contracts_have_publishable_keys_and_numeric_measurements():
    reach = table_schema(("silver", "dim_river_reach"))
    assert reach.names == [
        "river_reach_id",
        "river_version",
        "geometry_wkb",
        "crs",
        "hydrorivers_id",
        "osm_way_id",
        "river_name",
        "stream_order",
        "length_km",
        "upstream_node_id",
        "downstream_node_id",
        "source_object_id",
    ]
    assert reach.field("geometry_wkb").type == pa.binary()
    assert reach.field("length_km").type == pa.float64()
    assert not reach.field("river_version").nullable
    assert reach.field("river_name").nullable
    edge = table_schema(("silver", "river_reach_edge"))
    assert edge.field("downstream_reach_id").nullable
    assert edge.field("channel_slope_m_m").nullable
    assert not edge.field("topology_version").nullable
    relation = table_schema(("silver", "river_basin"))
    assert relation.field("length_inside_km").type == pa.float64()
    assert not relation.field("geometry_processing_version").nullable
    assert not relation.field("basin_version").nullable


def test_hydraulic_measurements_are_nullable_and_source_length_remains_separate():
    edge = table_schema(("silver", "river_reach_edge"))
    for field in (
        "dem_path_length_m",
        "hydraulic_method",
        "hydraulic_quality_status",
        "hydraulic_reason_code",
        "hydrology_artifact_id",
    ):
        assert edge.field(field).nullable
    assert edge.field("dem_path_length_m").type == pa.float64()
