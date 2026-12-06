import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore


def test_edge_nullable_evolution_preserves_legacy_rows(tmp_path):
    from flashflood_data.pipelines.silver_river.runtime import ensure_river_hydraulic_schema

    catalog = SqlCatalog("fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "w").as_uri())
    catalog.create_namespace("silver")
    expected = table_schema(("silver", "river_reach_edge"))
    legacy = pa.schema(list(expected)[:8])
    table = catalog.create_table(("silver", "river_reach_edge"), schema=legacy)
    table.append(
        pa.Table.from_pylist(
            [
                {
                    "river_version": "v1",
                    "upstream_reach_id": "r1",
                    "downstream_reach_id": None,
                    "topology_version": "t1",
                    "length_km": 1.0,
                    "elevation_drop_m": 10.0,
                    "channel_slope_m_m": 0.01,
                    "quality_status": "passed",
                }
            ],
            schema=legacy,
        )
    )
    store = IcebergTableStore(catalog)
    ensure_river_hydraulic_schema(store)
    table.refresh()
    assert [f.name for f in table.schema().fields] == expected.names
    row = table.scan().to_arrow().to_pylist()[0]
    assert row["elevation_drop_m"] == 10 and row["dem_path_length_m"] is None
    location = table.metadata_location
    ensure_river_hydraulic_schema(store)
    table.refresh()
    assert table.metadata_location == location
