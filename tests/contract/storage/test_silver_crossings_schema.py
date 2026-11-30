import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

IDENTIFIER = ("silver", "river_crossing")


def test_crossing_registered_schema_follows_publish_column_order():
    schema = table_schema(IDENTIFIER)

    from flashflood_data.pipelines.silver_crossings.models import OUTPUT_COLUMNS

    assert (
        schema.names
        == list(OUTPUT_COLUMNS)
        == [
            "crossing_id",
            "road_edge_id",
            "road_version",
            "river_reach_id",
            "river_version",
            "crossing_type",
            "geometry_wkb",
            "crs",
            "deck_height_m",
            "geometry_processing_version",
            "quality_status",
            "waterway_osm_id",
            "waterway_object_id",
        ]
    )
    assert schema.field("geometry_wkb").type == pa.binary()
    assert schema.field("deck_height_m").type == pa.float64()
    assert {field.name for field in schema if field.nullable} == {
        "deck_height_m",
        "river_reach_id",
        "waterway_osm_id",
        "waterway_object_id",
    }
    assert schema.field("waterway_osm_id").type == pa.string()
    assert schema.field("waterway_object_id").type == pa.string()


def test_ensure_crossing_table_evolves_legacy_rows_in_place(tmp_path):
    catalog = SqlCatalog(
        "crossing_evolution",
        uri="sqlite:///:memory:",
        warehouse=(tmp_path / "warehouse").as_uri(),
    )
    catalog.create_namespace("silver")
    legacy_schema = pa.schema(
        [
            pa.field("crossing_id", pa.string(), nullable=False),
            pa.field("road_edge_id", pa.string(), nullable=False),
            pa.field("road_version", pa.string(), nullable=False),
            pa.field("river_reach_id", pa.string(), nullable=False),
            pa.field("river_version", pa.string(), nullable=False),
            pa.field("crossing_type", pa.string(), nullable=False),
            pa.field("geometry_wkb", pa.binary(), nullable=False),
            pa.field("crs", pa.string(), nullable=False),
            pa.field("deck_height_m", pa.float64()),
            pa.field("geometry_processing_version", pa.string(), nullable=False),
            pa.field("quality_status", pa.string(), nullable=False),
        ]
    )
    legacy_row = {
        "crossing_id": "legacy-crossing",
        "road_edge_id": "road-edge",
        "road_version": "road-release",
        "river_reach_id": "reach-1",
        "river_version": "river-release",
        "crossing_type": "bridge",
        "geometry_wkb": b"point",
        "crs": "EPSG:4326",
        "deck_height_m": None,
        "geometry_processing_version": "crossing-v1",
        "quality_status": "passed",
    }
    table = catalog.create_table(IDENTIFIER, legacy_schema)
    table.append(pa.Table.from_pylist([legacy_row], schema=legacy_schema))
    legacy_snapshot = table.current_snapshot().snapshot_id
    legacy_ids = {field.name: field.field_id for field in table.schema().fields}

    store = IcebergTableStore(catalog)
    evolved = store.ensure_table(IDENTIFIER)
    assert evolved.current_snapshot().snapshot_id == legacy_snapshot
    assert {field.name: field.field_id for field in evolved.schema().fields[:11]} == legacy_ids
    assert not evolved.schema().find_field("river_reach_id").required
    assert evolved.scan().to_arrow().to_pylist() == [
        {**legacy_row, "waterway_osm_id": None, "waterway_object_id": None}
    ]
    assert store.ensure_table(IDENTIFIER).metadata_location == evolved.metadata_location

    osm_row = {
        **legacy_row,
        "crossing_id": "waterway-crossing",
        "river_reach_id": None,
        "geometry_processing_version": "crossing-v2",
        "waterway_osm_id": "800",
        "waterway_object_id": "osm-source-object",
    }
    evolved.append(pa.Table.from_pylist([osm_row], schema=table_schema(IDENTIFIER)))
    rows = {row["crossing_id"]: row for row in evolved.scan().to_arrow().to_pylist()}
    assert rows["legacy-crossing"]["river_reach_id"] == "reach-1"
    assert rows["waterway-crossing"] == osm_row
