import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore


def test_threshold_schema_evolution_keeps_existing_rows_and_snapshots(tmp_path):
    catalog = SqlCatalog("threshold_schema", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    catalog.create_namespace(("gold",))
    name = ("gold", "basin_flood_assessment")
    contract = table_schema(name)
    legacy = catalog.create_table(
        name,
        schema=pa.schema([
            contract.field("assessment_id"),
            pa.field("excess_threshold_mm", pa.float64()),
            pa.field("runoff_threshold_mm", pa.float64()),
        ]),
    )
    legacy.append(pa.Table.from_pylist(
        [{"assessment_id": "a", "excess_threshold_mm": 8.0, "runoff_threshold_mm": 3.0}],
        schema=legacy.schema().as_arrow(),
    ))
    before = legacy.current_snapshot().snapshot_id

    store = IcebergTableStore(catalog)
    table = store.ensure_table(name)
    schema_id = table.schema().schema_id
    assert table.current_snapshot().snapshot_id == before
    columns = set(table.schema().column_names)
    assert {"excess_threshold_ref_id", "runoff_threshold_ref_id"} <= columns
    assert not {"excess_threshold_mm", "runoff_threshold_mm"} & columns
    assert table.scan(selected_fields=("assessment_id", "excess_threshold_ref_id")).to_arrow().to_pylist() == [
        {"assessment_id": "a", "excess_threshold_ref_id": None},
    ]
    historical = table.scan(snapshot_id=before, selected_fields=("excess_threshold_mm", "runoff_threshold_mm"))
    assert historical.to_arrow().to_pylist() == [{"excess_threshold_mm": 8.0, "runoff_threshold_mm": 3.0}]
    assert store.ensure_table(name).schema().schema_id == schema_id


def test_seasonal_reference_evolution_preserves_legacy_percentile_snapshot(tmp_path):
    catalog = SqlCatalog("seasonal_reference_schema", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    catalog.create_namespace(("gold",))
    name = ("gold", "basin_scs_cn_reference")
    contract = table_schema(name)
    legacy = catalog.create_table(name, schema=pa.schema([
        contract.field("reference_id"), contract.field("p99_mm"), contract.field("q33_m3m3"),
    ]))
    legacy.append(pa.Table.from_pylist([
        {"reference_id": "rain", "p99_mm": 18.0, "q33_m3m3": None},
        {"reference_id": "soil", "p99_mm": None, "q33_m3m3": 0.2},
    ], schema=legacy.schema().as_arrow()))
    snapshot = legacy.current_snapshot().snapshot_id
    store = IcebergTableStore(catalog)
    upgraded = store.ensure_table(name)

    assert upgraded.current_snapshot().snapshot_id == snapshot
    assert store.ensure_table(name).schema().schema_id == upgraded.schema().schema_id
    assert upgraded.scan(
        selected_fields=("reference_id", "p99_mm", "q33_m3m3", "source_profile_json", "p95_mm"),
    ).to_arrow().to_pylist() == [
        {"reference_id": "rain", "p99_mm": 18.0, "q33_m3m3": None, "source_profile_json": None, "p95_mm": None},
        {"reference_id": "soil", "p99_mm": None, "q33_m3m3": 0.2, "source_profile_json": None, "p95_mm": None},
    ]
    assert upgraded.scan(snapshot_id=snapshot).count() == 2
