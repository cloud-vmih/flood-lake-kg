"""Old data and column IDs survive the two optional Gold column additions."""

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore


@pytest.mark.parametrize("name", [("gold", "basin_flood_assessment"), ("meta", "risk_release_manifest")])
def test_gold_simulation_evolution_is_nullable_and_idempotent(name, tmp_path):
    catalog = SqlCatalog("demo", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    catalog.create_namespace(name[:1])
    old = catalog.create_table(name, schema=pa.schema([table_schema(name).field(0)]))
    identifier = old.schema().fields[0]
    old.append(pa.Table.from_pylist([{identifier.name: "live"}], schema=old.schema().as_arrow()))
    before = old.current_snapshot().snapshot_id
    store = IcebergTableStore(catalog)
    upgraded = store.ensure_table(name)
    assert not upgraded.schema().find_field("simulation_id").required
    assert upgraded.schema().fields[0] == identifier
    assert table_schema(name).field("simulation_id").nullable
    assert upgraded.scan(selected_fields=("simulation_id",)).to_arrow().to_pylist() == [{"simulation_id": None}]
    assert store.ensure_table(name).schema().schema_id == upgraded.schema().schema_id
    assert upgraded.current_snapshot().snapshot_id == before
