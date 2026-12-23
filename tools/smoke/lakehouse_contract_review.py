"""Compare actual Iceberg table schemas and snapshots with the configured contract."""

import json
from pathlib import Path

import pyarrow as pa

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema

LAYERS = {"bronze", "silver", "gold", "meta", "quarantine"}


def physical_type(data_type):
    if pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
        return f"list<{physical_type(data_type.value_type)}>"
    if pa.types.is_large_string(data_type):
        return "string"
    if pa.types.is_large_binary(data_type):
        return "binary"
    return str(data_type)


def describe(table, expected):
    schema = table.schema()
    actual = {field.name: field for field in schema.as_arrow()}
    snapshot = table.current_snapshot()
    report = {
        "snapshot": str(snapshot.snapshot_id) if snapshot else None,
        "columns": len(actual),
        "spec_id": table.spec().spec_id,
        "partitions": [
            {"field": item.name, "transform": str(item.transform)} for item in table.spec().fields
        ],
        "identifier_fields": sorted(schema.find_column_name(item) for item in schema.identifier_field_ids),
    }
    if expected is None:
        return {**report, "status": "no_runtime_contract"}
    missing = sorted(set(expected.names) - actual.keys())
    extra = sorted(actual.keys() - set(expected.names))
    differences = []
    for field in expected:
        if candidate := actual.get(field.name):
            left = (physical_type(field.type), field.nullable)
            right = (physical_type(candidate.type), candidate.nullable)
            if left != right:
                differences.append({"field": field.name, "expected": left, "actual": right})
    incompatible = bool(missing or differences)
    return {**report, "status": "incompatible" if incompatible else "extension" if extra else "matching",
            "missing": missing, "extra": extra, "differences": differences}


def inspect(catalog, registry):
    existing = {table for namespace in catalog.list_namespaces() if namespace[0] in LAYERS
                for table in catalog.list_tables(namespace)}
    declared = {tuple(row["dataset_id"].split(".")[-2:]) for row in registry}
    report = {}
    for identifier in sorted(existing | declared):
        name = ".".join(identifier)
        if identifier not in existing:
            report[name] = {"status": "not_materialized"}
            continue
        try:
            expected = table_schema(identifier)
        except KeyError:
            expected = None
        report[name] = describe(catalog.load_table(identifier), expected)
    return report


def main():
    settings = LakehouseSettings()
    registry = load_dataset_registry(Path(settings.project_root) / "config/shared/metadata.yaml",
                                    catalog_name=settings.polaris_catalog)
    print(json.dumps(inspect(load_polaris_catalog(settings), registry), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
