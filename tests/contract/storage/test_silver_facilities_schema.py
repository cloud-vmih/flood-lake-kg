"""Physical schema and registry contracts for Silver facilities outputs."""

from pathlib import Path

import pyarrow as pa
import yaml

from flashflood_data.storage.iceberg_schemas import table_schema


def test_facility_schema_has_source_and_version() -> None:
    schema = table_schema(("silver", "dim_facility"))

    assert {"facility_id", "facility_version", "source_object_id", "geometry_wkb"} <= set(schema.names)
    for name in ("facility_id", "facility_version", "facility_type", "geometry_wkb", "source_object_id"):
        assert not schema.field(name).nullable
    assert schema.field("capacity").type == pa.int32()
    assert schema.field("criticality_level").type == pa.int32()


def test_facility_basin_schema_has_composite_identity() -> None:
    schema = table_schema(("silver", "facility_basin"))

    required = (
        "facility_id", "facility_version", "basin_id", "basin_version",
        "geometry_processing_version", "spatial_relation", "quality_status",
    )
    assert all(not schema.field(name).nullable for name in required)
    assert schema.field("distance_to_stream_m").type == pa.float64()
    assert schema.field("distance_to_outlet_m").type == pa.float64()


def test_facilities_outputs_are_registered_with_their_quality_policy() -> None:
    root = Path(__file__).resolve().parents[3]
    datasets = yaml.safe_load((root / "config/shared/metadata.yaml").read_text(encoding="utf-8"))["datasets"]

    for table in ("silver.dim_facility", "silver.facility_basin"):
        assert datasets[table]["quality_policy_id"] == "silver_facilities-v1"
