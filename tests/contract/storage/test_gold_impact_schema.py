from datetime import UTC, datetime

import pyarrow as pa

from flashflood_data.shared.gold_impact_tables import GOLD_IMPACT_KEYS
from flashflood_data.storage.iceberg_schemas import table_schema


def test_road_impact_grain_includes_direction_and_vehicle_profile():
    identifier = ("gold", "road_segment_impact")
    schema = table_schema(identifier)

    assert GOLD_IMPACT_KEYS[identifier] == (
        "release_id", "target_time", "road_edge_id", "road_version", "direction",
        "vehicle_profile_id",
    )
    assert all(not schema.field(column).nullable for column in GOLD_IMPACT_KEYS[identifier])
    assert schema.field("field_status").nullable


def test_release_manifest_exposes_required_coverage_and_versioned_pins():
    schema = table_schema(("meta", "risk_release_manifest"))
    assert schema.field("assessment_window_refs").nullable
    for column in (
        "release_id", "graph_version", "road_version", "coverage_ref", "coverage_sha256",
        "input_snapshot_refs", "output_snapshot_refs", "status",
    ):
        assert not schema.field(column).nullable
    assert pa.array(
        [[datetime(2026, 12, 7, tzinfo=UTC)]], type=schema.field("target_times").type,
    ).to_pylist() == [[datetime(2026, 12, 7, tzinfo=UTC)]]
