"""Physical keys, evidence lineage and registry for five Flood Silver outputs."""

from pathlib import Path

import pyarrow as pa
import yaml

from flashflood_data.pipelines.flood_events.models import EVENT_TABLE_KEYS
from flashflood_data.storage.iceberg_schemas import table_schema


def test_five_schemas_have_required_keys_and_quality_status():
    for table, keys in EVENT_TABLE_KEYS.items():
        schema = table_schema(("silver", table))
        assert all(not schema.field(key).nullable for key in keys)
        assert not schema.field("quality_status").nullable


def test_mention_offsets_reference_document_version_and_evidence_hash():
    schema = table_schema(("silver", "flood_event_mention"))
    assert schema.field("evidence_start").type == pa.int64()
    assert schema.field("evidence_end").type == pa.int64()
    for name in ("document_id", "document_version", "evidence_text", "evidence_text_hash"):
        assert not schema.field(name).nullable
    evidence = table_schema(("silver", "event_evidence"))
    assert "mention_id" in evidence.names and "chunk_id" not in evidence.names


def test_all_outputs_registered_with_shared_flood_policy():
    root = Path(__file__).resolve().parents[3]
    registry = yaml.safe_load((root / "config/shared/metadata.yaml").read_text())["datasets"]
    for table in EVENT_TABLE_KEYS:
        assert registry[f"silver.{table}"]["quality_policy_id"] == "silver_flood_events-v1"
