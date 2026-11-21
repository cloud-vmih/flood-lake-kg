"""Business keys shared by Flood Silver schemas and Spark publishers."""

from types import MappingProxyType

EVENT_TABLE_KEYS = MappingProxyType(
    {
        "source_document": ("document_id", "document_version"),
        "flood_event_mention": ("mention_id",),
        "observed_flood_event": ("flood_event_id", "event_revision"),
        "event_evidence": ("flood_event_id", "event_revision", "mention_id", "evidence_role"),
        "event_basin": (
            "flood_event_id",
            "event_revision",
            "basin_id",
            "basin_version",
            "relation_type",
        ),
    }
)
