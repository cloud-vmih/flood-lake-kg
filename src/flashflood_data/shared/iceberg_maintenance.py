"""Iceberg manifest settings shared by ingestion and Spark maintenance."""

MANIFEST_MERGE_PROPERTY = "commit.manifest-merge.enabled"
WEATHER_MANIFEST_TABLES = (
    ("meta", "source_objects"),
    ("meta", "object_lifecycle"),
    ("meta", "ingest_attempts"),
    ("meta", "pipeline_runs"),
    ("meta", "table_snapshot_ref"),
    ("meta", "quality_results"),
    ("meta", "lineage_edges"),
    ("bronze", "weather_raster_slice"),
)
