"""Road status Bronze and Silver Arrow table definitions."""

RAW = ("bronze", "road_status_raw")
EVIDENCE = ("silver", "road_status_evidence")
TABLE_KEYS = {RAW: ("object_id", "source_row_number"), EVIDENCE: ("evidence_id", "match_version")}
