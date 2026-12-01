"""Versioned, deterministic current-object selection within a static logical asset."""

import json
from datetime import datetime

POLICY_ID = "static-latest-first-seen-v1"


def select_static_revisions(rows):
    """Latest known content revision per source/asset/selection, within one release.

    first_seen_at orders our knowledge of immutable content, not a fabricated
    provider publication time. Ambiguous ties and mixed releases fail closed.
    """
    groups = {}
    for row in rows:
        if row["status"] != "available":
            continue
        selection = json.dumps(json.loads(row["selection_json"]), sort_keys=True, separators=(",", ":"))
        key = (row["source_id"], row["asset_id"], selection)
        seen = row["first_seen_at"]
        if not isinstance(seen, datetime) or seen.tzinfo is None:
            raise ValueError("static revision first_seen_at must be timezone-aware")
        groups.setdefault(key, []).append(row)
    selected = []
    for key in sorted(groups):
        candidates = groups[key]
        if len({row["source_version"] for row in candidates}) != 1:
            raise ValueError("static source release selection must be explicit")
        newest = max(row["first_seen_at"] for row in candidates)
        latest = [row for row in candidates if row["first_seen_at"] == newest]
        if len({(row["checksum"], row["size_bytes"] ) for row in latest}) != 1:
            raise ValueError("ambiguous static revision at identical first_seen_at")
        selected.append(min(latest, key=lambda row: row["object_id"]))
    return selected
