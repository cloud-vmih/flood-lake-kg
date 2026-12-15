"""Stable identifier for a basin version and the basin IDs in an assessment."""

import hashlib
import json


def assessment_scope_id(basin_version, basin_ids):
    payload = json.dumps(
        [basin_version, sorted(basin_ids)], sort_keys=True, separators=(",", ":"), allow_nan=False,
    )
    return "basins-" + hashlib.sha256(payload.encode()).hexdigest()[:24]
