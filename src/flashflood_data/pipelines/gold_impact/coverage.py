"""Read and validate the sparse road coverage artifact shared by writers and Serving."""

import json
from datetime import UTC, datetime
from hashlib import sha256

KEY_COLUMNS = ("target_time", "road_edge_id", "direction", "vehicle_profile_id")
DIRECTIONS = {"forward", "reverse"}


def coverage_keys(values, targets):
    keys = set()
    for value in values:
        target, edge_id, direction, profile = value
        timestamp = datetime.fromisoformat(target) if isinstance(target, str) else target
        if not isinstance(timestamp, datetime) or timestamp.utcoffset() is None:
            raise ValueError("Gold Impact coverage timestamp requires a UTC offset")
        target = timestamp.astimezone(UTC).isoformat()
        if target not in targets or not edge_id or direction not in DIRECTIONS or not profile:
            raise ValueError("Gold Impact coverage key outside release scope")
        key = target, edge_id, direction, profile
        if key in keys:
            raise ValueError("Gold Impact coverage contains duplicate keys")
        keys.add(key)
    return keys


def coverage_key(release_id):
    return f"gold/risk-releases/{release_id}/coverage.json"


def verified_coverage(coverage, release_id, road_version, target_times, receipt):
    key = coverage_key(release_id)
    if f"s3://{coverage.bucket}/{key}" != receipt["coverage_ref"]:
        raise ValueError("Gold Impact coverage checksum or reference mismatch")
    blob = coverage.read_existing(key)
    if sha256(blob).hexdigest() != receipt["coverage_sha256"]:
        raise ValueError("Gold Impact coverage checksum or reference mismatch")
    document = json.loads(blob)
    if (
        document["schema_version"] != "impact-coverage-v1"
        or document["release_id"] != release_id
        or document["road_version"] != road_version
        or tuple(document["key_columns"]) != KEY_COLUMNS
    ):
        raise ValueError("Gold Impact coverage artifact differs from the release")
    keys = coverage_keys(document["covered_keys"], target_times)
    if len(keys) != receipt["coverage_summary"]["covered_directions"]:
        raise ValueError("Gold Impact coverage count differs from the release")
    return keys
