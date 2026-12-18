"""Stable identities shared by the Neo4j projection and serving queries."""

import json
from hashlib import sha256


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False)


def identifier(*parts):
    return sha256(canonical(parts).encode()).hexdigest()
