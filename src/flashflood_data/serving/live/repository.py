"""Read the provisional forecast and its freshness evidence from Redis."""

import json
from datetime import UTC, datetime

from flashflood_data.live.state import cache_group, provisional_lookup_key

PRODUCT = "precipitation_1min"
SOURCE_ID = "tomorrow_io"


async def read_forecast(redis, *, scope_id: str, location_id: str | None,
                        provisional_id: str | None = None) -> dict:
    group = cache_group(scope_id, PRODUCT, location_id) if location_id is not None else None
    revision_key = None
    if provisional_id is not None:
        if group is None:
            revision_key = await redis.get(provisional_lookup_key(provisional_id))
        else:
            revision_key = f"{group}:revision:{provisional_id}"
    elif group is not None:
        pointer = await redis.get(f"{group}:latest")
        if pointer:
            provisional_id = json.loads(pointer)["provisional_id"]
            revision_key = f"{group}:revision:{provisional_id}"

    cached = await redis.get(revision_key) if revision_key else None
    snapshot = json.loads(cached) if cached else None
    if snapshot and (
        snapshot["scope_id"] == scope_id
        and snapshot["product"] == PRODUCT
        and snapshot["source_id"] == SOURCE_ID
        and snapshot["provisional_id"] == provisional_id
        and location_id in (None, snapshot["location_id"])
    ):
        if datetime.fromisoformat(snapshot["expires_at"]) > datetime.now(UTC):
            return {"status": "PROVISIONAL", "forecast": snapshot}
        return {"status": "STALE", "forecast": None}

    evidence = await redis.get(f"{group}:last") if group is not None else None
    if evidence and provisional_id in (None, json.loads(evidence)["provisional_id"]):
        return {"status": "STALE", "forecast": None}
    return {"status": "NO_DATA", "forecast": None}
