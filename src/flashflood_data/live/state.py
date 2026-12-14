"""Versioned Redis cache contract for the latest valid point forecast."""

import hashlib
import json
from collections.abc import Callable
from datetime import datetime, timedelta, timezone

UTC = timezone.utc  # noqa: UP017 - the Spark image uses Python 3.10.
PROVISIONAL_TOPIC = "provisional.updated"
CACHE_SCRIPT = """
local clock = redis.call('TIME')
local now_ms = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local expires_ms = tonumber(ARGV[1])
if expires_ms <= now_ms then
    return 'EXPIRED'
end
local previous = redis.call('GET', KEYS[3])
if previous and previous >= ARGV[2] then
    return 'UNCHANGED'
end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', ARGV[1], 'NX')
redis.call('SET', KEYS[2], ARGV[4], 'PXAT', ARGV[1])
redis.call('SET', KEYS[3], ARGV[2], 'PX', ARGV[5])
redis.call('SET', KEYS[4], KEYS[1], 'PXAT', ARGV[1])
redis.call('SET', KEYS[5], ARGV[4], 'PXAT', expires_ms + 3600000)
return 'CACHED'
"""


def cache_group(scope_id: str, product: str, location_id: str) -> str:
    parts = json.dumps([scope_id, product, location_id], separators=(",", ":"))
    return f"floodlake:forecast:{{{hashlib.sha256(parts.encode()).hexdigest()}}}"


def provisional_lookup_key(provisional_id: str) -> str:
    return f"floodlake:provisional:{provisional_id}"


def cache_forecast(
    result: dict, *, run_script: Callable[[str, list[str], list[str]], str],
    now: datetime, max_age_seconds: int,
) -> str:
    """Cache by revision and atomically publish a pointer without extending replay TTL."""
    if max_age_seconds <= 0 or now.utcoffset() is None:
        raise ValueError("cache max age and a timezone-aware clock are required")
    receipt = result["receipt"]
    issued_at = receipt.get("issued_at")
    retrieved = datetime.fromisoformat(receipt["retrieved_at"])
    order_time = datetime.fromisoformat(issued_at) if issued_at else retrieved
    window_end = datetime.fromisoformat(receipt["window_end"])
    age = timedelta(seconds=max_age_seconds)
    expires_at = min(window_end, retrieved + age)
    if expires_at <= now:
        return "EXPIRED"
    if not any(row["quality_status"] == "PASS" and
               datetime.fromisoformat(row["valid_end"]) > now for row in result["forecast"]):
        return "NO_DATA"

    group = cache_group(receipt["scope_id"], receipt["product"], receipt["location_id"])
    revision = receipt["forecast_revision_id"]
    provisional_id = hashlib.sha256(f"{group}:{revision}".encode()).hexdigest()
    rank = order_time.astimezone(UTC).isoformat(timespec="microseconds") + "/" + revision
    document = {
        "provisional_id": provisional_id,
        "forecast_revision_id": revision,
        "event_id": receipt["event_id"],
        "scope_id": receipt["scope_id"],
        "source_id": receipt["source_id"],
        "product": receipt["product"],
        "location_id": receipt["location_id"],
        "object_id": receipt["object_id"],
        "issued_at": issued_at,
        "retrieved_at": receipt["retrieved_at"],
        "window_start": receipt["window_start"],
        "window_end": receipt["window_end"],
        "generated_at": now.astimezone(UTC).isoformat(),
        "expires_at": expires_at.astimezone(UTC).isoformat(),
        "forecast": result["forecast"],
    }
    pointer = {"provisional_id": provisional_id, "forecast_revision_id": revision,
               "expires_at": document["expires_at"]}
    revision_key = f"{group}:revision:{provisional_id}"
    return run_script(
        CACHE_SCRIPT,
        [revision_key, f"{group}:latest", f"{group}:rank",
         provisional_lookup_key(provisional_id), f"{group}:last"],
        [str(int(expires_at.timestamp() * 1000)), rank,
         json.dumps(document, allow_nan=False, separators=(",", ":")),
         json.dumps(pointer, separators=(",", ":")), str(max_age_seconds * 1000)],
    )


def current_notification(result: dict, *, get_value: Callable[[str], str | None],
                         now: datetime) -> dict | None:
    receipt = result["receipt"]
    group = cache_group(receipt["scope_id"], receipt["product"], receipt["location_id"])
    pointer = get_value(f"{group}:latest")
    if not pointer:
        return None
    provisional_id = json.loads(pointer)["provisional_id"]
    cached = get_value(f"{group}:revision:{provisional_id}")
    if not cached:
        return None
    document = json.loads(cached)
    if document["event_id"] != receipt["event_id"] or (
        datetime.fromisoformat(document["expires_at"]) <= now
    ):
        return None
    return {**{name: document[name] for name in (
        "event_id", "scope_id", "source_id", "product", "location_id",
        "provisional_id", "forecast_revision_id", "window_start", "window_end",
        "generated_at", "expires_at",
    )}, "event_type": PROVISIONAL_TOPIC}
