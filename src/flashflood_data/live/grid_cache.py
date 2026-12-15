"""Redis identities and atomic publication for gridded weather snapshots."""

import json
from datetime import UTC, datetime, timedelta

SOURCES = ("gsmap_now", "pdir_now", "gfs_surface")

_PUBLISH = """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local expiry = tonumber(ARGV[1])
if expiry <= now then return 'EXPIRED' end
local rank = redis.call('GET', KEYS[2])
if rank and rank >= ARGV[2] then return 'REPLAY' end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', ARGV[1])
redis.call('SET', KEYS[2], ARGV[2], 'PXAT', expiry + 86400000)
local latest = redis.call('GET', KEYS[4])
if latest and latest >= ARGV[2] then return 'HISTORICAL' end
redis.call('SET', KEYS[3], ARGV[3], 'PXAT', ARGV[1])
redis.call('SET', KEYS[4], ARGV[2], 'PXAT', expiry + 86400000)
return 'LATEST'
"""


def latest_key(scope, source):
    if source not in SOURCES:
        raise ValueError("unknown grid weather source")
    return f"floodlake:grid-weather:v1:{scope}:{source}:latest"


def publish_grid(redis, document):
    """Order both the newest snapshot and revisions for each exact slot or cycle."""
    key = latest_key(document["scope_id"], document["source"])
    cycle = document["model_run_time"]
    end = max(datetime.fromisoformat(row["window_end"]) for row in document["windows"])
    expiry = end if cycle else end + timedelta(hours=3)
    target = datetime.fromisoformat(cycle) if cycle else end
    seen = datetime.fromisoformat(document["available_at"])
    target_id = target.astimezone(UTC).isoformat(timespec="microseconds")
    rank = "/".join((target_id, seen.astimezone(UTC).isoformat(timespec="microseconds"),
                     document["event_id"]))
    slot = f"{key}:slot:{target_id}"
    payload = {**document, "expires_at": expiry.isoformat()}
    return redis.eval(
        _PUBLISH, 4, slot, f"{slot}:rank", key, f"{key}:rank",
        str(int(expiry.timestamp() * 1000)), rank,
        json.dumps(payload, separators=(",", ":"), allow_nan=False),
    )
