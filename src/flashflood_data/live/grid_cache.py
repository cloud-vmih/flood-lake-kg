"""Redis identities and atomic publication for gridded weather snapshots."""

import json
from datetime import UTC, datetime, timedelta

SOURCES = ("gsmap_now", "pdir_now", "gfs_surface")

_CHECK_REVISION = """
local function existing_revision_status(previous, candidate)
    if not previous then return nil end
    if previous == candidate then return 'REPLAY' end
    -- Event IDs identify immutable payloads. Equal availability does not order distinct revisions.
    if string.match(previous, '^(.+)/[^/]+$') == string.match(candidate, '^(.+)/[^/]+$') then
        return 'CONFLICT'
    end
    if previous > candidate then return 'REPLAY' end
end
"""

_PUBLISH = _CHECK_REVISION + """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local expiry = tonumber(ARGV[1])
if expiry <= now then return 'EXPIRED' end
local status = existing_revision_status(redis.call('GET', KEYS[2]), ARGV[2])
if status then return status end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', ARGV[1])
redis.call('SET', KEYS[2], ARGV[2], 'PXAT', expiry + 86400000)
local latest = redis.call('GET', KEYS[4])
if latest and latest >= ARGV[2] then return 'HISTORICAL' end
redis.call('SET', KEYS[3], ARGV[3], 'PXAT', ARGV[1])
redis.call('SET', KEYS[4], ARGV[2], 'PXAT', expiry + 86400000)
return 'LATEST'
"""

_PUBLISH_TRIAL = """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local expiry = tonumber(ARGV[1])
if expiry <= now then return 'EXPIRED' end
local target = redis.call('GET', KEYS[2])
if target and target > ARGV[2] then return 'HISTORICAL' end
local revision = redis.call('GET', KEYS[3])
if revision == ARGV[3] then return 'REPLAY' end
redis.call('SET', KEYS[1], ARGV[4], 'PXAT', expiry)
redis.call('SET', KEYS[2], ARGV[2], 'PXAT', expiry)
redis.call('SET', KEYS[3], ARGV[3], 'PXAT', expiry)
return 'PUBLISHED'
"""

_RETAIN_TRIAL_RAIN = _CHECK_REVISION + """
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
if tonumber(ARGV[1]) <= now then return 'EXPIRED' end
local status = existing_revision_status(redis.call('GET', KEYS[2]), ARGV[2])
if status then return status end
redis.call('SET', KEYS[1], ARGV[3], 'PXAT', ARGV[1])
redis.call('SET', KEYS[2], ARGV[2], 'PXAT', ARGV[1])
return 'RETAINED'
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


def trial_key(scope):
    return f"floodlake:live-threshold:v1:{scope}:latest"


def hour_id(value):
    return value.astimezone(UTC).isoformat(timespec="microseconds")


def trial_rain_keys(scope, end):
    return f"floodlake:live-threshold:v1:{scope}:pdir:{hour_id(end)}"


def retain_trial_rain(redis, document, window, expires_at):
    """Retain exact hourly revisions independently of the Live weather display TTL."""
    end = datetime.fromisoformat(window["window_end"])
    key = trial_rain_keys(document["scope_id"], end)
    rank = "/".join((hour_id(datetime.fromisoformat(document["available_at"])), document["event_id"]))
    payload = {**document, "windows": [window]}
    return redis.eval(
        _RETAIN_TRIAL_RAIN, 2, key, f"{key}:rank",
        str(int(expires_at.timestamp() * 1000)), rank,
        json.dumps(payload, separators=(",", ":"), allow_nan=False),
    )


def publish_trial(redis, document, target, expires_at):
    key = trial_key(document["scope_id"])
    return redis.eval(
        _PUBLISH_TRIAL, 3, key, f"{key}:target", f"{key}:revision",
        str(int(expires_at.timestamp() * 1000)), hour_id(target), document["revision"],
        json.dumps(document, separators=(",", ":"), allow_nan=False),
    )
