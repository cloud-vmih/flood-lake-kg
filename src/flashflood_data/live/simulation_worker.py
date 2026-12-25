"""Play isolated scenarios through Kafka and compute provisional Live assessments."""

import json
import logging
import os
import time
from base64 import b64encode
from datetime import UTC, datetime
from zlib import compress

from flashflood_data.live.simulation import (
    HOUR,
    PREFIX,
    TTL,
    _read,
    digest,
    encode,
    get_frame,
    read_session,
    recompute_gold_frame,
    sim_key,
    touch_session,
)

TOPIC = "floodlake.simulation.rain.v1"
_LOG = logging.getLogger(__name__)


def frame_key(simulation_id, sequence):
    return sim_key(simulation_id, f"frame:{sequence}")


def _target(session, sequence):
    return datetime.fromisoformat(session["spec"]["start"]) + (sequence - 1) * HOUR


def frame_event(session, sequence):
    spec = session["spec"]
    target = _target(session, sequence).isoformat()
    if spec["source"] == "synthetic":
        rainfall = {basin: series[sequence - 1] for basin, series in spec["rainfall_mm"].items()}
    else:
        rainfall = session["observations"][target]
    return {
        "schema_version": 1, "simulation_id": session["simulation_id"], "mode": session["source"],
        "event_id": f"{session['simulation_id']}-{sequence}-v1", "input_revision": 1,
        "sequence": sequence, "target_time": target, "rainfall_mm": rainfall,
        "request_impact": sequence in spec["impact_steps"],
    }


def _check_event(session, event):
    sequence, revision = event["sequence"], event["input_revision"]
    if (event["schema_version"] != 1 or event["simulation_id"] != session["simulation_id"]
            or event["mode"] != session["source"] or type(sequence) is not int
            or not 1 <= sequence <= session["spec"]["hours"]
            or type(revision) is not int or revision < 1
            or not isinstance(event["event_id"], str) or not 1 <= len(event["event_id"]) <= 160
            or not isinstance(event["target_time"], str)
            or datetime.fromisoformat(event["target_time"]) != _target(session, sequence)):
        raise ValueError("invalid simulation frame")
    rain = event["rainfall_mm"]
    if not isinstance(rain, dict) or not rain.keys() <= set(session["basin_ids"]):
        raise ValueError("rainfall outside simulation scope")
    if any(type(mm) not in (float, int) or not 0 <= mm < float("inf") for mm in rain.values()):
        raise ValueError("invalid hourly rain")
    if (revision == 1 or session["source"] == "pdir_copy") and rain != frame_event(session, sequence)["rainfall_mm"]:
        raise ValueError("event does not match scenario")


def _calculate(session, inputs, sequence, received_at, emitted_at):
    """A missing event differs from an observed hour with no synthetic changes."""
    target = _target(session, sequence)
    source = session["source"]
    empty = dict.fromkeys(session["basin_ids"])
    baseline = dict.fromkeys(session["basin_ids"], 0.0) if source == "synthetic" else empty
    rain = {}
    for step in range(sequence - session["thresholds"]["warmup_hours"] + 1, sequence + 1):
        end = _target(session, step).isoformat()
        if step <= 0:
            rain[end] = baseline | session.get("observations", {}).get(end, {})
        elif step in inputs:
            rain[end] = baseline | inputs[step]["rainfall_mm"]
        else:
            rain[end] = empty

    frozen = {key: value for key, value in session.items() if key != "observations"}
    frozen.update(
        rainfall_mm=rain, target_time=target.isoformat(), sequence=sequence,
        frame_id=f"{session['simulation_id']}-{sequence}",
        source_inputs=[row for row in session.get("source_inputs", ()) if row["window_end"] in rain],
        weather_snapshot_id=session.get("weather_snapshot_id"),
    )
    basins = recompute_gold_frame(frozen)
    revision = digest({**frozen, "basins": basins})
    frame = {
        **{key: frozen[key] for key in ("simulation_id", "frame_id", "sequence", "run_mode", "label",
                                        "target_time", "graph_version", "basin_version", "scope_id", "source")},
        "upstream_status": "OK" if session["graph_version"] else "UNAVAILABLE",
        "revision": revision, "basins": basins, "status": "PROVISIONAL",
        "emitted_at": emitted_at, "received_at": received_at, "published_at": datetime.now(UTC).isoformat(),
    }
    frozen.update(frame)
    frozen["checksum"] = digest(frozen)
    return frame, b64encode(compress(encode(frozen).encode())).decode()


def process_frame(session, event, redis, *, now=None, emitted_at=None):
    """Commit input, deduplication, immutable revisions and cursor before Kafka ACK."""
    _check_event(session, event)
    sid, step = session["simulation_id"], event["sequence"]
    state_key = sim_key(sid, "state")
    seen = sim_key(sid, "seen")
    history = sim_key(sid, "inputs")
    received_at = datetime.now(UTC).isoformat()
    fingerprint = digest(event)

    def commit(pipe):
        state = _read(pipe, state_key)
        prior = pipe.hget(seen, event["event_id"])
        if prior and prior != fingerprint:
            raise ValueError("reused event ID with different content")
        inputs = {int(k): json.loads(v) for k, v in pipe.hgetall(history).items()}
        old = inputs.get(step)
        if old and event["input_revision"] == old["input_revision"] and old["rainfall_mm"] != event["rainfall_mm"]:
            raise ValueError("conflicting input revision")
        changed = not old or event["input_revision"] > old["input_revision"]
        if changed:
            inputs[step] = event
        updated = []
        if changed and (not old or old["rainfall_mm"] != event["rainfall_mm"]):
            for sequence in sorted(seq for seq in inputs if seq >= step):
                updated.append(_calculate(session, inputs, sequence, received_at, emitted_at))
            state["revision"] = updated[-1][0]["revision"]
        if step > state["sequence"]:
            state.update(sequence=step, step_pending=False,
                         next_at=(time.time() if now is None else now) + session["spec"]["seconds_per_hour"])
            if step == session["spec"]["hours"] and state["status"] != "stopped":
                state["status"] = "completed"
        pipe.multi()
        if not prior:
            pipe.hset(seen, event["event_id"], fingerprint)
            pipe.expire(seen, TTL)
        if changed:
            pipe.hset(history, str(step), encode(event))
            pipe.expire(history, TTL)
        for frame, frozen in updated:
            sequence = frame["sequence"]
            pipe.set(sim_key(sid, f"gold:{sequence}:{frame['revision']}"), frozen, nx=True, ex=TTL)
            pipe.set(frame_key(sid, sequence), encode(frame), ex=TTL)
        pipe.set(state_key, encode(state), ex=TTL)
        pipe.delete(sim_key(sid, f"sending:{step}"))
        return [frame["revision"] for frame, _ in updated]

    revisions = redis.transaction(commit, state_key, history, value_from_callable=True)
    if revisions:
        key = sim_key(sid, "committed")
        committed = datetime.now(UTC).isoformat()
        with redis.pipeline() as pipe:
            for revision in revisions:
                pipe.hsetnx(key, revision, committed)
            pipe.expire(key, TTL)
            pipe.execute()
    touch_session(redis, sid)
    return get_frame(redis, sid, step)


def pump_commands(redis, send, *, now=None):
    """The last command and saved cursor survive restarts and long pauses."""
    now = time.time() if now is None else now
    for stream in redis.scan_iter(match=PREFIX + "{sim-*}:commands", count=200):
        sid = stream.split("{", 1)[1].split("}", 1)[0]
        latest = redis.xrevrange(stream, count=1)
        if not latest or latest[0][1]["command"] not in ("start", "resume", "step"):
            continue
        try:
            state = _read(redis, sim_key(sid, "state"))
            if not state.get("step_pending") and state["status"] != "running":
                continue
            if state["next_at"] > now:
                continue
            sequence = state["sequence"] + 1
            if redis.set(sim_key(sid, f"sending:{sequence}"), "1", ex=15, nx=True):
                send(sid, frame_event(read_session(redis, sid), sequence))
        except KeyError:
            # The real TTL can expire between SCAN and reading the state.
            continue


def main():
    if os.getenv("LIVE_SIMULATION_ENABLED", "false").lower() != "true":
        return
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.structs import OffsetAndMetadata
    from redis import Redis

    from flashflood_data.live.worker_activity import WorkerActivity

    activity = WorkerActivity()
    logging.basicConfig(level=logging.INFO)
    bootstrap = os.getenv("LIVE_KAFKA_BOOTSTRAP", "kafka:29092")
    with (
        Redis.from_url(os.getenv("LIVE_REDIS_URL", "redis://redis:6379/0"),
                       decode_responses=True, socket_timeout=10) as redis,
        KafkaProducer(bootstrap_servers=bootstrap, acks="all", max_block_ms=15000) as producer,
        KafkaConsumer(TOPIC, bootstrap_servers=bootstrap, group_id="floodlake-simulation-v1",
                      auto_offset_reset="earliest", enable_auto_commit=False, max_poll_records=1) as consumer,
    ):
        def send(sid, event):
            producer.send(TOPIC, key=sid.encode(), value=encode(event).encode()).get(timeout=20)

        while True:
            pump_commands(redis, send)
            batches = consumer.poll(timeout_ms=250, max_records=1)
            activity.tick()
            for partition, batch in batches.items():
                for record in batch:
                    try:
                        sid = record.key.decode()
                        emitted_at = datetime.fromtimestamp(record.timestamp / 1000, UTC).isoformat()
                        process_frame(read_session(redis, sid), json.loads(record.value), redis,
                                      emitted_at=emitted_at)
                    except (AttributeError, TypeError, KeyError, ValueError) as error:
                        _LOG.warning("Rejected simulation event offset=%s error=%s",
                                     record.offset, type(error).__name__)
                    else:
                        activity.tick(processed=True)
                    consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "", -1)})


if __name__ == "__main__":
    main()
