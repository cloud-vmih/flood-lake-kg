"""Dispatch selected immutable simulation frames, independently of the Kafka clock."""

import hashlib
import json
import logging
import os
import time

import httpx

from flashflood_data.live.simulation import PREFIX, TTL, encode, sim_key, touch_session

_LOG = logging.getLogger(__name__)


def enabled():
    return os.getenv("LIVE_SIMULATION_ENABLED", "").lower() == "true"


def gold_enabled():
    return enabled() and os.getenv("LIVE_SIMULATION_GOLD_ENABLED", "").lower() == "true"


def queue_impact(db, sid, seq, request_id=None):
    """An explicit new request may retry a failed attempt, never duplicate a running one."""
    key = sim_key(sid, "impacts")
    frame_key = sim_key(sid, f"frame:{seq}")
    marker = sim_key(sid, f"impact-request:{request_id}")

    def enqueue(pipe):
        raw = pipe.get(frame_key)
        if raw is None:
            raise KeyError(seq)
        revision = json.loads(raw)["revision"]
        current = json.loads(pipe.hget(key, str(seq)) or "{}")
        prior = pipe.get(marker) if request_id else None
        if prior and prior != str(seq):
            raise ValueError("Request ID already used")
        retry = request_id and not prior and current.get("status") == "failed"
        pipe.multi()
        if prior:
            return
        if request_id:
            pipe.set(marker, str(seq), ex=TTL)
        if current.get("revision") != revision or retry:
            entry = {"revision": revision, "status": "queued",
                     "attempt": current.get("attempt", 0) + 1 if retry else 1}
            pipe.hset(key, str(seq), encode(entry))
            pipe.expire(key, TTL)

    db.transaction(enqueue, key, marker, frame_key)


def _run(airflow, dag, conf, attempt):
    prefix = f"dags/{dag}/dagRuns"
    run_id = "simulation__" + hashlib.sha256(encode([conf, attempt]).encode()).hexdigest()
    path = f"{prefix}/{run_id}"
    response = airflow.request("GET", path)
    if response.status_code == 404:
        response = airflow.request("POST", prefix, json={
            "dag_run_id": run_id, "logical_date": None, "conf": conf,
        })
        if response.status_code == 409:
            response = airflow.request("GET", path)
    return response.raise_for_status().json()["state"]


def _advance(db, airflow, sid, seq, item):
    revision = item["revision"]
    conf = {"run_mode": "simulation", "simulation_id": sid, "sequence": seq, "revision": revision}
    assessment = db.get(sim_key(sid, f"assessment:{seq}:{revision}"))
    if item["status"] == "computing" and not assessment:
        raise ValueError("Assessment receipt expired")
    if not assessment or item["status"] == "assessing":
        state = _run(airflow, "gold_live_assessment", conf, item["attempt"])
        if state == "failed":
            raise ValueError("Assessment failed")
        if state != "success":
            return {**item, "status": "assessing"}
        if not assessment:
            assessment = db.get(sim_key(sid, f"assessment:{seq}:{revision}"))
            if not assessment:
                raise ValueError("Assessment receipt missing")
    receipt = json.loads(assessment)
    conf.update({k: receipt[k] for k in ("assessment_set_id", "graph_version", "target_time", "as_of_time")})
    state = _run(airflow, "gold_impact_and_publish", conf, item["attempt"])
    if state == "failed":
        raise ValueError("Impact failed")
    if state != "success":
        return {**item, "status": "computing"}
    release = db.get(sim_key(sid, f"release:{seq}:{revision}"))
    if not release:
        raise ValueError("Release receipt missing")
    return {**item, "status": "published", "release_id": json.loads(release)["release_id"]}


def dispatch_once(db, airflow):
    """Resume in-flight runs before new selections. Airflow run IDs survive restarts."""
    pending = []
    for name in db.scan_iter(match=PREFIX + "{sim-*}:session", count=100):
        raw = db.get(name)
        if not raw:
            continue
        session = json.loads(raw)
        sid = session["simulation_id"]
        state = json.loads(db.get(sim_key(sid, "state")) or "{}")
        key = sim_key(sid, "impacts")
        stopped = state.get("status") in {"stopped", "failed"}
        if not stopped:
            for seq in set(session["spec"]["impact_steps"]) | set(map(int, db.hkeys(key))):
                if seq <= state.get("sequence", 0):
                    try:
                        queue_impact(db, sid, seq)
                    except KeyError:
                        continue
        for number, data in db.hgetall(key).items():
            item = json.loads(data)
            if not session.get("graph_version") and item["status"] == "queued":
                db.hset(key, number, encode({**item, "status": "failed", "error": "GRAPH_UNAVAILABLE"}))
                continue
            if stopped and item["status"] == "queued":
                db.hset(key, number, encode({**item, "status": "cancelled"}))
                continue
            if item["status"] in ("assessing", "computing", "queued"):
                if 0 <= db.ttl(name) < 3600:
                    touch_session(db, sid)
                pending.append((item["status"] == "queued", session.get("as_of_time", ""), int(number), sid, data))
    if not pending:
        return
    _, _, seq, sid, data = min(pending)
    key = sim_key(sid, "impacts")
    item = json.loads(data)
    try:
        result = _advance(db, airflow, sid, seq, item)
    except (KeyError, ValueError) as exc:
        result = {**item, "status": "failed", "error": str(exc)}
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code >= 500 or exc.response.status_code == 429:
            raise
        result = {**item, "status": "failed", "error": f"Airflow HTTP {exc.response.status_code}"}

    def update(pipe):
        previous = pipe.hget(key, str(seq))
        pipe.multi()
        if previous == data and result != item:
            pipe.hset(key, str(seq), encode(result))
            pipe.expire(key, TTL)

    db.transaction(update, key)


def main():
    if not gold_enabled():
        return
    from threading import Thread

    from redis import Redis, RedisError

    from flashflood_data.live.grid_services import AirflowArchive
    from flashflood_data.live.simulation_preview import preview_loop
    from flashflood_data.live.worker_activity import WorkerActivity

    activity = WorkerActivity()
    logging.basicConfig(level=logging.INFO)
    db = Redis.from_url(os.environ["LIVE_REDIS_URL"], decode_responses=True)
    Thread(target=preview_loop, args=(db,), name="simulation-preview", daemon=True).start()
    with httpx.Client(base_url=os.environ["LIVE_AIRFLOW_URL"], timeout=10) as client:
        airflow = AirflowArchive(client, os.environ["LIVE_AIRFLOW_USER"], os.environ["LIVE_AIRFLOW_PASSWORD"])
        while True:
            try:
                with db.lock(PREFIX + "dispatcher", timeout=180, blocking_timeout=2):
                    dispatch_once(db, airflow)
            except (RedisError, httpx.HTTPError):
                _LOG.exception("Could not poll simulation runs, retrying")
            else:
                activity.tick()
            time.sleep(5)


if __name__ == "__main__":
    main()
