"""Read-only KG exposure for a selected simulation hour, separate from release receipts."""

import json
import logging
import time
from datetime import datetime

from flashflood_data.live.simulation import PREFIX, TTL, encode, gold_frame, sim_key

_LOG = logging.getLogger(__name__)
_IDENTITY = ("simulation_id", "sequence", "revision", "graph_version", "target_time")
_PENDING = {"queued", "assessing", "computing"}
_FIELDS = (
    "impact_status",
    "population_estimate",
    "population_coverage_ratio",
    "facility_count",
    "crossing_count",
    "road_length_m",
    "coverage_summary",
    "reason_codes",
)


def _pending(item, frame):
    return item.get("status") in _PENDING and item.get("revision") == frame["revision"]


def visible_preview(db, frame):
    if not all(frame.get(k) for k in _IDENTITY):
        return None
    sid, seq = frame["simulation_id"], str(frame["sequence"])
    raw = db.hget(sim_key(sid, "previews"), seq)
    if not raw:
        return None
    preview = json.loads(raw)
    item = json.loads(db.hget(sim_key(sid, "impacts"), seq) or "{}")
    if (
        preview.get("status") == "PROVISIONAL"
        and _pending(item, frame)
        and all(preview.get(k) == frame[k] for k in _IDENTITY)
    ):
        return preview
    return None


def preview_inputs(runtime, frame):
    from flashflood_data.pipelines.gold_basin_flood_assessment.simulation import plan_simulation

    plan, rows = plan_simulation(frame)
    version = frame["basin_version"]
    as_of = datetime.fromisoformat(frame["as_of_time"])
    inputs = runtime.inputs
    selected = next(inputs._graphs(as_of, frame["graph_version"]), None)
    if not selected:
        raise ValueError("No audited graph at the simulation cutoff")
    graph, pins = selected
    if (
        graph["graph_version"] != frame["graph_version"]
        or graph["scope_id"] != frame["scope_id"]
        or graph["basin_version"] != version
        or inputs._graph_basins(graph, pins) != set(plan["basin_ids"])
    ):
        raise ValueError("Preview graph differs from the simulation scope")
    return graph, pins, rows


def calculate_preview(runtime, frame):
    graph, pins, rows = preview_inputs(runtime, frame)
    return basin_preview_summary(runtime, frame, graph, pins, rows)


def basin_preview_summary(runtime, frame, graph, pins, rows):
    from flashflood_data.pipelines.gold_impact.runtime import POPULATION

    version = frame["basin_version"]
    as_of = datetime.fromisoformat(frame["as_of_time"])
    snapshot, population_version, signature = runtime.inputs._population(as_of, version)
    if snapshot is not None:
        pins = {**pins, POPULATION: snapshot}
    document = {
        "pins": pins,
        "river_version": graph["river_version"],
        "population_version": population_version,
        "population_build_signature": signature,
    }
    context = runtime.exposure_context(graph, document, pins, version, graph["road_version"])
    results = runtime.basin_impacts(
        context, runtime.config, graph["graph_version"], version, rows, pins
    )
    if {row["basin_id"] for row in results} != set(frame["basins"]):
        raise ValueError("Incomplete basin impact preview")
    return {row["basin_id"]: {key: row[key] for key in _FIELDS} for row in results}


def _publish(db, frame, basins):
    sid, seq = frame["simulation_id"], str(frame["sequence"])
    impacts, previews, version, current, state, session = (
        sim_key(sid, k)
        for k in ("impacts", "previews", "preview-version", f"frame:{seq}", "state", "session")
    )
    payload = encode(
        {**{key: frame[key] for key in _IDENTITY}, "status": "PROVISIONAL", "basins": basins}
    )

    def write(pipe):
        latest = json.loads(pipe.get(current) or "{}")
        item = json.loads(pipe.hget(impacts, seq) or "{}")
        status = json.loads(pipe.get(state) or "{}").get("status")
        if (
            not pipe.exists(session)
            or status in (None, "stopped", "failed")
            or not _pending(item, frame)
            or any(latest.get(k) != frame[k] for k in _IDENTITY)
        ):
            return False
        pipe.multi()
        pipe.hset(previews, seq, payload)
        pipe.expire(previews, TTL)
        pipe.incr(version)
        pipe.expire(version, TTL)
        return True

    return db.transaction(write, impacts, current, state, session, value_from_callable=True)


def preview_once(db, calculate):
    for key in db.scan_iter(match=PREFIX + "{sim-*}:impacts", count=100):
        sid = key.split("{", 1)[1].split("}", 1)[0]
        items = db.hgetall(key)
        for seq in sorted(items, key=int):
            item = json.loads(items[seq])
            if item["status"] not in _PENDING:
                continue
            current = json.loads(db.get(sim_key(sid, f"frame:{seq}")) or "{}")
            if (
                not current.get("graph_version")
                or not _pending(item, current)
                or visible_preview(db, current)
            ):
                continue
            if json.loads(db.get(sim_key(sid, "state")) or "{}").get("status") in (
                None,
                "failed",
                "stopped",
            ):
                continue
            cooldown = sim_key(sid, f"preview-retry:{seq}:{item['revision']}")
            if db.exists(cooldown):
                continue
            start = time.monotonic()
            try:
                frame = gold_frame(db, sid, int(seq), item["revision"])
                if _publish(db, frame, calculate(frame)):
                    _LOG.info(
                        "Preview ready session=%s step=%s seconds=%.2f",
                        sid,
                        seq,
                        time.monotonic() - start,
                    )
                    return True
            except Exception:  # noqa: BLE001 - isolate failures per revision across KG and Iceberg drivers
                db.set(cooldown, "1", ex=30)
                _LOG.exception("Preview unavailable session=%s step=%s", sid, seq)
    return False


def _calculate(frame):
    from flashflood_data.pipelines.gold_impact.runtime import impact_runtime

    with impact_runtime() as runtime:
        return calculate_preview(runtime, frame)


def preview_loop(db):
    """A slow KG read must never delay the Airflow dispatcher."""
    while True:
        try:
            with db.lock(PREFIX + "preview-worker", timeout=180, blocking_timeout=1):
                if preview_once(db, _calculate):
                    continue
        except Exception:  # noqa: BLE001 - keep this best-effort background thread alive
            _LOG.exception("Could not poll simulation previews")
        time.sleep(2)
