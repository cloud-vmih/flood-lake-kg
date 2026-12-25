"""Read monitored Airflow runs and task instances through Airflow's public API."""

import asyncio
import os
import re
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from urllib.parse import quote, urlsplit

import httpx

DAGS = {
    "gsmap_standard_ingest": "weather",
    "gsmap_now_ingest": "weather",
    "era5_land_ingest": "weather",
    "ifs_ingest": "weather",
    "gfs_surface_ingest": "weather",
    "pdir_now_ingest": "weather",
    "tomorrow_forecast_archive": "weather",
    "silver_weather_incremental": "weather",
    "flood_news_collection": "events",
    "flood_event_mentions": "events",
    "silver_flood_events": "events",
    "historical_flood_to_bronze": "events",
    "gold_live_assessment": "assessment",
    "gold_basin_flood_assessment": "assessment",
    "gold_impact_and_publish": "assessment",
    "gold_forecast_rainfall_outlook": "assessment",
    "gold_flood_replay": "replay",
    "gold_flood_replay_discovery": "replay",
    "kg_graph_sync": "replay",
}
_READ_ERRORS = (httpx.HTTPError, KeyError, TypeError, ValueError)
_PAGE_SIZE = 100
_HEARTBEAT_GRACE = timedelta(seconds=30)
_SCHEDULING_GRACE = timedelta(minutes=2)
_ACTIVE_TASKS = ("running", "up_for_retry", "queued", "scheduled", "deferred", "up_for_reschedule")


def airflow_url():
    return os.getenv("DASHBOARD_AIRFLOW_URL") or os.getenv("FLOOD_REVIEW_AIRFLOW_URL")


def _timestamp(value):
    try:
        instant = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return instant if instant.utcoffset() is not None else None


def _recent(value, now, interval):
    instant = _timestamp(value)
    return instant is not None and -timedelta(seconds=5) <= now - instant <= interval


def _seconds(start, end):
    start = _timestamp(start)
    return max(0, int((end - start).total_seconds())) if start and end else None


async def _health(client, now):
    sources = (
        ("metadatabase", "airflow_api", None),
        ("scheduler", "airflow_scheduler", "latest_scheduler_heartbeat"),
        ("dag_processor", "airflow_dag_processor", "latest_dag_processor_heartbeat"),
    )
    default = "NOT_CONFIGURED" if client is None else "UNAVAILABLE"
    try:
        result = (await client.get("/api/v2/monitor/health")).raise_for_status().json() if client else {}
        if not isinstance(result, dict):
            raise TypeError("Invalid Airflow health response")
        default = "UNKNOWN" if client else default
    except _READ_ERRORS:
        result = {}

    checks = []
    for key, label, heartbeat_key in sources:
        entry = result.get(key) or {}
        if not isinstance(entry, dict):
            entry = {}
        status = {"healthy": "OK", "unhealthy": "DEGRADED"}.get(str(entry.get("status")), default)
        heartbeat = entry.get(heartbeat_key)
        if label == "airflow_scheduler" and status == "OK":
            if _timestamp(heartbeat) is None:
                status = "UNKNOWN"
            elif not _recent(heartbeat, now, _HEARTBEAT_GRACE):
                status = "DEGRADED"
        checks.append({"id": label, "status": status, "heartbeat_at": _timestamp(heartbeat)})
    return checks


def _client(url):
    return httpx.AsyncClient(base_url=url, timeout=4, trust_env=False)


async def airflow_health():
    url = airflow_url()
    if url:
        async with _client(url) as client:
            return await _health(client, datetime.now(UTC))
    return await _health(None, datetime.now(UTC))


async def _authenticate(client, password):
    response = await client.post(
        "/auth/token", json={"username": "dashboard_dataops_reader", "password": password}
    )
    token = response.raise_for_status().json()["access_token"]
    if not isinstance(token, str) or not token or not token.isascii() or any(c.isspace() for c in token):
        raise ValueError("Invalid Airflow access token")
    client.headers["Authorization"] = "Bearer " + token


def _collection(response, field):
    payload = response.raise_for_status().json()
    rows = payload[field]
    count = payload["total_entries"]
    if (
        not isinstance(rows, list) or len(rows) > _PAGE_SIZE
        or not isinstance(count, int) or count < len(rows)
        or not all(isinstance(row, dict) for row in rows)
    ):
        raise ValueError("Invalid Airflow collection response")
    return rows, count


def _web_url(path):
    base = os.getenv("DASHBOARD_AIRFLOW_WEB_URL", "")
    try:
        url = urlsplit(base)
        if url.scheme in {"http", "https"} and url.hostname and not (
            url.username or url.password or url.query or url.fragment
        ):
            return base.rstrip("/") + path
    except ValueError:
        return None
    return None


def _run_path(dag_id, run_id, *, api=False):
    dag_id, run_id = quote(dag_id, safe=""), quote(run_id, safe="")
    return (
        f"/api/v2/dags/{dag_id}/dagRuns/{run_id}" if api
        else f"/dags/{dag_id}/runs/{run_id}"
    )


def _task(task, path, now):
    raw_state = task.get("state") or "unknown"
    task_id = task["task_id"]
    map_index = int(task["map_index"])
    start = _timestamp(task.get("start_date"))
    end = _timestamp(task.get("end_date"))
    wait_since = task.get("queued_when") or task.get("scheduled_when")
    wait = _seconds(wait_since, start or now) if start or raw_state in {"queued", "scheduled"} else None
    if raw_state == "up_for_retry":
        wait = _seconds(task.get("end_date"), now)
    log_path = f"{path}/tasks/{quote(task_id, safe='')}"
    if map_index >= 0:
        log_path += f"/mapped/{map_index}"
    return {
        "task_id": task_id, "map_index": map_index, "state": raw_state,
        "try_number": task.get("try_number"), "max_tries": task.get("max_tries"),
        "queue": task.get("queue"), "pool": task.get("pool"), "wait_seconds": wait,
        "started_at": start, "finished_at": end, "log_url": _web_url(log_path),
    }


def _run(row, tasks, scheduler, now):
    raw_state, run_id, dag_id = row["state"], row["dag_run_id"], row["dag_id"]
    decision = row.get("last_scheduling_decision")
    start = _timestamp(row.get("start_date"))
    queued = row.get("queued_at")
    task_states = set(tasks)
    if raw_state not in {"queued", "running"}:
        status = raw_state
    elif scheduler["status"] == "DEGRADED":
        status = "stale"
    elif scheduler["status"] != "OK":
        status = "unverified"
    elif raw_state == "queued":
        status = "queued"
    elif not _recent(decision, now, _SCHEDULING_GRACE):
        status = "stale" if _timestamp(decision) else "unverified"
    elif "running" in task_states:
        status = "running"
    elif "up_for_retry" in task_states:
        status = "up_for_retry"
    elif task_states & {"queued", "scheduled"}:
        status = "queued"
    elif task_states & {"deferred", "up_for_reschedule"}:
        status = "deferred"
    else:
        status = "unverified"
    return {
        "dag_id": dag_id, "dag_run_id": run_id, "group": DAGS[dag_id], "state": raw_state,
        "status": status, "queued_at": _timestamp(queued), "started_at": start,
        "finished_at": _timestamp(row.get("end_date")), "run_after": _timestamp(row.get("run_after")),
        "last_scheduling_decision_at": _timestamp(decision),
        "wait_seconds": _seconds(queued, start or now) if start or raw_state == "queued" else None,
        "airflow_url": _web_url(_run_path(dag_id, run_id)),
    }


def _error_status(error):
    if isinstance(error, httpx.HTTPStatusError):
        if error.response.status_code in {401, 403}:
            return "ACCESS_DENIED"
        if error.response.status_code == 404:
            return "NO_DATA"
    return "UNAVAILABLE"


async def _task_states(client, active):
    running = [row for row in active if row["state"] == "running"]
    if not running:
        return {}, "OK"
    response = await client.post(
        "/api/v2/dags/~/dagRuns/~/taskInstances/list",
        json={
            "dag_ids": sorted({row["dag_id"] for row in running}),
            "dag_run_ids": sorted({row["dag_run_id"] for row in running}),
            "state": list(_ACTIVE_TASKS), "page_limit": _PAGE_SIZE,
        },
    )
    tasks, count = _collection(response, "task_instances")
    states = defaultdict(set)
    for task in tasks:
        states[task["dag_id"], task["dag_run_id"]].add(task["state"])
    return states, "DEGRADED" if count > len(tasks) else "OK"


async def _read_runs(client, dag_ids, now, hours, offset):
    common = {"dag_ids": dag_ids, "page_limit": _PAGE_SIZE, "page_offset": offset}

    async def batch(params):
        try:
            response = await client.post("/api/v2/dags/~/dagRuns/list", json={**common, **params})
            return (*_collection(response, "dag_runs"), "OK")
        except _READ_ERRORS as error:
            return [], 0, _error_status(error)

    return await asyncio.gather(
        batch({"states": ["running", "queued"], "order_by": "-run_after"}),
        batch({"states": ["failed"], "end_date_gte": (now - timedelta(hours=hours)).isoformat(),
               "order_by": "-end_date"}),
    )


async def airflow_runs(group, hours, offset):
    now = datetime.now(UTC)
    url = airflow_url()
    password = os.getenv("DASHBOARD_AIRFLOW_PASSWORD")
    report = {"checked_at": now, "runs": [], "has_more": False, "status": "NOT_CONFIGURED"}

    if not url:
        return {**report, "signals": await _health(None, now)}
    async with _client(url) as client:
        signals = await _health(client, now)
        report["signals"] = signals
        if not password:
            return report
        try:
            await _authenticate(client, password)
        except _READ_ERRORS as error:
            return {**report, "status": _error_status(error)}
        dag_ids = [dag_id for dag_id, group_id in DAGS.items() if group is None or group == group_id]
        (active, active_total, active_status), (failed, failed_total, failed_status) = (
            await _read_runs(client, dag_ids, now, hours, offset)
        )
        try:
            allowed = set(dag_ids)
            if any(row["dag_id"] not in allowed for row in active + failed):
                raise ValueError("Unexpected Airflow DAG")
            try:
                tasks, tasks_status = await _task_states(client, active)
            except _READ_ERRORS as error:
                tasks, tasks_status = {}, _error_status(error)
            scheduler = signals[1]
            items = [
                _run(row, tasks.get((row["dag_id"], row["dag_run_id"]), ()), scheduler, now)
                for row in active + failed
            ]
        except _READ_ERRORS:
            return {**report, "status": "UNAVAILABLE"}
        healthy = all(status == "OK" for status in (active_status, failed_status, tasks_status))
        return {
            **report, "status": ("DEGRADED" if active_status == "OK" or failed_status == "OK" else active_status)
            if not healthy else ("OK" if scheduler["status"] == "OK" else "DEGRADED"),
            "active_status": active_status, "failed_status": failed_status, "task_status": tasks_status,
            "runs": items, "has_more": max(active_total, failed_total) > offset + _PAGE_SIZE,
        }


async def airflow_run(dag_id, run_id, offset):
    if dag_id not in DAGS or run_id in {".", ".."} or not re.fullmatch(r"[A-Za-z0-9_.:+~=-]{1,250}", run_id):
        return {"status": "NO_DATA", "tasks": []}
    now = datetime.now(UTC)
    report = {"checked_at": now, "status": "NOT_CONFIGURED", "tasks": [], "has_more": False}
    url = airflow_url()
    password = os.getenv("DASHBOARD_AIRFLOW_PASSWORD")
    if not url or not password:
        return report
    async with _client(url) as client:
        signals = await _health(client, now)
        try:
            await _authenticate(client, password)
            path = _run_path(dag_id, run_id, api=True)
            run = (await client.get(path)).raise_for_status().json()
            if (run["dag_id"], run["dag_run_id"]) != (dag_id, run_id):
                raise ValueError("Unexpected Airflow DAG run")
        except _READ_ERRORS as error:
            return {**report, "status": _error_status(error), "signals": signals}
        task_status = "OK"
        try:
            response = await client.get(
                path + "/taskInstances", params={"limit": _PAGE_SIZE, "offset": offset}
            )
            rows, count = _collection(response, "task_instances")
            if any((row["dag_id"], row["dag_run_id"]) != (dag_id, run_id) for row in rows):
                raise ValueError("Unexpected Airflow task")
            tasks = [_task(row, _run_path(dag_id, run_id), now) for row in rows]
        except _READ_ERRORS as error:
            rows, count, tasks, task_status = [], 0, [], _error_status(error)
        return {
            **report, "signals": signals, "status": "OK" if task_status == "OK" else "DEGRADED",
            "run": _run(run, [task["state"] for task in tasks], signals[1], now),
            "tasks": tasks, "task_status": task_status, "has_more": count > offset + len(rows),
        }
