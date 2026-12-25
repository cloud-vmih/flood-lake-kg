"""Collect selected local Compose state without emitting configuration or raw logs."""

import json
import re
import subprocess
from collections import Counter
from pathlib import Path
from tempfile import NamedTemporaryFile

_COMPOSE = ("docker", "compose", "--profile", "*")
_RUNNING = {"running", "restarting", "paused"}
_CORE = {"postgres", "minio", "polaris", "airflow-api-server", "airflow-scheduler", "airflow-dag-processor"}
_DASHBOARD = {"trino", "dashboard-api", "dashboard-routing", "dashboard-web"}
_PILOT = {"live-api", "tomorrow-collector", "tomorrow-relay", "tomorrow-stream"}
_GRID = {"grid-weather-collector", "grid-weather-worker", "grid-weather-archive"}
_SIMULATION = {"simulation-api", "simulation-redis", "simulation-worker"}
_ACTIVITY_AGE = {
    "grid-weather-worker": 300, "grid-weather-archive": 2850,
    "simulation-worker": 90, "simulation-dispatch": 240,
}
_CONFLICT = re.compile(
    r"iceberg_write outcome=(conflict|exhausted|reconciled|unknown) table=(\w+\.\w+)\b"
)


def component(status, reason_code, **context):
    return {"status": status, "reason_code": reason_code, **context}


def _docker(*args, timeout=12, return_output_on_failure=False):
    result = subprocess.run(
        args, capture_output=True, text=True, timeout=timeout, check=False,
    )
    if result.returncode and not return_output_on_failure:
        raise RuntimeError("docker_command_failed")
    return result.stdout


def _compose(*args, **kwargs):
    return _docker(*_COMPOSE, *args, **kwargs)


def _json_rows(raw):
    if not raw.strip():
        return []
    if raw.lstrip().startswith("["):
        return json.loads(raw)
    return [json.loads(row) for row in raw.splitlines() if row.strip()]


def operations_state(containers, *, simulation, simulation_gold, grid, tomorrow):
    enabled = {
        **dict.fromkeys(_CORE | _DASHBOARD, True),
        **dict.fromkeys(_PILOT, tomorrow),
        **dict.fromkeys(_GRID, grid),
        **dict.fromkeys(_SIMULATION, simulation),
        "simulation-dispatch": simulation and simulation_gold,
    }
    by_service = {row["Service"]: row for row in containers}
    states = {}
    for name in sorted(by_service.keys() | enabled.keys()):
        row = by_service.get(name, {})
        state, health = row.get("State", "missing"), row.get("Health")
        if not enabled.get(name, True):
            if state in _RUNNING:
                states[name] = component("DEGRADED", "running_while_disabled")
            else:
                states[name] = component("DISABLED", "feature_disabled")
        elif name.endswith(("-init", "-bootstrap")):
            if state == "exited" and row.get("ExitCode") == 0:
                states[name] = component("OK", "one_shot_completed")
            else:
                states[name] = component("UNKNOWN", f"one_shot_{state}")
        elif state != "running":
            states[name] = component("DOWN", f"container_{state}")
        elif health in {"unhealthy", "starting"}:
            states[name] = component("DEGRADED", f"container_{health}")
        else:
            states[name] = component("OK", "container_running")
    return states


def compose_report():
    services = json.loads(_compose("config", "--format", "json"))["services"]
    sim = services["simulation-api"]["environment"]
    dashboard = services["dashboard-api"]["environment"]
    airflow = services["airflow-scheduler"]["environment"]
    grid = services["grid-weather-collector"]["environment"]
    sources = tuple(filter(None, str(grid.get("WEATHER_GRID_STREAM_SOURCES") or "").split(",")))
    flags = {
        "simulation": str(sim.get("LIVE_SIMULATION_ENABLED", "false")).lower() == "true",
        "simulation_gold": str(sim.get("LIVE_SIMULATION_GOLD_ENABLED", "false")).lower() == "true",
        "tomorrow": str(dashboard.get("DASHBOARD_TOMORROW_ENABLED", "true")).lower() == "true",
        "grid": bool(sources),
    }
    rows = _json_rows(_compose("ps", "-a", "--format", "json"))
    states = operations_state(rows, **flags)
    if rows:
        try:
            restart_counts = _docker(
                "docker", "inspect", "--format", "{{.RestartCount}}", *(row["ID"] for row in rows),
            ).splitlines()
            for row, count in zip(rows, restart_counts, strict=True):
                states[row["Service"]]["restart_count"] = int(count)
        except (KeyError, TypeError, ValueError, OSError, RuntimeError, subprocess.SubprocessError):
            # Container state still has value if labels changed between ps and inspect.
            states["docker_restart_counts"] = component("UNKNOWN", "restart_counts_unavailable")
    for row in rows:
        name = row["Service"]
        if row["State"] == "running" and name in _ACTIVITY_AGE:
            try:
                payload = json.loads(_compose(
                    "exec", "-T", name, "python", "-m", "flashflood_data.live.worker_activity",
                    "--max-age", str(_ACTIVITY_AGE[name]), return_output_on_failure=True,
                ))
                states[name]["activity"] = payload
            except (ValueError, OSError, RuntimeError, subprocess.SubprocessError):
                states[name]["activity"] = component("UNKNOWN", "heartbeat_unavailable")
    return states, sources, str(airflow.get("LIVE_PDIR_GOLD_ENABLED", "false")).lower() == "true"


def airflow_import_status():
    raw = _compose("exec", "-T", "airflow-dag-processor", "airflow", "dags", "list-import-errors",
                   "--output", "json", timeout=20)
    count = len(_json_rows(raw))
    return component("DEGRADED" if count else "OK", "dag_import_errors" if count else "dag_imports_ok", count=count)


def graph_readiness():
    total = int(_compose("exec", "-T", "dashboard-api", "python", "-c", """
import os
from neo4j import GraphDatabase, Query

with GraphDatabase.driver(
    os.environ["DASHBOARD_NEO4J_URI"], auth=("neo4j", os.environ["NEO4J_PASSWORD"]),
    connection_timeout=3, max_transaction_retry_time=0,
) as graph, graph.session(database="neo4j") as session:
    result = session.run(Query(
        "MATCH (g:KG_GRAPH_VERSION {scope_id: $scope, status: 'READY'}) RETURN count(g) AS versions",
        timeout=4,
    ), scope=os.environ["DASHBOARD_PUBLIC_SCOPE"]).single()
    print(result["versions"])
"""))
    return component(
        "OK" if total else "NO_DATA", "scope_graph_ready" if total else "scope_graph_missing",
        ready_versions=total,
    )


def write_conflict_status(running_services):
    if not running_services:
        return component("UNKNOWN", "no_running_writers")
    raw = _compose("logs", "--no-color", "--since", "15m", "--tail", "1000", *running_services)
    counts = Counter((outcome, table) for outcome, table in _CONFLICT.findall(raw))
    failures = any(outcome in {"exhausted", "unknown"} for outcome, _ in counts)
    return component(
        "DEGRADED" if failures else "OK",
        "write_recovery_needed" if failures else "write_log_sample",
        sample_minutes=15,
        events=[{"outcome": outcome, "table": table, "count": count}
                for (outcome, table), count in sorted(counts.items())],
    )


def sustained_failures(states, previous):
    return [
        {"component": name, "status": current["status"], "reason_code": current["reason_code"]}
        for name, current in sorted(states.items())
        if current["status"] in {"DOWN", "DEGRADED"}
        and all(current[field] == previous.get(name, {}).get(field) for field in ("status", "reason_code"))
    ]


def record_history(report, path):
    reports = json.loads(path.read_text(encoding="utf-8")) if path.is_file() else []
    previous = reports[-1]["components"] if reports else {}
    history = [*reports[-19:], {"checked_at": report["checked_at"], "components": report["components"]}]
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", dir=path.parent, delete=False, encoding="utf-8") as pending:
        json.dump(history, pending)
    Path(pending.name).replace(path)
    return sustained_failures(report["components"], previous)
