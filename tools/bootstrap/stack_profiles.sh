#!/usr/bin/env bash
set -euo pipefail

compose=(docker compose --profile '*')
storage=(postgres minio polaris)
airflow=(airflow-api-server airflow-scheduler airflow-dag-processor)
spark=(spark-master spark-worker spark-submit-gateway)
dashboard=(dashboard-web dashboard-api dashboard-routing)
grid=(grid-weather-collector grid-weather-worker grid-weather-archive)
pilot=(tomorrow-collector tomorrow-relay tomorrow-stream live-api)
simulation=(simulation-dispatch simulation-worker simulation-api)

load_flags() {
    # Read Docker's effective flags, including shell overrides. Only booleans leave the parser.
    local flags
    flags=$("${compose[@]}" config --format json | python3 -c '
import json
import sys

services = json.load(sys.stdin)["services"]
simulation = services["simulation-api"]["environment"]
dashboard = services["dashboard-api"]["environment"]
grid = services["grid-weather-collector"]["environment"]

def enabled(environment, key, default="false"):
    return str(environment.get(key, default)).strip().lower() == "true"

print(
    int(enabled(simulation, "LIVE_SIMULATION_ENABLED")),
    int(enabled(simulation, "LIVE_SIMULATION_GOLD_ENABLED")),
    int(bool(str(simulation.get("LIVE_SIMULATION_OPERATOR_TOKEN") or "").strip())),
    int(enabled(dashboard, "DASHBOARD_TOMORROW_ENABLED", "true")),
    int(bool(str(grid.get("WEATHER_GRID_STREAM_SOURCES") or "").strip())),
)
')
    read -r simulation_enabled simulation_gold simulation_token tomorrow_enabled grid_configured <<< "$flags"
}

check_simulation() {
    if [[ $simulation_enabled != 1 ]]; then
        printf '%s\n' 'Set LIVE_SIMULATION_ENABLED=true to start the simulation group.' >&2
        return 2
    fi
    if [[ $simulation_token != 1 ]]; then
        printf '%s\n' 'Set LIVE_SIMULATION_OPERATOR_TOKEN to start the simulation group.' >&2
        return 2
    fi
}

up() {
    "${compose[@]}" up -d --wait "$@"
}

stop() {
    "${compose[@]}" stop "$@"
}

start_storage() {
    "${compose[@]}" build minio airflow-api-server polaris-bootstrap
    up "${storage[@]}"
    "${compose[@]}" run --no-deps --rm polaris-bootstrap
}

start_dashboard() {
    up neo4j redis "${dashboard[@]}"
    printf '%s\n' 'http://127.0.0.1:8097/'
}

status_event_publish() {
    "${compose[@]}" ps --all "${storage[@]}" trino "${airflow[@]}" "${spark[@]}"
    "${compose[@]}" exec -T airflow-api-server python -c '
import json
import urllib.request

with urllib.request.urlopen("http://127.0.0.1:8080/api/v2/monitor/health", timeout=4) as response:
    scheduler = json.load(response)["scheduler"]
print("Scheduler:", scheduler["status"], "heartbeat:", scheduler.get("latest_scheduler_heartbeat") or "none")
if scheduler["status"] != "healthy":
    print("Run make core-up to start the shared Scheduler when ready.")
'
}

start_event_publish() {
    "${compose[@]}" up -d --wait --no-recreate "${storage[@]}" trino
    "${compose[@]}" run --no-deps --rm polaris-bootstrap
    "${compose[@]}" up -d --wait --no-recreate "${spark[@]}" airflow-api-server airflow-dag-processor
    status_event_publish
}

start_live() {
    up kafka redis
    if [[ $grid_configured == 1 ]]; then
        up "${grid[@]}"
    else
        stop "${grid[@]}"
    fi
    if [[ $tomorrow_enabled == 1 ]]; then
        up "${pilot[@]}"
    else
        stop "${pilot[@]}"
    fi
}

start_simulation() {
    up kafka simulation-redis simulation-api simulation-worker
    if [[ $simulation_gold == 1 ]]; then
        up gold-impact-worker simulation-dispatch
    else
        stop simulation-dispatch
    fi
    printf '%s\n' 'http://127.0.0.1:8097/?mode=simulation'
}

stop_simulation() {
    stop "${simulation[@]}"
    stop simulation-redis
}

stop_core() {
    local active
    active=$("${compose[@]}" ps --status running --status restarting --status paused --services \
        trino "${dashboard[@]}" "${grid[@]}" "${pilot[@]}" "${spark[@]}" "${simulation[@]}" \
        gold-impact-worker spark-maintenance-gateway cloudbeaver)
    if [[ -n $active ]]; then
        printf '%s\n%s\n' 'Core still serves active services. Stop the groups first or use make stack-down.' "$active" >&2
        return 2
    fi
    stop "${airflow[@]}"
    stop "${storage[@]}"
}

case "${1:-}:${2:-}" in
    up:core)
        start_storage
        up "${airflow[@]}"
        ;;
    up:dashboard)
        start_storage
        start_dashboard
        ;;
    up:event-publish) start_event_publish ;;
    status:event-publish) status_event_publish ;;
    up:live)
        load_flags
        start_storage
        up "${airflow[@]}" "${spark[@]}"
        start_live
        ;;
    up:simulation)
        load_flags
        check_simulation
        start_storage
        start_dashboard
        if [[ $simulation_gold == 1 ]]; then
            up "${airflow[@]}"
        fi
        start_simulation
        ;;
    up:stack)
        load_flags
        if [[ $simulation_enabled == 1 ]]; then
            check_simulation
        fi
        start_storage
        up "${airflow[@]}" "${spark[@]}" spark-maintenance-gateway gold-impact-worker cloudbeaver
        start_dashboard
        start_live
        if [[ $simulation_enabled == 1 ]]; then
            start_simulation
        else
            stop_simulation
        fi
        ;;
    down:core) stop_core ;;
    down:dashboard) stop "${dashboard[@]}" ;;
    down:live) stop "${pilot[@]}" "${grid[@]}" ;;
    down:simulation) stop_simulation ;;
    down:stack) stop ;;
    *)
        printf '%s\n' 'Usage: stack_profiles.sh up|down core|dashboard|live|simulation|stack, or up|status event-publish' >&2
        exit 2
        ;;
esac
