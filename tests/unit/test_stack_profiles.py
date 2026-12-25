import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).parents[2]
SCRIPT = ROOT / "tools/bootstrap/stack_profiles.sh"


def run_group(tmp_path, *args, enabled=False, gold=False, token="", tomorrow=False, grid="gsmap_now"):
    runner = tmp_path / "docker"
    runner.write_text(
        "#!/usr/bin/env python3\n"
        "import json, os, sys\n"
        "args = sys.argv[1:]\n"
        "with open(os.environ['DOCKER_CALLS'], 'a') as log:\n"
        "    log.write(json.dumps(args) + '\\n')\n"
        "if args[-3:] == ['config', '--format', 'json']:\n"
        "    print(os.environ['DOCKER_TEST_CONFIG'])\n"
    )
    runner.chmod(0o755)
    calls = tmp_path / "docker-calls.jsonl"
    calls.write_text("")
    config = {"services": {
        "simulation-api": {"environment": {
            "LIVE_SIMULATION_ENABLED": str(enabled).lower(),
            "LIVE_SIMULATION_GOLD_ENABLED": str(gold).lower(),
            "LIVE_SIMULATION_OPERATOR_TOKEN": token,
        }},
        "dashboard-api": {"environment": {"DASHBOARD_TOMORROW_ENABLED": str(tomorrow).lower()}},
        "grid-weather-collector": {"environment": {"WEATHER_GRID_STREAM_SOURCES": grid}},
    }}
    env = {
        **os.environ,
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "DOCKER_CALLS": str(calls),
        "DOCKER_TEST_CONFIG": json.dumps(config),
    }
    result = subprocess.run(
        ["bash", str(SCRIPT), *args], cwd=ROOT, env=env, capture_output=True, text=True, check=False,
    )
    return result, [json.loads(line)[3:] for line in calls.read_text().splitlines()]


def test_stack_uses_explicit_services_and_stops_simulation_when_disabled(tmp_path):
    result, calls = run_group(tmp_path, "up", "stack")
    assert result.returncode == 0, result.stderr
    assert ["run", "--no-deps", "--rm", "polaris-bootstrap"] in calls
    assert calls.index(["up", "-d", "--wait", "postgres", "minio", "polaris"]) < calls.index(
        ["run", "--no-deps", "--rm", "polaris-bootstrap"]
    )
    launches = {item for call in calls if call[0] == "up" for item in call[1:]}
    assert {"dashboard-web", "grid-weather-worker", "spark-maintenance-gateway"} <= launches
    assert {"simulation-worker", "simulation-redis", "simulation-api", "tomorrow-stream",
            "spark-submit"}.isdisjoint(launches)
    assert ["stop", "simulation-dispatch", "simulation-worker", "simulation-api"] in calls


def test_simulation_requires_explicit_enable_and_token_before_starting(tmp_path):
    result, calls = run_group(tmp_path, "up", "simulation", enabled=True)
    assert result.returncode == 2
    assert "LIVE_SIMULATION_OPERATOR_TOKEN" in result.stderr
    assert not any(call[0] == "up" for call in calls)


def test_simulation_does_not_start_dispatcher_when_gold_is_disabled(tmp_path):
    result, calls = run_group(tmp_path, "up", "simulation", enabled=True, token="operator-test")
    assert result.returncode == 0, result.stderr
    launches = {item for call in calls if call[0] == "up" for item in call[1:]}
    assert {"simulation-api", "simulation-worker", "simulation-redis", "kafka"} <= launches
    assert {"simulation-dispatch", "gold-impact-worker"}.isdisjoint(launches)
    assert ["stop", "simulation-dispatch"] in calls


def test_live_down_leaves_shared_kafka_and_redis_available(tmp_path):
    result, calls = run_group(tmp_path, "down", "live")
    assert result.returncode == 0
    assert any({"stop", "grid-weather-worker", "tomorrow-relay"} <= set(call) for call in calls)
    assert not any({"redis", "kafka"} & set(call) for call in calls)


def test_live_up_leaves_grid_stopped_when_no_sources_are_configured(tmp_path):
    result, calls = run_group(tmp_path, "up", "live", grid="")
    assert result.returncode == 0, result.stderr
    launches = {item for call in calls if call[0] == "up" for item in call[1:]}
    assert {"grid-weather-collector", "grid-weather-worker", "grid-weather-archive"}.isdisjoint(launches)


def test_event_publish_group_leaves_shared_scheduler_and_other_jobs_to_the_operator(tmp_path):
    result, calls = run_group(tmp_path, "up", "event-publish")
    assert result.returncode == 0, result.stderr
    launches = [call for call in calls if call[0] == "up"]
    assert launches == [
        ["up", "-d", "--wait", "--no-recreate", "postgres", "minio", "polaris", "trino"],
        ["up", "-d", "--wait", "--no-recreate", "spark-master", "spark-worker", "spark-submit-gateway",
         "airflow-api-server", "airflow-dag-processor"],
    ]
    assert any(call[0] == "ps" and "airflow-scheduler" in call for call in calls)
    assert not any(call[0] == "stop" for call in calls)
