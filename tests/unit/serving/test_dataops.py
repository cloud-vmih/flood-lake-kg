import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient
from redis.exceptions import ConnectionError as RedisConnectionError

from flashflood_data.serving import dataops
from flashflood_data.serving.access import COOKIE, SCOPE, Access
from flashflood_data.serving.app import create_app
from flashflood_data.serving.trino import ServingUnavailable


def test_dataops_checks_permission_and_scope_and_keeps_partial_results(tmp_path, monkeypatch):
    grants = tmp_path / "grants.json"
    grants.write_text(
        json.dumps(
            {
                "operator": {
                    "roles": ["analyst"],
                    "scopes": [SCOPE],
                    "permissions": ["dataops.read"],
                },
                "analyst": {"roles": ["analyst"], "scopes": [SCOPE]},
            }
        )
    )
    access = Access(SCOPE, "https://dashboard.example", grants)
    hour = datetime(2025, 7, 27, 2, tzinfo=UTC)
    reader = Mock()

    def query(sql, *, max_rows):
        if "meta.pipeline_runs" in sql:
            assert "row_number()" in sql and max_rows == len(dataops._JOBS)
            return [
                {
                    "job_name": "gold_basin_flood_assessment",
                    "status": "failed",
                    "started_at": hour.isoformat(),
                    "last_success_at": (hour - timedelta(hours=1)).isoformat(),
                    "output_row_count": 0,
                }
            ]
        assert "gold.flood_replay_run" in sql and SCOPE in sql
        return [
            {
                "replay_run_id": "history-1",
                "timeline_start": hour.isoformat(),
                "published_at": (hour + timedelta(days=1)).isoformat(),
            }
        ]

    reader.query.side_effect = query

    def latest(repository, scope, mode, product):
        assert scope == SCOPE and mode == "operational"
        if product == "PROJECTED":
            return None
        return SimpleNamespace(
            release_id="live-1",
            target_times=(hour,),
            published_at=hour,
            graph_version="graph-1",
            status_at=lambda now: "STALE" if now > hour else "PUBLISHED",
        )

    def airflow(request):
        assert request.url.path == "/api/v2/monitor/health"
        return httpx.Response(
            200,
            json={
                "metadatabase": {"status": "healthy"},
                "scheduler": {"status": "unhealthy"},
                "dag_processor": {"status": None},
            },
        )

    async_client = httpx.AsyncClient
    monkeypatch.setattr(
        dataops.httpx,
        "AsyncClient",
        lambda **kwargs: async_client(
            transport=httpx.MockTransport(airflow),
            **kwargs,
        ),
    )
    monkeypatch.setenv("DASHBOARD_AIRFLOW_URL", "http://airflow.example")
    monkeypatch.setattr(
        "flashflood_data.serving.impact.repository.ReleaseRepository.latest", latest
    )
    app = create_app(reader, access=access)
    with TestClient(app, base_url=access.origin) as client:
        app.state.session_redis = AsyncMock()
        app.state.session_redis.get.side_effect = lambda key: (
            "operator" if key.endswith("a" * 43) else "analyst"
        )
        app.state.grid_redis = AsyncMock(
            ping=AsyncMock(side_effect=RedisConnectionError("private host"))
        )
        app.state.kg_driver = Mock()
        app.state.kg_driver.execute_query.return_value = ([{"versions": 2}], None, None)
        monkeypatch.setattr(
            app.state.routing,
            "get",
            Mock(
                return_value=httpx.Response(
                    200,
                    json={"status": "OK"},
                    request=httpx.Request("GET", "http://routing/health"),
                )
            ),
        )
        path = "/api/v1/dataops"
        assert client.get(path, params={"scope_id": SCOPE}).status_code == 401
        client.cookies.set(COOKIE, "b" * 43)
        assert client.get(path, params={"scope_id": SCOPE}).status_code == 403
        client.cookies.set(COOKIE, "a" * 43)
        assert client.get(path, params={"scope_id": "basins-outside"}).status_code == 403
        reader.query.assert_not_called()

        response = client.get(path, params={"scope_id": SCOPE})
        assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
        report = response.json()
        assert [(item["id"], item["status"]) for item in report["dependencies"]] == [
            ("trino", "OK"),
            ("airflow_api", "OK"),
            ("airflow_scheduler", "DEGRADED"),
            ("airflow_dag_processor", "UNKNOWN"),
            ("redis", "UNAVAILABLE"),
            ("routing", "OK"),
            ("neo4j", "OK"),
        ]
        assert report["dependencies"][-1]["ready_versions"] == 2
        assert [(item["id"], item["status"]) for item in report["publications"]] == [
            ("CURRENT", "STALE"),
            ("PROJECTED", "NO_DATA"),
            ("REPLAY", "READY"),
        ]
        jobs = {job["job_name"]: job for job in report["pipelines"]}
        assert jobs["gold_basin_flood_assessment"]["output_row_count"] == 0
        assert (
            jobs["gold_basin_flood_assessment"]["last_success_at"]
            == (hour - timedelta(hours=1)).isoformat()
        )
        assert jobs["kg_graph_sync"]["status"] == "no_data"
        assert "private host" not in response.text

        reader.query.side_effect = ServingUnavailable("private coordinator")
        report = client.get(path, params={"scope_id": SCOPE}).json()
        assert report["audit_status"] == "UNAVAILABLE" and report["pipelines"] == []
        assert report["publications"][-1]["status"] == "UNAVAILABLE"
        assert report["dependencies"][-1]["status"] == "OK"


@pytest.fixture
def dataops_client(tmp_path):
    grants = tmp_path / "dataops-grants.json"
    grants.write_text(json.dumps({
        "operator": {"roles": ["analyst"], "scopes": [SCOPE, "other-scope"], "permissions": ["dataops.read"]},
        "analyst": {"roles": ["analyst"], "scopes": [SCOPE]},
    }))
    reader = Mock()
    access = Access(SCOPE, "https://dashboard.example", grants)
    app = create_app(reader, access=access)
    with TestClient(app, base_url=access.origin) as client:
        app.state.session_redis = AsyncMock()
        app.state.session_redis.get.side_effect = lambda key: (
            "operator" if key.endswith("a" * 43) else "analyst"
        )
        client.cookies.set(COOKIE, "a" * 43)
        yield client, reader


def test_dataops_runs_detect_scheduler_stop_and_restart(dataops_client, monkeypatch):
    from flashflood_data.serving import dataops_airflow

    client, reader = dataops_client
    now = datetime.now(UTC)
    dag = "flood_news_collection"
    phase = "stopped"

    def run(run_id, status, *, decision=None):
        return {
            "dag_id": dag, "dag_run_id": run_id, "state": status,
            "queued_at": (now - timedelta(minutes=3)).isoformat(),
            "last_scheduling_decision": decision,
            "start_date": None if status == "queued" else (now - timedelta(minutes=2)).isoformat(),
        }

    def task(run_id, status):
        return {
            "dag_id": dag, "dag_run_id": run_id, "task_id": "publish", "state": status,
            "map_index": 4, "try_number": 2, "queue": "default", "end_date": now.isoformat(),
            "rendered_fields": {"private": "hidden-token"},
        }

    def airflow(request):
        path = request.url.path
        if path == "/api/v2/monitor/health":
            return httpx.Response(200, json={
                "metadatabase": {"status": "healthy"},
                "scheduler": {
                    "status": "healthy" if phase != "stopped" else "unhealthy",
                    "latest_scheduler_heartbeat": (now if phase != "stopped" else now - timedelta(hours=1)).isoformat(),
                },
                "dag_processor": {"status": "healthy"},
            })
        if path == "/auth/token":
            assert json.loads(request.content)["username"] == "dashboard_dataops_reader"
            return httpx.Response(200, json={"access_token": "hidden-token"})
        assert request.headers["Authorization"] == "Bearer hidden-token"
        decision = (now if phase == "active" else now - timedelta(hours=1)).isoformat()
        if path == "/api/v2/dags/~/dagRuns/list":
            body = json.loads(request.content)
            assert body["page_limit"] == 100 and set(body["dag_ids"]) == {
                key for key, group in dataops_airflow.DAGS.items() if group == "events"
            }
            if body["states"] == ["failed"]:
                assert "end_date_gte" in body
                rows = [run("failed-1", "failed")]
            else:
                rows = [run("running-1", "running", decision=decision), run("retry-1", "running", decision=decision),
                        run("queued-1", "queued")]
            return httpx.Response(200, json={"dag_runs": rows, "total_entries": len(rows)})
        if path == "/api/v2/dags/~/dagRuns/~/taskInstances/list":
            return httpx.Response(200, json={
                "task_instances": [task("running-1", "running"), task("retry-1", "up_for_retry")],
                "total_entries": 2,
            })
        if path.endswith("/dagRuns/retry-1"):
            return httpx.Response(200, json=run("retry-1", "running", decision=decision))
        assert path.endswith("/dagRuns/retry-1/taskInstances")
        return httpx.Response(200, json={"task_instances": [task("retry-1", "up_for_retry")], "total_entries": 1})

    async_client = httpx.AsyncClient
    monkeypatch.setattr(dataops_airflow, "_client", lambda url: async_client(
        base_url=url, transport=httpx.MockTransport(airflow),
    ))
    monkeypatch.setenv("DASHBOARD_AIRFLOW_URL", "http://airflow.internal")
    monkeypatch.setenv("DASHBOARD_AIRFLOW_PASSWORD", "hidden-password")
    monkeypatch.setenv("DASHBOARD_AIRFLOW_WEB_URL", "https://airflow.example/airflow")
    path = "/api/v1/dataops/runs"
    params = {"scope_id": SCOPE, "group": "events", "hours": 24}

    stopped = client.get(path, params=params).json()
    assert stopped["status"] == "DEGRADED"
    assert [row["status"] for row in stopped["runs"]] == ["stale", "stale", "stale", "failed"]
    assert stopped["signals"][1]["status"] == "DEGRADED"
    phase = "restarted"
    restarted = client.get(path, params=params).json()
    assert [row["status"] for row in restarted["runs"]] == ["stale", "stale", "queued", "failed"]
    phase = "active"
    active = client.get(path, params=params).json()
    assert [row["status"] for row in active["runs"]] == ["running", "up_for_retry", "queued", "failed"]
    assert active["runs"][2]["wait_seconds"] >= 180
    details = client.get("/api/v1/dataops/run", params={"scope_id": SCOPE, "dag_id": dag, "run_id": "retry-1"})
    assert details.json()["tasks"][0]["try_number"] == 2
    assert details.json()["tasks"][0]["log_url"].endswith("/retry-1/tasks/publish/mapped/4")
    assert "hidden" not in details.text
    assert client.get(path, params={"scope_id": "other-scope"}).status_code == 403
    reader.query.assert_not_called()


@pytest.mark.parametrize("path", ["run", "runs", "quality", "lineage"])
def test_dataops_new_endpoints_require_permission(dataops_client, path):
    client, reader = dataops_client
    url = f"/api/v1/dataops/{path}"
    client.cookies.clear()
    assert client.get(url, params={"scope_id": SCOPE}).status_code == 401
    client.cookies.set(COOKIE, "b" * 43)
    assert client.get(url, params={"scope_id": SCOPE}).status_code == 403
    reader.query.assert_not_called()


def test_dataops_quality_separates_missing_row_counts(dataops_client):
    client, reader = dataops_client
    summary = {
        "check_count": 3, "passed_checks": 1, "warning_checks": 1, "rejected_checks": 1,
        "blocked_checks": 0, "other_failed_checks": 0, "skipped_checks": 0,
        "checks_with_row_count": 2, "failed_row_count": 11,
    }
    rejection = {
        "rule_id": "missing_key", "severity": "reject", "failed_row_count": 11,
        "snapshot_id": "4460109302258277806", "expected_value_json": "0", "observed_value_json": "11",
    }
    warning = {"rule_id": "coverage", "severity": "warning", "failed_row_count": None}

    def query(sql, *, max_rows):
        assert "q.checked_at" in sql and "LEFT JOIN lakehouse.meta.pipeline_runs" in sql
        if "count(*) AS check_count" in sql:
            assert "count(failed_row_count)" in sql and "sum(failed_row_count)" in sql
            assert "severity = 'reject'" in sql and "severity = 'fatal'" in sql
            assert "WHERE dataset_id = 'bronze.news_article_raw' AND source_id = 'news' AND job_name = 'news'" in sql
            return [summary]
        if "facets AS" in sql:
            return [{"facet": "dataset", "value": "bronze.news_article_raw"}]
        assert max_rows == 50 and "OFFSET 0 LIMIT 50" in sql and "cast(snapshot_id AS varchar)" in sql
        return [rejection, warning]

    reader.query.side_effect = query
    result = client.get("/api/v1/dataops/quality", params={
        "scope_id": SCOPE, "days": 30, "source": "news", "dataset": "bronze.news_article_raw", "pipeline": "news",
    })
    assert result.status_code == 200, result.text
    report = result.json()
    assert report["summary"] == summary
    assert report["results"] == [rejection, warning]
    assert datetime.fromisoformat(report["checked_at"]) - datetime.fromisoformat(report["window_start"]) == timedelta(days=30)
    reader.query.side_effect = ServingUnavailable("internal host")
    response = client.get("/api/v1/dataops/quality", params={"scope_id": SCOPE})
    assert response.json()["status"] == "UNAVAILABLE"
    assert "internal host" not in response.text


def test_dataops_replay_lineage_reads_exact_output_edge(dataops_client):
    client, reader = dataops_client
    snapshot = "4460109302258277806"
    edge = {
        "root_position": 0, "lineage_edge_id": "edge-1", "pipeline_run_id": "processing-run",
        "input_table": "silver.observed_flood_event", "input_snapshot_id": "4194304",
        "output_table": "gold.flood_replay_slot", "output_snapshot_id": snapshot,
        "transform_role": "events", "mapping_version": "v1",
    }

    def query(sql, *, max_rows):
        if "gold.flood_replay_run" in sql:
            assert f"spatial_scope_id = '{SCOPE}'" in sql and "status = 'READY'" in sql
            return [{
                "pipeline_run_id": "processing-run", "slot_snapshot_id": int(snapshot),
                "input_snapshot_refs": '[{"table_name":"silver.manifest_only","iceberg_snapshot_id":3}]',
            }]
        if "meta.table_snapshot_ref" in sql:
            assert "r.pipeline_run_id = ref.pipeline_run_id" in sql and max_rows == 101
            return [{"root_position": 0, "role": "output", "pipeline_run_id": "processing-run", "code_git_sha": "abc"}]
        assert "meta.lineage_edges" in sql and "r.pipeline_run_id = e.pipeline_run_id" in sql
        assert "r.table_name = e.output_table AND r.snapshot_id = e.output_snapshot_id" in sql
        assert f"BIGINT '{snapshot}'" in sql and "gold.flood_replay_slot" in sql
        assert "silver.manifest_only" not in sql
        return [edge]

    reader.query.side_effect = query
    path = "/api/v1/dataops/lineage"
    response = client.get(path, params={"scope_id": SCOPE, "kind": "replay", "id": "replay-test"})
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["roots"][0]["snapshot_id"] == snapshot
    assert data["manifest_inputs"][0]["table_name"] == "silver.manifest_only"
    assert data["edges"] == [edge]
    assert data["roots"][0]["runs"][0]["code_git_sha"] == "abc"
    response = client.get(path, params={
        "scope_id": SCOPE, "kind": "snapshot", "table": "anything; DELETE", "snapshot": snapshot,
    })
    assert response.status_code == 422

    reader.query.side_effect = None
    reader.query.return_value = []
    response = client.get(path, params={
        "scope_id": SCOPE, "kind": "snapshot", "table": "silver.observed_flood_event", "snapshot": "4194304",
    })
    assert response.json()["status"] == "NO_DATA"
    assert response.json()["edges"] == []
