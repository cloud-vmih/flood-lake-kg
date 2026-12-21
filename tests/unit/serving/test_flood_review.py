from unittest.mock import Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from flashflood_data.serving import flood_review as api
from flashflood_data.serving.access import SCOPE, Access
from flashflood_data.serving.app import create_app

_PREVIEW = Access(SCOPE, "http://127.0.0.1", preview=True)


def test_review_endpoint_requires_token_and_bound_evidence(tmp_path, monkeypatch):
    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    monkeypatch.setenv("FLOOD_REVIEW_TOKEN", "test-review")
    row = {
        "mention_id": "a" * 64,
        "document_id": "b" * 64,
        "document_version": "c" * 64,
        "evidence_text_hash": "d" * 64,
    }
    monkeypatch.setattr(api, "pending", lambda *a, **kw: [row])
    with TestClient(create_app(Mock(), access=_PREVIEW), base_url=_PREVIEW.origin) as client:
        path = "/api/v1/flood-reviews"
        assert client.get(path).status_code == 403
        headers = {"Authorization": "Bearer test-review"}
        data = dict(row, action="reject", note="chỉ nêu nguy cơ", reviewer="user")
        assert client.post(path, json=data).status_code == 403
        assert (
            client.post(
                path, json=dict(data, document_version="f" * 64), headers=headers
            ).status_code
            == 409
        )
        assert client.post(path, json=data, headers=headers).status_code == 200
        assert client.post(path, json=data, headers=headers).status_code == 200
        assert (
            client.post(path, json=dict(data, note="different"), headers=headers).status_code == 409
        )


def test_event_graph_uses_latest_version_and_exact_silver_revision(monkeypatch):
    from flashflood_data.serving import events

    repository = Mock()
    repository.basin_scope.return_value = {"basin_version": "B"}
    monkeypatch.setattr(events, "_pins", lambda *args: {"silver.observed_flood_event": 123})
    request = Mock()
    driver = request.app.state.kg_driver
    driver.execute_query.return_value = ([], None, None)
    assert events.event_graph(request, repository, "abc", "S", 4)["status"] == "PENDING"
    args = driver.execute_query.call_args.kwargs
    assert (args["scope"], args["snapshot"], args["revision"]) == ("S", 123, "4")
    request.app.state.kg_driver = None
    assert events.event_graph(request, repository, "abc", "S", 4)["status"] == "UNAVAILABLE"


def test_publication_only_dispatches_saved_reviews_once(tmp_path, monkeypatch):
    import httpx

    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    monkeypatch.setenv("FLOOD_REVIEW_TOKEN", "test-review")
    monkeypatch.setenv("FLOOD_REVIEW_AIRFLOW_PASSWORD", "service-secret")
    headers = {"Authorization": "Bearer test-review"}
    route = "/api/v1/flood-reviews/publication"
    dag = "/api/v2/dags/flood_news_collection"
    runs = []
    state = {"paused": True}

    def respond(req):
        if req.url.path == "/auth/token":
            return httpx.Response(200, json={"access_token": "airflow-jwt"})
        assert req.headers["Authorization"] == "Bearer airflow-jwt"
        if req.url.path == dag:
            return httpx.Response(200, json={"is_paused": state["paused"]})
        if runs and req.url.path == dag + "/dagRuns/" + runs[0]["dag_run_id"]:
            return httpx.Response(200, json=runs[0])
        assert req.url.path == dag + "/dagRuns"
        if req.method == "POST":
            import json

            body = json.loads(req.content)
            assert body["conf"] == {"review_only": True, "review_batch": batch}
            runs.insert(0, dict(body, state="queued"))
            if state.pop("concurrent", False):
                return httpx.Response(409)
            return httpx.Response(201, json=runs[0])
        return httpx.Response(200, json={"dag_runs": runs[:1]})

    with TestClient(create_app(Mock(), access=_PREVIEW), base_url=_PREVIEW.origin) as client:
        assert client.post(route).status_code == 403
        assert client.get(route, headers=headers).json()["state"] == "empty"
        assert client.post(route, headers=headers, json={"batch": "bad"}).status_code == 422
        api.save_decision(
            tmp_path,
            api.Decision(
                mention_id="a" * 64,
                document_id="b" * 64,
                document_version="c" * 64,
                evidence_text_hash="d" * 64,
                action="reject",
                reviewer="Test",
                note="Chỉ dự báo",
            ),
        )
        monkeypatch.setattr(
            api,
            "airflow_client",
            lambda: httpx.Client(base_url="http://test", transport=httpx.MockTransport(respond)),
        )
        initial = client.get(route, headers=headers).json()
        batch = initial["batch"]
        assert initial["state"] == "paused"

        def publish(**kw):
            return client.post(route, json={"batch": batch, **kw}, headers=headers)

        assert publish().json()["state"] == "paused" and not runs
        assert publish(dag_id="other").status_code == 422
        assert publish(batch="0" * 20 + "-" + "a" * 64).status_code == 409
        state["paused"] = False
        state["concurrent"] = True
        assert publish().json()["state"] == "queued"
        assert publish().json()["state"] == "queued" and len(runs) == 1
        runs[0]["state"] = "failed"
        assert publish().json()["state"] == "failed"
        retry = runs[0]["dag_run_id"]
        assert publish(retry_of=retry).json()["state"] == "queued"
        assert runs[0]["dag_run_id"] != retry
        runs[0]["state"] = "success"
        assert publish().json()["state"] == "success" and len(runs) == 2
        assert (
            client.post(
                route, headers=headers, json={"batch": batch.replace("a", "b") + "0"}
            ).status_code
            == 422
        )


def test_queue_suggests_unique_commune_but_never_overwrites_evidence(tmp_path, monkeypatch):
    communes = [
        {"id": "sonla_admin_2025:1", "name": "Xã Chiềng Sơ"},
        {"id": "sonla_admin_2025:2", "name": "Xã Mường Lầm"},
    ]
    rows = [
        {"place_text": None, "evidence_text": "Nước dâng tại xã Chiềng Sơ."},
        {"place_text": "Chiềng Sơ", "evidence_text": "Xã Chiềng Sơ, Mường Lầm có mưa."},
        {"place_text": "Huyện Chiềng Sơ", "evidence_text": "Huyện Chiềng Sơ."},
        {"place_text": "Mường Lầm", "evidence_text": "Lũ."},
        {"admin_id": communes[1]["id"], "evidence_text": "Xã Chiềng Sơ"},
        {"evidence_text": "Ngập.", "document_type": "news", "content_text": "Lũ ở xã Mường Lầm."},
    ]
    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    monkeypatch.setattr(api, "pending", lambda *args, **kwargs: rows)
    monkeypatch.setattr(api, "communes", lambda repo: communes)
    items = api.queue(Mock(), 0)["items"]
    assert [item.get("suggested_admin_id") for item in items] == [
        communes[0]["id"],
        None,
        None,
        communes[1]["id"],
        None,
        communes[1]["id"],
    ]
    assert items[-1]["suggestion_source"] == "article"
    assert not items[0].get("admin_id")


def test_review_merge_checks_only_the_reported_instant(tmp_path, monkeypatch):
    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    row = {
        "mention_id": "a" * 64,
        "document_id": "b" * 64,
        "document_version": "c" * 64,
        "evidence_text_hash": "d" * 64,
    }
    monkeypatch.setattr(api, "pending", lambda *a, **kw: [row])
    monkeypatch.setattr(api, "communes", lambda *a: [{"id": "sonla_admin_2025:1"}])
    repository = Mock()
    choice = api.Decision(
        **row,
        action="approve",
        reviewer="Test",
        event_type="flood",
        admin_id="sonla_admin_2025:1",
        start_time="2025-07-27T02:00:00+07:00",
        merge_into="f" * 64,
    )
    repository.trino.query.return_value = [
        {"start_time": "2025-07-26T18:00:00Z", "end_time": "2025-07-26T19:00:00Z"}
    ]
    with pytest.raises(api.HTTPException) as error:
        api.decide(choice, repository, Mock(state=Mock(principal=None)))
    assert error.value.status_code == 422
    repository.trino.query.return_value = [{"start_time": "2025-07-26T19:00:00Z", "end_time": None}]
    assert api.decide(choice, repository, Mock(state=Mock(principal=None)))["end_time"] is None
