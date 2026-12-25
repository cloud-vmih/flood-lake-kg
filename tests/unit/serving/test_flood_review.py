import json
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from flashflood_data.serving import flood_review as api
from flashflood_data.serving.access import SCOPE, Access
from flashflood_data.serving.app import create_app

_PREVIEW = Access(SCOPE, "http://127.0.0.1", preview=True)


def test_queue_groups_exact_evidence_until_the_representative_is_reviewed(monkeypatch):
    monkeypatch.setattr(api, "_pins", lambda *args: {api._MENTION: 1, api._DOCUMENT: 2})
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.create_function("to_iso8601", 1, lambda value: value)
        db.create_function("starts_with", 2, lambda text, prefix: text and text.startswith(prefix))
        db.create_function("contains", 2, lambda values, value: value in json.loads(values))
        db.create_function("cardinality", 1, lambda values: len(json.loads(values)))
        db.create_function("from_iso8601_timestamp", 1, lambda value: value)
        db.executescript("""
            CREATE TABLE flood_event_mention (
                mention_id, document_id, document_version, evidence_text_hash, review_status,
                admin_id, start_time, time_precision, quality_rule_ids DEFAULT '[]', evidence_text,
                observed DEFAULT TRUE, extractor_version DEFAULT 'rules-v9',
                admin_snapshot_id DEFAULT 3, event_type, place_text, casualties,
                affected_population, damage_value, end_time
            );
            CREATE TABLE source_document (
                document_id, document_version, is_current, published_at, title, source_url,
                document_type DEFAULT 'news', source_fields_json, content_text
            );
            CREATE TABLE table_snapshot_ref (table_name, role, iceberg_snapshot_id, pipeline_run_id);
            CREATE TABLE pipeline_runs (pipeline_run_id, status, job_name, published_at);
            INSERT INTO table_snapshot_ref VALUES
                ('silver.flood_event_mention','output',1,1), ('bronze.admin_boundary_raw','input',3,1);
            INSERT INTO pipeline_runs VALUES (1,'succeeded','flood_event_mentions','2026-12-25');
            INSERT INTO source_document (document_id,document_version,is_current,published_at) VALUES
                ('article','v1',FALSE,'2026-12-21'), ('article','v2',TRUE,'2026-12-23'),
                ('another','v1',TRUE,'2026-12-22'), ('missing','v1',TRUE,'2026-12-25');
            INSERT INTO flood_event_mention
                (mention_id,document_id,document_version,evidence_text_hash,review_status) VALUES
                ('a','article','v2','X','needs_review'), ('b','article','v2','X','needs_review'),
                ('c','another','v1','X','needs_review'), ('d','article','v2','Y','needs_review'),
                ('e','article','v1','X','rejected'), ('f','article','v2','Z','needs_review'),
                ('g','article','v2','Z','accepted'), ('h','article','v2','W','needs_review'),
                ('i','missing','v1','Q','needs_review');
            UPDATE flood_event_mention SET admin_id='sonla_admin_2025:1',
                start_time='2026-12-22',time_precision='day',event_type='flood'
                WHERE mention_id IN ('a','b','c','h');
            UPDATE flood_event_mention SET quality_rule_ids='["mention_units_ambiguous"]'
                WHERE mention_id='h';
        """)

        def query(sql, *, max_rows):
            sql = re.sub(r"lakehouse\.(silver|meta)\.| FOR VERSION AS OF \d+", "", sql)
            sql = re.sub(r"OFFSET (\d+) LIMIT (\d+)", r"LIMIT \2 OFFSET \1", sql)
            return [dict(row) for row in db.execute(sql).fetchmany(max_rows)]

        repository = Mock()
        repository.trino.query.side_effect = query
        rows = api.pending(repository)
        assert [(row["mention_id"], row["evidence_count"]) for row in rows] == [
            ("a", 2),
            ("h", 1),
            ("d", 1),
            ("c", 1),
            ("i", 1),
        ]
        assert [row["mention_id"] for row in api.pending(repository, view="priority")] == [
            "a",
            "c",
        ]
        easy = api.pending(repository, view="easy", offset=1)
        assert [row["mention_id"] for row in easy] == ["h", "d", "c"]
        assert (
            easy[0]["article_pending"],
            easy[0]["article_easy"],
            easy[0]["article_missing"],
        ) == (
            3,
            1,
            1,
        )
        assert api.pending(repository, view="check") == []
        assert [row["mention_id"] for row in api.pending(repository, view="missing")] == ["i"]
        assert [row["mention_id"] for row in api.pending(repository, hidden=("b",))] == [
            "c",
            "h",
            "d",
            "i",
        ]
        assert [
            row["mention_id"] for row in api.pending(repository, hidden=("b",), view="check")
        ] == [
            "h",
            "d",
        ]
        assert not api.pending(repository, identity="a", hidden=("b",))
        assert not api.pending(repository, identity="b")
        db.execute("UPDATE flood_event_mention SET review_status='rejected' WHERE mention_id='b'")
        assert [row["mention_id"] for row in api.pending(repository)] == ["c", "h", "d", "i"]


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


def test_review_history_tracks_exact_published_decision_in_multi_event_article(monkeypatch):
    monkeypatch.setattr(api, "_pins", lambda *args: {api._MENTION: 10, api._DOCUMENT: 11})
    monkeypatch.setattr(api, "_event_pins", lambda *args: {api._MENTION: 9, api._EVENT: 20, api._EVIDENCE: 21})
    same_article = {"document_id": "b" * 64, "document_version": "c" * 64,
                    "reviewer": "Lan", "reviewed_at": "2026-12-25T09:00:00+00:00"}
    decisions = {}
    contexts = []
    for i, (action, commune, excerpt, timestamp) in enumerate((
        ("approve", "sonla_admin_2025:1", "Lũ quét tại Chiềng Sơ", "2025-07-27T02:00:00+07:00"),
        ("approve", "sonla_admin_2025:2", "Lũ tại Muổi Nọi", "2025-07-27T07:00:00+07:00"),
        ("reject", "sonla_admin_2025:1", "Dự báo lũ", "2025-07-27T08:00:00+07:00"),
    ), start=1):
        key = str(i) * 64
        binding = dict(same_article, mention_id=key, evidence_text_hash=str(i + 3) * 64)
        decisions[key] = dict(binding, action=action, event_type="flash_flood" if i == 1 else "flood",
                              admin_id=commune, start_time=timestamp, precision="exact")
        contexts.append(dict(binding, title="Báo Sơn La", excerpt=excerpt, source_url=None, document_type="news",
                             admin_id=commune, event_type="flood", start_time=timestamp, precision="exact",
                             applied_at=same_article["reviewed_at"] if i != 2 else None,
                             review_status={1: "accepted", 2: "needs_review", 3: "rejected"}[i]))
    repository = Mock()
    repository.trino.query.side_effect = [contexts, [
        dict(contexts[0], flood_event_id="e" * 64, event_revision=2),
        dict(contexts[1], flood_event_id="f" * 64, event_revision=1, applied_at="2026-12-24T09:00:00+00:00"),
    ]]
    rows = api.review_history(repository, decisions, [
        {"id": "sonla_admin_2025:1", "name": "Xã Chiềng Sơ"},
        {"id": "sonla_admin_2025:2", "name": "Xã Muổi Nọi"},
    ])
    assert [(row["silver_status"], row["flood_event_id"]) for row in rows] == [
        ("published", "e" * 64), ("pending", None), ("indexed", None),
    ]
    assert [(row["title"], row["admin_name"], row["excerpt"]) for row in rows] == [
        ("Báo Sơn La", "Xã Chiềng Sơ", "Lũ quét tại Chiềng Sơ"),
        ("Báo Sơn La", "Xã Muổi Nọi", "Lũ tại Muổi Nọi"),
        ("Báo Sơn La", "Xã Chiềng Sơ", "Dự báo lũ"),
    ]
    assert "FOR VERSION AS OF 9" in repository.trino.query.call_args.args[0]


def test_event_records_label_processed_commune_and_keep_public_evidence_minimized(monkeypatch):
    from flashflood_data.serving import events, public

    repository = Mock()
    repository.basin_scope.return_value = {"basin_version": "v1"}
    record = {"flood_event_id": "chiang", "event_revision": 1, "event_type": "flash_flood", "basins": 1,
              "admin_id": "sonla_admin_2025:1", "footprint_verified": False}
    pins = {events._ADMIN: 1, events._EVENT: 2, events._BASIN: 3, events._EVIDENCE: 4,
            events._MENTION: 5, events._DOCUMENT: 6}
    monkeypatch.setattr(events, "_event_pins", lambda *args: pins)
    repository.trino.query.side_effect = [
        [record], [{"admin_id": record["admin_id"], "admin_name": "Xã Chiềng Sơ"}],
        [{"document_type": "news", "title": "Báo Sơn La", "source_url": "https://example.org", "excerpt": "Private evidence"}],
        [{"basin_id": "4121025390", "relation_type": "admin_reference", "confidence": 0.5,
          "footprint_verified": False, "affected_area_km2": None}],
    ]
    result = public.event_record(repository, "chiang", "S")
    assert result["event"]["admin_name"] == "Xã Chiềng Sơ"
    assert "admin_id" not in result["event"] and "event_snapshot_id" not in result
    assert "confidence" not in result["basins"][0] and "excerpt" not in result["evidence"][0]
    queries = [call.args[0] for call in repository.trino.query.call_args_list]
    assert "e.is_current" in queries[0]
    assert "lakehouse.bronze.admin_boundary_raw FOR VERSION AS OF 1" in queries[1]
    assert "lakehouse.silver.flood_event_mention FOR VERSION AS OF 5" in queries[2]
    assert "lakehouse.silver.source_document FOR VERSION AS OF 6" in queries[2]


def test_publication_only_dispatches_saved_reviews_once(tmp_path, monkeypatch):
    import httpx

    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    monkeypatch.setenv("FLOOD_REVIEW_TOKEN", "test-review")
    monkeypatch.setenv("FLOOD_REVIEW_AIRFLOW_PASSWORD", "service-secret")
    headers = {"Authorization": "Bearer test-review"}
    route = "/api/v1/flood-reviews/publication"
    dag = "/api/v2/dags/flood_news_collection"
    runs = []
    state = {"paused": True, "scheduler": "healthy", "spark": "ready"}
    queued_at = datetime.now(UTC) - timedelta(seconds=558)
    monkeypatch.setattr(api, "spark_status", lambda: state["spark"])

    def respond(req):
        if req.url.path == "/auth/token":
            return httpx.Response(200, json={"access_token": "airflow-jwt"})
        assert req.headers["Authorization"] == "Bearer airflow-jwt"
        if req.url.path == dag:
            return httpx.Response(200, json={"is_paused": state["paused"]})
        if req.url.path == "/api/v2/monitor/health":
            return httpx.Response(200, json={"scheduler": {
                "status": state["scheduler"], "latest_scheduler_heartbeat": queued_at.isoformat(),
            }})
        if runs and req.url.path == dag + "/dagRuns/" + runs[0]["dag_run_id"] + "/taskInstances":
            task_state = {"queued": None, "running": "running", "failed": "failed", "success": "success"}
            return httpx.Response(200, json={"task_instances": [
                {"task_id": "silver_flood_events", "state": task_state[runs[0]["state"]], "try_number": 1,
                 "rendered_fields": {"password": "never expose"}},
            ]})
        if runs and req.url.path == dag + "/dagRuns/" + runs[0]["dag_run_id"]:
            return httpx.Response(200, json=runs[0])
        assert req.url.path == dag + "/dagRuns"
        if req.method == "POST":
            import json

            body = json.loads(req.content)
            assert body["conf"] == {"review_only": True, "review_batch": batch}
            runs.insert(0, dict(body, state="queued", queued_at=queued_at.isoformat()))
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
        state["spark"] = "unavailable"
        blocked = publish().json()
        assert blocked["state"] == "ready" and not blocked["can_submit"] and not runs
        assert blocked["spark_status"] == "unavailable"
        state.update(spark="ready", scheduler="unhealthy")
        state["concurrent"] = True
        queued = publish().json()
        assert queued["state"] == "queued" and queued["wait_seconds"] >= 558
        assert queued["scheduler"] == {"state": "inactive", "heartbeat_at": queued_at.isoformat()}
        assert publish().json()["state"] == "queued" and len(runs) == 1
        state.update(paused=True, scheduler="healthy")
        still_queued = client.get(route, headers=headers).json()
        assert still_queued["state"] == "queued" and still_queued["dag_status"] == "paused"
        state["paused"] = False
        runs[0].update(state="running", start_date=(queued_at + timedelta(seconds=558)).isoformat())
        running = client.get(route, headers=headers).json()
        assert running["state"] == "running" and running["wait_seconds"] == 558
        assert running["tasks"] == [{"task_id": "silver_flood_events", "state": "running", "try_number": 1}]
        runs[0]["state"] = "failed"
        assert publish().json()["state"] == "failed"
        retry = runs[0]["dag_run_id"]
        api.save_decision(tmp_path, api.Decision(
            mention_id="f" * 64, document_id="b" * 64, document_version="c" * 64,
            evidence_text_hash="e" * 64, action="reject", reviewer="Test", note="Chỉ dự báo",
        ))
        old_batch = client.get(route, headers=headers, params={"batch": batch}).json()
        assert old_batch["batch"] == batch != old_batch["latest_batch"]
        assert publish().status_code == 409
        assert publish(retry_of=retry).json()["state"] == "queued"
        assert runs[0]["dag_run_id"] != retry
        runs[0]["state"] = "success"
        final = publish(retry_of=retry).json()
        assert final["state"] == "success" and final["silver_status"] == "published" and len(runs) == 2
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


def test_queue_suggests_sourced_dates_without_overwriting_time_or_guessing(tmp_path, monkeypatch):
    commune = {"id": "sonla_admin_2025:1", "name": "Xã Chiềng Sơ"}
    assertion = "Ngày 27/7, lũ quét xảy ra tại xã Chiềng Sơ."
    row = {
        "document_id": "a",
        "document_version": "v1",
        "document_type": "news",
        "published_at": "2026-07-28T03:00:00Z",
        "time_precision": "unknown",
        "evidence_text": "Tại xã Chiềng Sơ, lũ đã cuốn trôi cây cầu.",
        "content_text": (
            assertion + "\n"
            "Ngày 28/7, chính quyền tiếp nhận tin báo nhà dân bị lũ cuốn.\n"
            "Ngày 29/7, dự báo có thể xảy ra lũ ở xã Chiềng Sơ."
        ),
    }
    rows = [
        row,
        dict(row, evidence_text="Lũ đã cuốn trôi cây cầu."),
        dict(row, evidence_text="Trước ngày 26/7, lũ đã cuốn trôi cầu tại xã Chiềng Sơ."),
        dict(row, time_precision="day", start_time="2026-07-24T17:00:00Z"),
        dict(
            row,
            document_id="b",
            content_text=row["content_text"] + "\nNgày 26/7, lũ quét đã xảy ra tại xã Chiềng Sơ.",
        ),
        dict(row, document_id="c", content_text=row["evidence_text"]),
    ]
    monkeypatch.setenv("FLOOD_REVIEW_DIR", str(tmp_path))
    monkeypatch.setattr(api, "pending", lambda *args, **kwargs: rows)
    monkeypatch.setattr(api, "communes", lambda repo: [commune])
    items = api.queue(Mock(), 0)["items"]
    assert items[0]["date_prefilled"] and items[0]["date_suggestions"] == [
        {
            "start_time": "2026-07-26T17:00:00+00:00",
            "end_time": "2026-07-27T17:00:00+00:00",
            "precision": "day",
            "quote": assertion,
            "same_commune": True,
        }
    ]
    assert items[0]["time_precision"] == "unknown" and "start_time" not in items[0]
    assert not items[1]["date_prefilled"] and len(items[1]["date_suggestions"]) == 1
    assert not items[2]["date_prefilled"]
    assert "date_suggestions" not in items[3] and items[3]["start_time"] == "2026-07-24T17:00:00Z"
    assert not items[4]["date_prefilled"] and len(items[4]["date_suggestions"]) == 2
    assert "date_suggestions" not in items[5]


@pytest.mark.parametrize(
    ("date_words", "start_time", "end_time"),
    [
        ("Đêm 17 rạng sáng 18/7", "2026-07-16T17:00:00+00:00", "2026-07-18T17:00:00+00:00"),
        (
            "Đêm mùng 31, rạng sáng ngày 1/8",
            "2026-07-30T17:00:00+00:00",
            "2026-08-01T17:00:00+00:00",
        ),
    ],
)
def test_suggested_overnight_dates_cover_both_local_days(date_words, start_time, end_time):
    quote = f"{date_words}, lũ đã cuốn trôi nhà ở xã Chiềng Sơ."
    sources = api._article_dates(
        {"content_text": quote, "published_at": "2026-08-02T03:00:00Z"}, []
    )
    assert sources == [
        (
            None,
            {
                "start_time": start_time,
                "end_time": end_time,
                "precision": "range",
                "quote": quote,
            },
        )
    ]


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
