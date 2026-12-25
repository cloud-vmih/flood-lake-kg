from datetime import UTC, datetime, timedelta
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient
from PIL import Image

from flashflood_data.serving import operations
from flashflood_data.serving.access import COOKIE, SCOPE, SESSION_PREFIX, Access
from flashflood_data.serving.app import create_app
from flashflood_data.serving.impact.repository import ReleaseRepository
from flashflood_data.shared.dashboard_operations import canonical


@pytest.fixture
def operator_client(tmp_path, monkeypatch):
    monkeypatch.setenv("DASHBOARD_OPERATIONS_DIR", str(tmp_path / "operations"))
    grants = tmp_path / "grants.json"
    grants.write_bytes(canonical({
        "analyst": {"roles": ["analyst"], "scopes": [SCOPE]},
        "reporter": {"roles": ["officer"], "scopes": [SCOPE], "permissions": ["scenario.write", "road_status.report"]},
        "reviewer": {"roles": ["officer"], "scopes": [SCOPE], "permissions": ["road_status.verify"]},
        "publisher": {"roles": ["officer"], "scopes": [SCOPE], "permissions": ["road_status.publish"]},
        "other": {"roles": ["officer"], "scopes": ["other"], "permissions": ["scenario.write", "road_status.verify"]},
    }))
    access = Access(SCOPE, "https://dashboard.example", grants)
    trino = Mock()
    release = Mock(scope_id=SCOPE, run_mode="operational", graph_version="g1", road_version="r1", basin_version="b1")
    release.status_at.return_value = "PUBLISHED"
    release.snapshot.return_value = 10
    monkeypatch.setattr(ReleaseRepository, "get", lambda _, key: release)
    monkeypatch.setattr(ReleaseRepository, "basin_scope", lambda *_: {"rows": [{"basin_id": "1"}]})
    app = create_app(trino, access=access)
    with TestClient(app, base_url=access.origin, headers={"Origin": access.origin}) as client:
        app.state.session_redis = AsyncMock()
        app.state.session_redis.get.side_effect = dict(zip(
            (SESSION_PREFIX + char * 43 for char in "abcde"),
            ("analyst", "reporter", "reviewer", "publisher", "other"),
            strict=True,
        )).get
        yield client, trino


def test_road_report_requires_three_permissions_and_verified_evidence(operator_client, monkeypatch):
    client, trino = operator_client
    trino.query.return_value = [{"in_scope": 1}]
    dispatched = Mock(return_value={"state": "queued", "run_id": "dashboard_road__test"})
    monkeypatch.setattr(operations, "_airflow_run", dispatched)
    now = datetime.now(UTC)
    path = "/api/v1/operations/road-reports"
    payload = {"release_id": "published-road", "edge_id": "edge-1", "status": "CLOSED",
               "valid_from": now.isoformat(), "valid_to": (now + timedelta(hours=3)).isoformat(),
               "evidence_url": "https://example.org/notice", "note": "Road closure reported."}
    assert client.post(path, json=payload).status_code == 401
    client.cookies.set(COOKIE, "b" * 43)
    assert client.post(path, json=payload, headers={"Origin": "https://another.example"}).status_code == 403
    created = client.post(path, json=payload)
    assert created.status_code == 200, created.text
    report = created.json()
    assert report["state"] == "pending"
    assert client.post(path, json=payload).json() == report
    assert len(client.get(path, params={"scope_id": SCOPE}).json()["items"]) == 1

    review_path = f"{path}/{report['id']}/decision?scope_id={SCOPE}"
    publish_path = f"{path}/{report['id']}/publish?scope_id={SCOPE}"
    assert client.post(review_path, json={"action": "approve", "note": "Verified."}).status_code == 403
    client.cookies.set(COOKIE, "d" * 43)
    assert client.post(publish_path).status_code == 409
    dispatched.assert_not_called()
    client.cookies.set(COOKIE, "e" * 43)
    assert client.post(review_path, json={"action": "approve", "note": "Verified."}).status_code == 403
    client.cookies.set(COOKIE, "c" * 43)
    verified = client.post(review_path, json={"action": "approve", "note": "Verified."})
    assert verified.json()["state"] == "verified"
    assert client.post(review_path, json={"action": "reject", "note": "Changed."}).status_code == 409
    client.cookies.set(COOKIE, "d" * 43)
    assert client.post(publish_path).json()["publication"]["state"] == "queued"
    assert dispatched.call_args.kwargs["decision"]["reviewer"] == "reviewer"


def test_scenario_is_write_once_and_scope_checked(operator_client, monkeypatch):
    client, _ = operator_client
    calculate = Mock(return_value={"status": "OK", "baseline": {"length_m": 300, "travel_time_s": 50}})
    monkeypatch.setattr(operations, "release_compare", calculate)
    payload = {"title": "Kiểm tra tuyến", "route": {
        "release_id": "gold-example", "target_time": "2025-07-26T20:00:00Z",
        "origin": "departure", "destination": "arrival",
    }}
    url = "/api/v1/operations/scenarios"
    client.cookies.set(COOKIE, "b" * 43)
    saved = client.post(url, json=payload).json()
    assert saved["result"]["paths"]["baseline"]["length_m"] == 300
    assert client.post(url, json=payload).json() == saved
    calculate.assert_called_once()
    details = url + "/" + saved["id"]
    assert client.get(details, params={"scope_id": SCOPE}).json() == saved
    client.cookies.set(COOKIE, "e" * 43)
    assert client.get(details, params={"scope_id": SCOPE}).status_code == 403
    assert client.get(details, params={"scope_id": "other"}).status_code == 404


def test_native_raster_enforces_role_and_serves_transparent_missing_cells(operator_client):
    client, trino = operator_client
    trino.query.side_effect = [
        [{"bronze_pin": 10, "grid_pin": 20}],
        [{"slice_id": "rain-1", "source_id": "pdir_now", "source_product": "pdir_now_hourly",
          "source_grid_version": "grid-v1", "unit": "m", "cell_indices": [1, 2, 3, 4],
          "values": [0.00015, None, 0, 0.024]}],
        [{"cell_index": 1, "bbox_wgs84": [103, 21, 104, 22]},
         {"cell_index": 2, "bbox_wgs84": [104, 21, 105, 22]},
         {"cell_index": 3, "bbox_wgs84": [105, 21, 106, 22]},
         {"cell_index": 4, "bbox_wgs84": [106, 21, 107, 22]}],
    ]
    url = "/api/v1/analysis/raster/frame"
    params = {"scope_id": SCOPE, "source": "pdir_now", "window_end": "2025-07-26T20:00:00Z"}
    assert client.get(url, params=params).status_code == 401
    client.cookies.set(COOKIE, "b" * 43)
    assert client.get(url, params=params).status_code == 403
    client.cookies.set(COOKIE, "a" * 43)
    frame = client.get(url, params=params).json()
    assert (frame["cells_valid"], frame["cells_total"], frame["unit"]) == (3, 4, "mm")
    assert frame["thresholds"][2:5] == [0.1, 0.5, 1]
    for lon, value in [(103.5, 0.15), (104.5, None), (105.5, 0), (106.5, 24)]:
        sample = client.get(frame["sample_url"], params={"lon": lon, "lat": 21.5}).json()
        assert sample == {"value": value, "unit": "mm"}
    tile_path = frame["tile_url"].format(z=0, x=0, y=0)
    tile = client.get(tile_path)
    assert tile.headers["content-type"] == "image/png"
    image = Image.open(BytesIO(tile.content))
    alpha = image.getchannel("A")
    assert image.size == (256, 256) and alpha.getextrema() == (0, 220)
    client.cookies.clear()
    assert client.get(tile_path).status_code == 401
    assert client.get(frame["sample_url"], params={"lon": 103.5, "lat": 21.5}).status_code == 401


def test_commune_membership_uses_release_geometry_and_exposes_only_public_fields(operator_client, monkeypatch):
    client, trino = operator_client
    release = SimpleNamespace(scope_id=SCOPE, run_mode="retrospective", input_snapshot_refs=[
        SimpleNamespace(table_name="bronze.admin_boundary_raw", iceberg_snapshot_id=80),
    ])
    verify = Mock(return_value={"basin_version": "version-1", "snapshot_id": 100})
    monkeypatch.setattr(ReleaseRepository, "get", lambda _, _key: release)
    monkeypatch.setattr(ReleaseRepository, "basin_scope", verify)
    rows = [{"admin_id": "1", "name": "Chiềng Sơ", "basin_ids": ["42"]},
            {"admin_id": "2", "name": "Bó Sinh", "basin_ids": ["42", "43"]}]
    trino.query.return_value = rows
    private = "/api/v1/map/layers/basins/communes"
    public = "/api/v1/public/basins/communes"
    params = {"scope_id": SCOPE, "reference_release_id": "replay-1"}
    assert client.get(private, params=params).status_code == 401
    client.cookies.set(COOKIE, "b" * 43)
    data = client.get(private, params=params).json()
    assert data["basin_snapshot_id"] == "100"
    assert data["admin_snapshot_id"] == "80" and data["admin_is_release_pinned"]
    sql = trino.query.call_args.args[0]
    assert "admin_boundary_raw FOR VERSION AS OF 80" in sql
    assert "dim_basin FOR VERSION AS OF 100" in sql and "basin_version = 'version-1'" in sql
    assert "ST_Area(ST_Intersection(admin.geom, basins.geom)) > 0" in sql
    verify.assert_called_once_with(SCOPE, release)
    client.cookies.clear()
    assert client.get(public, params=params).json() == {
        "status": "OK", "scope_id": SCOPE, "basin_version": "version-1", "rows": rows,
    }
    assert client.get(public, params={**params, "scope_id": "another"}).status_code == 403
    trino.query.assert_called_once()


def test_dispatch_reuses_airflow_run_and_only_exports_verified_csv(tmp_path, monkeypatch):
    import csv
    import json
    from hashlib import sha256

    import httpx

    monkeypatch.setenv("DASHBOARD_OPERATIONS_DIR", str(tmp_path))
    monkeypatch.setenv("ROAD_STATUS_AIRFLOW_PASSWORD", "test-only")
    key = "a" * 64
    report = {
        "id": key, "edge_id": "edge-1", "release_id": "live-1", "road_version": "roads-v1",
        "status": "RESTRICTED", "direction": "forward", "valid_from": "2025-01-01T00:00:00Z",
        "valid_to": "2025-01-01T01:00:00Z", "evidence_url": "https://example.org/evidence",
        "reporter": "operator", "note": "Một đoạn đường hạn chế.",
    }
    decision = {"action": "approve", "reviewer": "reviewer", "created_at": "2025-01-01T00:00:01Z", "note": "Verified."}
    submissions = []

    def handle(request):
        if request.url.path.endswith("/auth/token"):
            return httpx.Response(201, json={"access_token": "test-token"})
        if request.url.path == operations._DAG:
            return httpx.Response(200, json={"is_paused": False})
        if request.method == "POST":
            submissions.append(json.loads(request.content))
            return httpx.Response(200, json={"state": "queued"})
        return httpx.Response(200 if submissions else 404, json={"state": "queued"})

    client_type = httpx.Client
    monkeypatch.setattr(operations.httpx, "Client", lambda **kwargs:
        client_type(**kwargs, transport=httpx.MockTransport(handle)))
    first = operations._airflow_run(report, actor="publisher", decision=decision)
    second = operations._airflow_run(report, actor="publisher", decision=decision)
    assert first == second and len(submissions) == 1
    csv_payload = (tmp_path / "road-outbox" / (key + ".csv")).read_bytes()
    row, = csv.DictReader(csv_payload.decode().splitlines())
    assert row["verified_by"] == decision["reviewer"] and row["road_version"] == "roads-v1"
    assert submissions[0]["conf"] == {
        "dashboard_report_id": key, "sha256": sha256(csv_payload).hexdigest(), "road_version": "roads-v1",
    }
