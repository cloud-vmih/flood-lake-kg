import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from flashflood_data.serving.access import COOKIE, SCOPE, SESSION_PREFIX, Access
from flashflood_data.serving.app import create_app
from flashflood_data.serving.rain import rain_surface


def test_server_checks_role_area_and_revocation_even_for_direct_calls(tmp_path, monkeypatch):
    grant_path = tmp_path / "grants.json"
    other_scope = "basins-" + "a" * 24
    grants = {"expert": {"roles": ["analyst"], "scopes": [SCOPE]},
              "command": {"roles": ["officer"], "scopes": [SCOPE]}}
    grant_path.write_text(json.dumps(grants))
    access = Access(SCOPE, "https://dashboard.example", grant_path)
    app = create_app(Mock(), access=access)
    monkeypatch.setattr("flashflood_data.serving.officer.published_context", lambda *_: (_ for _ in ()).throw(
        AssertionError("Unauthorised requests must never query the repository")))
    with TestClient(app, base_url=access.origin) as client:
        app.state.grid_redis = AsyncMock()
        app.state.grid_redis.get.side_effect = lambda key: {
            SESSION_PREFIX + "a" * 43: "expert", SESSION_PREFIX + "b" * 43: "command",
        }.get(key)
        assert client.get("/api/v1/me").json()["roles"] == []
        assert client.get("/api/v1/impact/graph/links").status_code == 401
        assert client.get("/api/v1/public/basins/base", params={"scope_id": other_scope}).status_code == 403
        client.cookies.set(COOKIE, "a" * 43)
        assert client.get("/api/v1/me").json()["roles"] == ["analyst"]
        assert client.get("/api/v1/officer/briefing").status_code == 403
        assert client.get("/api/v1/map/layers/basins/base", params={"scope_id": other_scope}).status_code == 403
        assert client.get("/api/v1/auth/check/simulation").status_code == 403
        client.cookies.set(COOKIE, "b" * 43)
        assert client.get("/api/v1/me").json()["roles"] == ["officer"]
        assert client.post("/api/v1/routing/release-compare").status_code == 403
        assert client.get("/api/v1/replays/run/basins/1").status_code == 403
        assert client.get("/api/v1/flood-reviews").status_code == 403
        grants.pop("command")
        grant_path.write_text(json.dumps(grants))
        assert client.get("/api/v1/me").json()["roles"] == []
        assert client.get("/api/v1/officer/briefing").status_code == 401


def test_public_basin_projection_drops_internal_fields(monkeypatch):
    original = {"features": [{"properties": {"basin_id": "1", "rainfall_mm": 0, "population_estimate": 123,
                                               "threshold_version": "internal", "reason_codes": ["secret"]}}]}
    monkeypatch.setattr("flashflood_data.serving.public.basin_map", lambda *_: original)
    access = Access(SCOPE, "https://dashboard.example")
    with TestClient(create_app(Mock(), access=access), base_url=access.origin) as client:
        response = client.get("/api/v1/public/basins", params={"release_id": "published-test"})
        assert response.json()["features"][0]["properties"] == {"basin_id": "1", "rainfall_mm": 0}
        assert client.get("/api/v1/public/basins", params={"release_id": "published-test"},
                          headers={"X-Simulation-ID": "simulation"}).status_code == 404


def test_oidc_callback_creates_restricted_session_and_logout_revokes_it(tmp_path, monkeypatch):
    pytest.importorskip("authlib")
    grant_path = tmp_path / "grants.json"
    grant_path.write_text(json.dumps({"officer-subject": {"roles": ["officer"], "scopes": [SCOPE]}}))
    monkeypatch.setenv("DASHBOARD_OIDC_ISSUER", "https://idp.example")
    monkeypatch.setenv("DASHBOARD_OIDC_CLIENT_ID", "dashboard")
    monkeypatch.setenv("DASHBOARD_OIDC_CLIENT_SECRET", "test-secret")
    monkeypatch.setenv("DASHBOARD_OIDC_STATE_SECRET", "test-state-secret-longer-than-32-bytes")
    access = Access(SCOPE, "https://dashboard.example", grant_path)
    app = create_app(Mock(), access=access)
    app.state.oidc = Mock(authorize_access_token=AsyncMock(return_value={
        "userinfo": {"sub": "officer-subject", "iss": "https://idp.example"},
    }))
    with TestClient(app, base_url=access.origin) as client:
        redis = app.state.grid_redis = AsyncMock()
        issued = client.get("/api/v1/auth/callback", follow_redirects=False)
        assert issued.status_code == 303 and issued.headers["Location"] == "/dieu-phoi"
        assert "HttpOnly" in issued.headers["Set-Cookie"] and "Secure" in issued.headers["Set-Cookie"]
        key, subject = redis.set.await_args.args
        assert key.startswith(SESSION_PREFIX) and subject == "officer-subject"
        redis.get.return_value = subject
        assert client.get("/api/v1/me").json()["roles"] == ["officer"]
        assert client.post("/api/v1/auth/logout").status_code == 403
        assert client.post("/api/v1/auth/logout", headers={"Origin": access.origin}).status_code == 204
        redis.delete.assert_awaited_once_with(key)


def test_rain_preserves_zero_and_omits_incomplete_or_mixed_cycle_windows():
    hour = lambda h: datetime(2026, 12, 21, h, tzinfo=UTC)
    def item(samples, cycle=None):
        return {"status": "SILVER", "basin_version": "v", "model_run_time": cycle,
                "windows": [{"window_start": hour(h - 1).isoformat(), "window_end": hour(h).isoformat(),
                             "value_mm": value, "coverage": 0.9} for h, value in samples]}

    data = {"a": {"gsmap_now": item([(1, 0), (2, 0), (3, 0)])},
            "b": {"gsmap_now": item([(1, 1), (3, 4)])}, "c": {"pdir_now": item([(1, 1), (2, 2), (3, 3)])}}
    result = rain_surface(data, ("gsmap_now", "pdir_now"), hour(3), 3, forecast=False, now=hour(4))
    assert result["values"] == {"a": 0} and result["coverage"] == {"a": 0.9}
    assert result["window_start"] == hour(0).isoformat()
    assert rain_surface(data, ("gsmap_now",), hour(4), 1, forecast=False, now=hour(4)) is None
