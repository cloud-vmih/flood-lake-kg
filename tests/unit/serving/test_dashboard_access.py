import asyncio
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient
from starlette.responses import Response

from flashflood_data.serving.access import COOKIE, SCOPE, SESSION_PREFIX, Access
from flashflood_data.serving.app import create_app
from flashflood_data.serving.rain import rain_map, rain_surface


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
        app.state.session_redis = AsyncMock()
        app.state.session_redis.get.side_effect = lambda key: {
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
        assert client.get("/api/v1/replays/run/basins/1/forecast").status_code == 403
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
        app.state.grid_redis = AsyncMock()
        redis = app.state.session_redis = AsyncMock()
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
        app.state.grid_redis.get.assert_not_awaited()
        app.state.grid_redis.set.assert_not_awaited()


def test_dashboard_uses_separate_weather_and_login_redis_when_configured(monkeypatch):
    monkeypatch.setenv("DASHBOARD_REDIS_URL", "redis://weather:6379/0")
    monkeypatch.setenv("DASHBOARD_SESSION_REDIS_URL", "redis://sessions:6379/0")
    weather, sessions = AsyncMock(), AsyncMock()
    create = Mock(side_effect=[weather, sessions])
    monkeypatch.setattr("flashflood_data.serving.app.Redis.from_url", create)
    app = create_app(Mock())
    with TestClient(app):
        assert app.state.grid_redis is weather
        assert app.state.session_redis is sessions
    assert [call.args[0] for call in create.call_args_list] == ["redis://weather:6379/0", "redis://sessions:6379/0"]
    weather.aclose.assert_awaited_once()
    sessions.aclose.assert_awaited_once()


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


def test_replay_uses_silver_for_an_unpublished_window_but_preserves_gold_zero(monkeypatch):
    start = datetime(2025, 7, 26, 18, tzinfo=UTC)
    end = start.replace(hour=19)
    release = SimpleNamespace(scope_id=SCOPE, run_mode="retrospective", basin_version="v",
                              target=lambda _: end)
    repository = Mock()
    repository.get.return_value = release
    repository.basin_rainfall.return_value = []
    request = SimpleNamespace(app=SimpleNamespace(state=object()))
    series = {"status": "SILVER", "basin_version": "v", "model_run_time": None,
              "windows": [{"window_start": start.isoformat(), "window_end": end.isoformat(),
                           "value_mm": 8, "coverage": 1}]}
    readings = AsyncMock(return_value=({"a": {"era5_rain": series}, "b": {}}, 51))
    monkeypatch.setattr("flashflood_data.serving.rain._historical_interval", readings, raising=False)

    args = (request, Response(), repository, SCOPE)
    result = asyncio.run(rain_map(*args, target_time=end, window_hours=1, release_id="history"))
    assert result["source"] == "era5_rain" and result["values"] == {"a": 8}
    assert result["silver_snapshot_id"] == "51"
    assert result["quality"] == "PARTIAL"
    readings.assert_awaited_once_with(
        repository, request.app.state, SCOPE, end, hours=1, release=release,
        products=("gsmap_standard", "era5_rain"), observed_only=True,
    )

    repository.basin_rainfall.return_value = [{"basin_id": "a", "rainfall_mm": 0}]
    result = asyncio.run(rain_map(*args, target_time=end, window_hours=1, release_id="history"))
    assert result["source"] == "published_assessment" and result["values"] == {"a": 0}
    readings.assert_awaited_once()
