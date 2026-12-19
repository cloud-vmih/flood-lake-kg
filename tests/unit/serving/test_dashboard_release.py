from datetime import UTC, datetime

import pytest

pytest.importorskip("fastapi")

from fastapi import FastAPI
from fastapi.testclient import TestClient

from flashflood_data.serving.impact.api import (
    basin_detail,
    basin_map,
    get_repository,
    latest_release,
    router,
)
from flashflood_data.serving.impact.repository import ReleaseRepository, UnknownRelease

RELEASE = {
    "release_id": "risk-release-a",
    "scope_id": "basins-sonla",
    "run_mode": "retrospective",
    "product_view": "CURRENT",
    "generation": 1,
    "target_times": ["2025-07-26T19:00:00Z"],
    "as_of_time": "2025-08-01T00:00:00Z",
    "road_status_time": "2025-07-26T19:00:00Z",
    "published_at": "2025-08-01T00:00:00Z",
    "freshness_deadline": "2025-07-26T21:00:00Z",
    "assessment_set_ids": ["assessment-a"],
    "basin_version": "basin-v1",
    "graph_version": "graph-v1",
    "road_version": "road-v1",
    "routing_aoi_version": "aoi-v1",
    "routing_profile_version": "profile-v1",
    "access_build_version": "access-v1",
    "routing_policy_id": "policy-v1",
    "input_snapshot_refs": (
        '[{"table_name":"silver.dim_basin","iceberg_snapshot_id":101},'
        '{"table_name":"gold.basin_flood_assessment","iceberg_snapshot_id":102}]'
    ),
    "output_snapshot_refs": '[{"table_name":"gold.basin_impact","iceberg_snapshot_id":201}]',
    "coverage_summary": "{}",
}


class Reader:
    def __init__(self):
        self.latest = RELEASE

    def query(self, sql, *, max_rows):
        if "risk_release_manifest" in sql:
            assert "status = 'PUBLISHED'" in sql
            if "release_id = 'risk-release-a'" in sql:
                return [RELEASE]
            if "run_mode = 'operational'" in sql:
                return []
            assert "array_max(target_times) DESC, generation DESC" in sql
            return [self.latest]
        if "silver.dim_basin" in sql:
            assert "silver.dim_basin FOR VERSION AS OF 101" in sql
            assert "gold.basin_impact FOR VERSION AS OF 201" in sql
            assert "i.release_id = 'risk-release-a'" in sql
            return [{
                "basin_id": "123", "geometry_json": '{"type":"Polygon","coordinates":[]}',
                "crs": "EPSG:4326", "impact_status": "UNKNOWN",
            }]
        if "gold.basin_impact" in sql:
            assert "FOR VERSION AS OF 201" in sql
            return [{"basin_id": "123", "assessment_id": "a", "coverage_summary": "{}",
                     "evidence_refs": "[]", "impact_status": "UNKNOWN"}]
        if "gold.basin_flood_assessment" in sql:
            assert "FOR VERSION AS OF 102" in sql
            assert "assessment_set_id IN ('assessment-a')" in sql
            return [{"assessment_id": "a", "window_hours": 3}]
        raise AssertionError(sql)


def test_release_change_preserves_a_pinned_basin_map():
    reader = Reader()
    repository = ReleaseRepository(reader)
    assert latest_release(repository, "basins-sonla", "retrospective")["release"]["release_id"] == (
        RELEASE["release_id"]
    )
    reader.latest = {**RELEASE, "release_id": "risk-release-b", "generation": 2}
    assert (
        latest_release(repository, "basins-sonla", "retrospective")["release"]["release_id"]
        == "risk-release-b"
    )
    pinned = {
        "release_id": "risk-release-a",
        "target_time": datetime.fromisoformat("2025-07-27T02:00:00+07:00"),
    }
    data = basin_map(repository, **pinned)
    assert data["release_id"] == "risk-release-a"
    assert data["features"][0]["id"] == "123"
    detail = basin_detail(repository, "123", **pinned)
    assert detail["release_id"] == "risk-release-a"
    assert detail["missing_window_hours"] == [1, 6]


def test_missing_live_release_and_target_are_explicit():
    repository = ReleaseRepository(Reader())
    assert latest_release(repository, "basins-sonla") == {"status": "NO_DATA", "release": None}
    with pytest.raises(UnknownRelease):
        basin_map(repository, "risk-release-a", datetime(2025, 7, 26, 18, tzinfo=UTC))


def test_basin_map_binds_supported_window_from_http_query():
    app = FastAPI()
    app.include_router(router)
    app.dependency_overrides[get_repository] = lambda: ReleaseRepository(Reader())
    client = TestClient(app)
    params = {"release_id": "risk-release-a", "target_time": "2025-07-26T19:00:00Z"}
    for hours in (1, 3, 6):
        response = client.get("/api/v1/map/layers/basins", params={**params, "window_hours": str(hours)})
        assert response.status_code == 200
        assert response.json()["window_hours"] == hours
    assert client.get("/api/v1/map/layers/basins", params={**params, "window_hours": "2"}).status_code == 422


def test_simulation_requires_scoped_release_even_when_id_is_known(monkeypatch):
    sid = "sim-" + "a" * 32
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "true")
    monkeypatch.setenv("LIVE_SIMULATION_GOLD_ENABLED", "true")

    class SimReader:
        def query(self, sql, *, max_rows):
            if "ORDER BY CASE" in sql:
                assert "run_mode IN ('operational', 'retrospective')" in sql
                return []
            if "FOR VERSION AS OF" in sql:
                assert "run_mode = 'retrospective'" in sql
                return []
            if "run_mode = 'simulation'" in sql:
                assert "simulation_id =" in sql
            else:
                assert "run_mode IN ('operational', 'retrospective')" in sql
            return [{**RELEASE, "run_mode": "simulation", "simulation_id": sid}]

    from flashflood_data.serving.trino import ServingUnavailable

    repo = ReleaseRepository(SimReader())
    assert repo.at_hour("scope", datetime.now(UTC)) is None
    with pytest.raises(UnknownRelease):
        repo.get("risk-release-a")
    with pytest.raises(UnknownRelease):
        repo.get_simulation("sim-" + "b" * 32, "risk-release-a")
    with pytest.raises(ServingUnavailable):
        repo.replay_releases({"risk-release-a"}, 123)
    assert repo.get_simulation(sid, "risk-release-a").simulation_id == sid
    monkeypatch.setenv("LIVE_SIMULATION_ENABLED", "false")
    with pytest.raises(UnknownRelease):
        repo.get_simulation(sid, "risk-release-a")
