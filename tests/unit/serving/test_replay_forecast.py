from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient

from flashflood_data.serving.access import SCOPE, Access
from flashflood_data.serving.app import create_app
from flashflood_data.serving.replay import api, forecast

HOUR = timedelta(hours=1)
TARGET = datetime(2025, 7, 26, 20, tzinfo=UTC)
BASIN = "4121025390"
REFERENCE = {
    "scope_id": SCOPE,
    "basin_version": "baseline",
    "version": "trial",
    "months": [7],
    "minimum_weather_coverage": 0.8,
    "profiles": {"runoff_3h_mm": ["gfs_surface", "noaa_gfs_surface_flux", "gfs-grid"]},
    "thresholds": {BASIN: {"rain_3h_mm": 12, "runoff_3h_mm": 0.25}},
}


def _intervals(source, cycle, recorded, revision, value, *, ends=(18, 19, 20)):
    return [
        {
            "source_id": "gfs_surface" if source == "gfs" else "ifs_openmeteo",
            "source_product": "noaa_gfs_surface_flux" if source == "gfs" else "ecmwf_ifs",
            "model_run_time": TARGET.replace(hour=cycle).isoformat(),
            "available_at": recorded.isoformat(),
            "window_end": TARGET.replace(hour=end).isoformat(),
            "source_cycle_id": f"{source}-{cycle}",
            "source_grid_version": source + "-grid",
            "source_slice_id": f"{source}-{cycle}-{end}-{revision}",
            "source_revision": revision,
            "value": value,
            "valid_coverage_fraction": 0.9,
        }
        for end in ends
    ]


def test_forecast_route_replays_cutoffs_and_uses_the_pinned_kg(monkeypatch):
    timeline = {
        "run": {
            "replay_run_id": "replay-a",
            "spatial_scope_id": SCOPE,
            "exposure_context": {
                "scope_id": SCOPE,
                "basin_version": "baseline",
                "graph_version": "graph-2025",
            },
        },
        "slots": [
            {"slot_index": index, "slot_time": (TARGET + index * HOUR).isoformat()}
            for index in range(2)
        ],
    }
    readings = [
        *_intervals("gfs", 12, TARGET.replace(hour=16), 1, 0.1),
        *_intervals("gfs", 12, TARGET.replace(hour=18), 2, 0.3, ends=(18, 19)),
        *_intervals("ifs", 6, TARGET.replace(year=2026), 1, 6),
        *_intervals("ifs", 6, TARGET.replace(year=2026) + HOUR, 2, 60),
        *_intervals("ifs", 12, TARGET.replace(year=2026), 3, 70),
    ]

    def query(sql, *, max_rows):
        if "table_snapshot_ref" in sql:
            assert "role='output'" in sql or "role = 'output'" in sql
            assert "succeeded_with_warning" in sql
            return [{"iceberg_snapshot_id": 991}]
        assert "FOR VERSION AS OF 991" in sql
        assert "basin_version='baseline'" in sql and f"basin_id='{BASIN}'" in sql
        return readings

    def pinned_timeline(_repository, replay_id):
        assert replay_id == "replay-a"
        return timeline

    reader = Mock(query=Mock(side_effect=query))
    monkeypatch.setattr(api, "replay_timeline", pinned_timeline)
    monkeypatch.setattr(forecast, "reference_data", lambda: REFERENCE)
    app = create_app(reader, access=Access(SCOPE, "http://127.0.0.1", preview=True))
    with TestClient(app, base_url="http://127.0.0.1") as client:
        graph = app.state.kg_driver = Mock()
        graph.execute_query.return_value = ([{"facilities": 2, "road_edges": 17}], None, None)
        url = f"/api/v1/replays/replay-a/basins/{BASIN}/forecast"
        response = client.get(url)
        assert response.status_code == 200
        recorded = response.json()
        assert recorded["weather_snapshot_id"] == "991"
        assert recorded["slots"][0]["cutoff"] == TARGET.replace(hour=17).isoformat()
        assert recorded["slots"][0]["ifs"] is None
        gfs = recorded["slots"][0]["gfs"]
        assert gfs["value_mm"] == pytest.approx(0.3)
        assert gfs["exceeds"] and gfs["availability_basis"] == "recorded"
        assert recorded["slots"][1]["gfs"] is None
        assert recorded["kg"] == {
            "status": "OK",
            "graph_version": "graph-2025",
            "facilities": 2,
            "road_edges": 17,
        }
        assert graph.execute_query.call_args.kwargs["version"] == "graph-2025"
        assert graph.execute_query.call_args.kwargs["scope"] == SCOPE

        result = client.get(url, params={"availability": "estimated", "snapshot_id": "991"}).json()
        ifs = result["slots"][0]["ifs"]
        assert ifs["value_mm"] == 18
        assert ifs["exceeds"] and ifs["availability_basis"] == "estimated"
        assert ifs["available_at"] == TARGET.replace(hour=13).isoformat()
        assert ifs["recorded_available_at"] == TARGET.replace(year=2026).isoformat()
        assert client.get(url, params={"lead_hours": "0"}).status_code == 422


def test_gfs_threshold_requires_its_grid_and_three_hour_window():
    rows = _intervals("gfs", 12, TARGET.replace(hour=16), 1, 0.1)
    for row in rows:
        row["source_grid_version"] = "other-grid"
    reading = forecast._forecast(
        forecast._cycles(rows, 0.8),
        "gfs",
        TARGET,
        3,
        TARGET - 3 * HOUR,
        "recorded",
        REFERENCE,
        BASIN,
        {"scope_id": SCOPE, "basin_version": "baseline"},
    )
    assert reading["value_mm"] == pytest.approx(0.3)
    assert reading["status"] == "NO_REFERENCE" and reading["exceeds"] is None
