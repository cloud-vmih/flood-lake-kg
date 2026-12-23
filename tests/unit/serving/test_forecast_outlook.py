from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from flashflood_data.serving.live.forecast_outlook import ifs_outlook, point_outlook

START = datetime(2026, 7, 27, 3, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
REFERENCE = {
    "scope_id": "son-la",
    "basin_version": "v1",
    "months": [6, 7, 8, 9],
    "minimum_weather_coverage": 0.8,
    "version": "ref-v1",
    "thresholds": {"above": {"rain_1h_mm": 12}, "below": {"rain_1h_mm": 12}},
}


def test_ifs_only_flags_covered_basins_from_the_forecast_cycle():
    surface = {
        "window_start": START.isoformat(), "window_end": (START + 60 * MINUTE).isoformat(),
        "model_run_time": (START - MINUTE).isoformat(), "basin_version": "v1",
        "values": {"above": 12, "below": 0, "outside": 15},
        "coverage": {"above": 0.8, "below": 0.92, "outside": 0.4},
    }
    result = ifs_outlook(surface, REFERENCE, "son-la", 1, START)
    assert result["basins"]["above"] == {"status": "EXPERIMENTAL", "threshold_mm": 12, "exceeds": True}
    assert result["basins"]["below"]["exceeds"] is False
    assert result["basins"]["outside"]["status"] == "INSUFFICIENT_COVERAGE"
    surface["model_run_time"] = (START + MINUTE).isoformat()
    result = ifs_outlook(surface, REFERENCE, "son-la", 1, START)
    assert result["status"] == "NO_FORECAST_CYCLE"
    assert result["basins"]["above"]["exceeds"] is None


@pytest.mark.parametrize(("version", "offset", "expected"), [
    ("v1", 0, "EXPERIMENTAL"),
    ("v1", 90, "OUT_OF_SEASON"),
    ("old", 0, "BASIN_VERSION_MISMATCH"),
])
def test_point_converts_one_hour_without_applying_wrong_season_or_basin(version, offset, expected):
    start = START + timedelta(days=offset)
    rows = [{
        "valid_start": (start + index * MINUTE).isoformat(),
        "valid_end": (start + (index + 1) * MINUTE).isoformat(),
        "rainfall_mm": 0.2,
        "quality_status": "PASS",
    } for index in range(60)]
    snapshot = {"window_start": start.isoformat(), "forecast": rows}
    point = SimpleNamespace(basin_id="above", basin_version=version)
    result = point_outlook(snapshot, point, REFERENCE, start)
    assert result["status"] == expected
    assert result["rainfall_mm"] == 12
    assert result["exceeds"] is (True if expected == "EXPERIMENTAL" else None)
    rows[20]["rainfall_mm"] = None
    incomplete = point_outlook(snapshot, point, REFERENCE, start)
    assert incomplete["rainfall_mm"] is None
    assert incomplete["valid_minutes"] == 59
    assert incomplete["exceeds"] is None
