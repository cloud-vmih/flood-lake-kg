import json
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.silver_tomorrow.evaluation import evaluate
from flashflood_data.pipelines.silver_weather.openweather import MonitoringPoint
from flashflood_data.pipelines.weather_ingest.tomorrow import TomorrowCapture

START = datetime(2026, 12, 14, 9, tzinfo=UTC)
END = START + timedelta(minutes=1)


def _capture(retrieved):
    intervals = [{"startTime": START.isoformat(), "values": {"rainIntensity": 12}}]
    raw = json.dumps({"data": {"timelines": [{"timestep": "1m", "intervals": intervals}]}}).encode()
    return TomorrowCapture(raw, "point", str(retrieved), retrieved).parse()


def test_evaluates_wet_and_missing_observations_by_lead_and_spatial_entity():
    point = MonitoringPoint(
        basin_id="basin", basin_version="v1", sampling_version="points-v1",
        location_id="point", latitude=21, longitude=103, weight=1,
    )
    observations = [
        {"entity_type": "point", "entity_id": "point", "basin_version": "",
         "valid_start": START.isoformat(), "valid_end": END.isoformat(), "rainfall_mm": "0.1"},
        {"entity_type": "basin", "entity_id": "basin", "basin_version": "v2",
         "valid_start": START.isoformat(), "valid_end": END.isoformat(), "rainfall_mm": "0.3"},
    ]
    original = _capture(START - timedelta(minutes=20))
    duplicate = _capture(START + timedelta(minutes=2))
    result = evaluate([duplicate, original], observations, points=[point])
    assert result["forecast_revisions"] == 1
    matched, = [summary for summary in result["metrics"] if summary["entity_type"] == "point"]
    assert matched["lead_from_minutes"] == 15
    assert matched["status"] == "WET_SAMPLES"
    assert matched["mae_mm"] == pytest.approx(0.1)
    assert all(summary["status"] == "NO_MATCH" for summary in result["metrics"]
               if summary["entity_type"] == "basin")
    assert evaluate([duplicate], [])["metrics"] == []


def test_rejects_upsampled_observation_intervals():
    row = {"entity_type": "point", "entity_id": "point", "basin_version": "",
           "valid_start": START.isoformat(), "valid_end": (START + timedelta(hours=1)).isoformat(),
           "rainfall_mm": "12"}
    with pytest.raises(ValueError, match="one-minute"):
        evaluate([], [row])
