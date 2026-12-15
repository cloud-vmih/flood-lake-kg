import json
from datetime import UTC, datetime

import httpx
import pytest

from flashflood_data.pipelines.silver_weather.openweather import (
    MonitoringPoint,
    aggregate_minute_forecasts,
)
from flashflood_data.pipelines.weather_ingest.tomorrow import (
    TomorrowCapture,
    fetch_minute_timeline,
)


def _capture(intervals, request_id="poll-1"):
    raw = json.dumps({"data": {"timelines": [{"timestep": "1m", "intervals": intervals}]}})
    return TomorrowCapture(raw.encode(), "sonla-pilot-01", request_id, datetime.now(UTC))


def test_normalize_and_distinguish_zero_from_missing():
    intervals = [
        {"startTime": "2026-12-13T09:38:00Z", "values": {"rainIntensity": 0}},
        {"startTime": "2026-12-13T09:39:00Z", "values": {"precipitationProbability": 25}},
        {"startTime": "2026-12-13T09:40:00Z", "values": {"rainIntensity": 6}},
    ]
    rows = _capture(intervals).parse()
    repeated = _capture(intervals[::-1], "poll-2").parse()
    assert [row["rainfall_mm"] for row in rows] == [0, None, 0.1]
    assert [row["quality_status"] for row in rows] == ["PASS", "NO_DATA", "PASS"]
    assert rows[1]["precipitation_probability_pct"] == 25
    assert rows[0]["forecast_revision_id"] == repeated[0]["forecast_revision_id"]
    assert rows[0]["object_id"] != repeated[0]["object_id"]


def test_duplicate_interval_rejected():
    interval = {"startTime": "2026-12-13T09:38:00Z", "values": {"rainIntensity": 0}}
    with pytest.raises(ValueError, match="duplicate"):
        _capture([interval, interval]).parse()


def test_basin_minute_rain_from_two_tomorrow_points():
    start = datetime(2026, 12, 13, 9, 38, tzinfo=UTC)
    end = datetime(2026, 12, 13, 9, 40, tzinfo=UTC)
    second_minute = "2026-12-13T09:39:00Z"
    captures = []
    points = []
    for location, weight, rate, next_values in (
        ("test-point-a", 0.25, 6, {"rainIntensity": 0}),
        ("test-point-b", 0.75, 18, {}),
    ):
        intervals = [
            {"startTime": start.isoformat(), "values": {"rainIntensity": rate}},
            {"startTime": second_minute, "values": next_values},
        ]
        payload = json.dumps({"data": {"timelines": [{"timestep": "1m", "intervals": intervals}]}})
        captures.append(TomorrowCapture(payload.encode(), location, location, start).parse())
        points.append(MonitoringPoint(
            basin_id="test-basin", basin_version="test-v1", sampling_version="test-v1",
            location_id=location, latitude=21.56, longitude=103.60, weight=weight,
        ))

    complete, partial = aggregate_minute_forecasts(
        captures, points, as_of=start, valid_start=start, valid_end=end, min_coverage=0.75,
    )
    assert complete["rain_rate_mm_h"] == 15
    assert complete["rainfall_mm"] == 0.25
    assert complete["point_coverage_fraction"] == 1
    assert complete["quality_status"] == "PASS"
    assert {ref["location_id"] for ref in complete["forecast_revision_refs"]} == {
        "test-point-a", "test-point-b",
    }
    assert partial["point_coverage_fraction"] == 0.25
    assert partial["quality_status"] == "PARTIAL"
    assert partial["rainfall_mm"] is None


def test_fetch_requests_one_minute_timesteps_without_key_in_url():
    def handle(request):
        assert request.method == "POST"
        assert str(request.url) == "https://api.tomorrow.io/v4/timelines"
        assert request.headers["apikey"] == "test-key"
        body = json.loads(request.content)
        assert body["timesteps"] == ["1m"]
        assert body["fields"] == ["rainIntensity", "precipitationProbability"]
        assert body["location"] == [21.56318, 103.602509]
        return httpx.Response(200, json={"credential": "test-key", "data": {}})

    with httpx.Client(transport=httpx.MockTransport(handle)) as client:
        raw = fetch_minute_timeline(
            client, api_key="test-key", latitude=21.56318, longitude=103.602509,
            start=datetime(2026, 12, 13, 9, 38, tzinfo=UTC),
        )
    assert json.loads(raw)["credential"] == "REDACTED"
