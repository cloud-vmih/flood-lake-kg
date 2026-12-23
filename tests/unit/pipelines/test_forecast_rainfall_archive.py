from datetime import UTC, datetime, timedelta

from flashflood_data.pipelines.forecast_outlook import _digest, _rows_ifs


def test_archive_keeps_forecast_cycles_separate_and_uses_available_at():
    start = datetime(2026, 7, 1, tzinfo=UTC)
    hour = timedelta(hours=1)
    reference = {"scope_id": "sonla", "basin_version": "v1", "months": [7],
                 "minimum_weather_coverage": 0.8,
                 "thresholds": {"a": {"rain_1h_mm": 5, "rain_3h_mm": 14}}}

    def row(i, cycle, value=5):
        return {
            "basin_id": "a", "window_end": (start + i * hour).isoformat(),
            "model_run_time": cycle.isoformat(), "available_at": (cycle + timedelta(minutes=25)).isoformat(),
            "value": value, "source_revision": 1, "source_slice_id": str(i),
            "valid_coverage_fraction": 0.9,
        }

    readings = [row(i, start) for i in (1, 2, 3)] + [row(3, start + hour, 20)]
    results = list(_rows_ifs(readings, reference))
    hour_three = [r for r in results if r["window_hours"] == 3]
    assert len(hour_three) == 1
    assert hour_three[0]["rainfall_mm"] == 15
    assert hour_three[0]["exceeds"] is True
    assert hour_three[0]["available_at"] == start + timedelta(minutes=25)
    assert len({_digest(row) for row in results}) == len(results)
    assert {_digest(row) for row in _rows_ifs(reversed(readings), reference)} == {_digest(row) for row in results}
