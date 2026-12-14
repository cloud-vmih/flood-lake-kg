import json
from datetime import UTC, datetime, timedelta

from flashflood_data.live.state import cache_forecast, cache_group, current_notification

NOW = datetime(2026, 12, 13, 9, tzinfo=UTC)


def _result(end, status="PASS"):
    return {
        "receipt": {
            "scope_id": "pilot", "source_id": "tomorrow_io", "product": "precipitation_1min",
            "location_id": "point", "forecast_revision_id": "a" * 64,
            "event_id": "b" * 64, "object_id": "c" * 64,
            "retrieved_at": NOW.isoformat(), "issued_at": None,
            "window_start": NOW.isoformat(), "window_end": end.isoformat(),
        },
        "forecast": [{"quality_status": status, "valid_end": end.isoformat()}],
    }


def test_cache_uses_original_retrieval_to_compute_expiry():
    calls = []
    result = _result(NOW + timedelta(hours=1))
    handled = cache_forecast(result, run_script=lambda *args: calls.append(args) or "CACHED",
                             now=NOW + timedelta(minutes=5), max_age_seconds=1200)
    assert handled == "CACHED"
    _, keys, args = calls[0]
    assert keys[1] == f'{cache_group("pilot", "precipitation_1min", "point")}:latest'
    end = NOW + timedelta(minutes=20)
    assert int(args[0]) == int(end.timestamp() * 1000)
    assert json.loads(args[2])["expires_at"] == end.isoformat()


def test_expired_and_missing_forecasts_leave_cache_untouched():
    def unexpected(*args):
        raise AssertionError("invalid forecast attempted a Redis write")

    assert cache_forecast(_result(NOW), run_script=unexpected, now=NOW,
                          max_age_seconds=1200) == "EXPIRED"
    assert cache_forecast(_result(NOW + timedelta(minutes=1), status="NO_DATA"),
                          run_script=unexpected, now=NOW, max_age_seconds=1200) == "NO_DATA"


def test_notification_replay_requires_same_current_revision():
    result = _result(NOW + timedelta(hours=1))
    redis = {}

    def persist(_script, keys, args):
        redis[keys[0]] = args[2]
        redis[keys[1]] = args[3]
        return "CACHED"

    cache_forecast(result, run_script=persist, now=NOW, max_age_seconds=60)
    assert current_notification(result, get_value=redis.get, now=NOW)["event_id"] == "b" * 64
    result["receipt"]["event_id"] = "d" * 64
    assert current_notification(result, get_value=redis.get, now=NOW) is None
    result["receipt"]["event_id"] = "b" * 64
    assert current_notification(result, get_value=redis.get, now=NOW + timedelta(minutes=1)) is None
