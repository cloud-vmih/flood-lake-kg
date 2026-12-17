import json
from datetime import UTC, datetime, timedelta

from flashflood_data.live.grid_cache import trial_rain_keys
from flashflood_data.live.threshold_worker import TrialWorker, assess_scope

HOUR = timedelta(hours=1)
TARGET = datetime(2027, 7, 26, 15, tzinfo=UTC)
NOW = TARGET + timedelta(minutes=10)
REF = {
    "scope_id": "scope", "basin_version": "b1", "profiles": {"rain_1h_mm": ["pdir_now", "pdir_now_hourly", "g1"]},
    "months": [6, 7, 8, 9], "dry_gap_hours": 5, "warmup_hours": 48,
    "initial_abstraction_ratio": 0.2, "minimum_weather_coverage": 0.8,
    "version": "threshold-v1", "cn_snapshot": 123,
    "thresholds": {
        basin: {"rain_1h_mm": 8, "rain_3h_mm": 20, "rain_6h_mm": 40, "excess_3h_mm": 2}
        for basin in ("A", "B", "C")
    },
}


def test_upstream_exceedance_is_context_and_missing_excess_is_not_clear():
    rain = {
        basin: {
            TARGET - i * HOUR: {"source_id": "pdir_now", "value": 25 if basin == "A" and i < 2 else 0}
            for i in range(14)
        } for basin in REF["thresholds"]
    }
    result = assess_scope(REF, TARGET, rain, {"A": {"cn_ii": 90}, "B": {"cn_ii": 90}}, {
        "B": ["A"], "C": ["B"],
    })
    assert result["A"]["rainfall_excess_policy"]["priority_level"] == "PRIORITY_REVIEW"
    assert result["B"]["rainfall_excess_policy"]["priority_level"] == "NOT_FLAGGED"
    assert any(hit["basin_id"] == "A" and hit["window_hours"] == 3 for hit in result["B"]["upstream"])
    assert result["C"]["upstream"] == []
    assert result["C"]["rainfall_excess_policy"] == {"priority_level": None, "policy_data_status": "PARTIAL"}


class Cache:
    def __init__(self):
        self.rain = {}
        self.latest = None

    def mget(self, keys):
        return [self.rain.get(key) for key in keys]


def receipt(end, value, *, available=NOW, grid="g1"):
    return {
        "scope_id": "scope", "basin_version": "b1", "source": "pdir_now", "product": "pdir_now_hourly",
        "source_grid_version": grid, "event_id": repr((end, value)), "object_id": "raw",
        "available_at": available.isoformat(), "weight_snapshot_id": "1",
        "windows": [{"variable": "precipitation", "window_end": end.isoformat(),
                     "window_start": (end - HOUR).isoformat(),
                     "basins": {"A": {"value_mm": value, "coverage": 1}}}],
    }


def test_late_rain_recomputes_current_hour_and_profile_and_season_are_enforced(monkeypatch):
    worker = TrialWorker(REF, None, None)
    cache = Cache()

    def retain(redis, document, window, _):
        key = trial_rain_keys("scope", datetime.fromisoformat(window["window_end"]))
        redis.rain[key] = json.dumps(document)

    def publish(redis, document, target, expiry):
        redis.latest = document
        assert target == TARGET and expiry == TARGET + 3 * HOUR
        return "PUBLISHED"

    monkeypatch.setattr("flashflood_data.live.threshold_worker.retain_trial_rain", retain)
    monkeypatch.setattr("flashflood_data.live.threshold_worker.publish_trial", publish)
    monkeypatch.setattr(worker, "_silver_rain", lambda *_: (None, []))
    assert worker.process(cache, receipt(TARGET, 4, grid="other"), now=NOW) == "NO_REFERENCE"
    cn = {"A": {"cn_ii": 90}}
    monkeypatch.setattr(worker, "_curve_numbers", lambda: cn)
    assert worker.process(cache, receipt(TARGET, 4), now=NOW) == "PUBLISHED"
    assert cache.latest["basins"]["A"]["rainfall"]["3"]["exceeds"] is None
    revision = cache.latest["revision"]
    newest_event = cache.latest["source_event_id"]

    late = receipt(TARGET - 2 * HOUR, 24, available=NOW + timedelta(seconds=1))
    assert worker.process(cache, late, now=NOW) == "FUTURE"
    assert cache.latest["revision"] == revision
    assert worker.process(cache, late, now=NOW + timedelta(seconds=1)) == "PUBLISHED"
    assert cache.latest["source_event_id"] == newest_event
    assert cache.latest["revision"] != revision
    assert cache.latest["basins"]["A"]["rainfall"]["3"]["exceeds"] is None

    worker.process(cache, receipt(TARGET - HOUR, 0), now=NOW + timedelta(seconds=2))
    assert cache.latest["basins"]["A"]["rainfall"]["3"]["exceeds"] is True
    assert cache.latest["basins"]["A"]["rainfall_excess_policy"] == {
        "priority_level": "MONITOR", "policy_data_status": "PARTIAL",
    }
    december = TARGET.replace(month=12)
    assert worker.process(cache, receipt(december, 30, available=december), now=december) == "OUT_OF_SEASON"
    assert cache.latest["target_time"] == TARGET.isoformat()
