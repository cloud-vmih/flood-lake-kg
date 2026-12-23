import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")

from fastapi import FastAPI
from fastapi.testclient import TestClient

from flashflood_data.serving.impact.api import get_repository
from flashflood_data.serving.live.threshold_trial import (
    load_reference,
    rainfall_excess_decision,
    read_trial,
    router,
)

BASIN = "4121027490"
TARGET = datetime(2027, 7, 26, 15, tzinfo=UTC)
HOUR = timedelta(hours=1)
CUTOFF = TARGET + timedelta(minutes=15)


def reading(reference, *, signal, end, value, cycle=None, available=None):
    source, product, grid = reference["profiles"][signal]
    return {
        "basin_id": BASIN, "basin_version": reference["basin_version"],
        "source_id": source, "source_product": product, "source_grid_version": grid,
        "variable": "surface_runoff" if cycle else "precipitation",
        "window_start": (end - HOUR).isoformat(), "window_end": end.isoformat(),
        "valid_time": end.isoformat(), "available_at": (available or cutoff_for(end)).isoformat(),
        "model_run_time": cycle.isoformat() if cycle else None,
        "source_revision": 0, "source_cycle_id": "gfs-cycle" if cycle else "observed",
        "business_key_hash": str(end), "source_slice_id": str(end), "quality_flags_json": "{}",
        "value": value, "valid_coverage_fraction": 1.0, "unit": "mm",
        "value_kind": "interval_sum", "vertical_level": "surface",
    }


def cutoff_for(end):
    return end + timedelta(minutes=5)


class Reader:
    def __init__(self, reference, *, other_grid=False):
        self.reference = reference
        self.other_grid = other_grid

    def query(self, sql, *, max_rows):
        assert "INSERT" not in sql
        if "meta.table_snapshot_ref" in sql:
            return [{"iceberg_snapshot_id": "124"}]
        if "silver.basin_curve_number" in sql:
            return [{
                "cn_build_version": self.reference["cn_build_version"], "cn_ii": 90.0,
                "cn_coverage_fraction": 1.0, "cn_quality_status": "passed",
            }]
        assert "gauge_now_v8" not in sql
        assert "pdir_now" in sql
        assert "FOR VERSION AS OF 124" in sql and CUTOFF.isoformat() in sql
        rain = [
            reading(self.reference, signal="rain_3h_mm", end=TARGET - i * HOUR, value=0 if i >= 4 else 12)
            for i in range(13)
        ]
        if self.other_grid:
            rain[0]["source_grid_version"] = "different-grid"
        runoff = [
            reading(self.reference, signal="runoff_3h_mm", end=TARGET - i * HOUR, value=0.05,
                    cycle=TARGET - 6 * HOUR, available=TARGET - 2 * HOUR)
            for i in range(3)
        ]
        return [*rain, *runoff]


def test_live_trial_compares_both_policies_on_same_inputs():
    reference = load_reference()
    result = read_trial(Reader(reference), reference, reference["scope_id"], BASIN, CUTOFF + timedelta(minutes=13))
    assert result["status"] == "EXPERIMENTAL"
    assert result["as_of_time"] == CUTOFF.isoformat()
    assert result["rainfall"]["3"]["exceeds"] is True
    assert result["excess"]["exceeds"] is True
    assert result["runoff"]["exceeds"] is False
    assert result["priority_level"] == "MONITOR"
    assert result["rainfall_excess_policy"] == {
        "priority_level": "PRIORITY_REVIEW",
        "policy_data_status": "OK",
    }


@pytest.mark.parametrize(("rain", "excess", "level", "status"), [
    ((True, None, False), True, "PRIORITY_REVIEW", "OK"),
    ((True, True, True), False, "MONITOR", "OK"),
    ((False, False, False), False, "NOT_FLAGGED", "OK"),
    ((False, None, False), True, "MONITOR", "PARTIAL"),
    ((False, False, False), None, None, "PARTIAL"),
    ((None, None, None), None, None, "NO_DATA"),
])
def test_rain_windows_count_as_one_signal_and_unknown_windows_do_not_count_as_dry(rain, excess, level, status):
    assert rainfall_excess_decision(dict(zip(("1", "3", "6"), rain, strict=True)), excess) == {
        "priority_level": level,
        "policy_data_status": status,
    }


def test_live_trial_retains_values_when_the_rain_profile_changes():
    reference = load_reference()
    result = read_trial(Reader(reference, other_grid=True), reference, reference["scope_id"], BASIN, CUTOFF)
    assert result["rainfall"]["3"] == {"value_mm": 36, "threshold_mm": None, "exceeds": None}
    assert result["excess"]["value_mm"] > 0
    assert result["excess"]["threshold_mm"] is None
    assert result["policy_data_status"] == "PARTIAL"
    assert result["rainfall_excess_policy"]["policy_data_status"] == "NO_DATA"


def test_trial_is_opt_in_and_outside_season_does_not_query_weather(monkeypatch):
    api = FastAPI()
    api.include_router(router)
    api.dependency_overrides[get_repository] = lambda: SimpleNamespace(trino=None)
    reference = load_reference()
    params = {"scope_id": reference["scope_id"], "basin_id": BASIN}
    monkeypatch.delenv("DASHBOARD_LIVE_TRIAL_ENABLED", raising=False)
    assert TestClient(api).get("/api/v1/live/threshold-trial", params=params).json() == {"status": "DISABLED"}
    now = datetime(2027, 1, 10, 12, tzinfo=UTC)
    assert read_trial(None, reference, reference["scope_id"], BASIN, now) == {"status": "OUT_OF_SEASON"}


def test_route_projects_provisional_result_for_only_the_requested_basin(monkeypatch):
    class Clock(datetime):
        @classmethod
        def now(cls, tz):
            return CUTOFF.astimezone(tz)

    reference = load_reference()
    payload = {
        "status": "EXPERIMENTAL", "publication": "PROVISIONAL",
        "threshold_version": reference["version"], "basin_version": reference["basin_version"],
        "reference_set_id": "fixture-reference-set",
        "target_time": TARGET.isoformat(), "revision": "v1", "stream_inputs": ["raw"],
        "basins": {BASIN: {"upstream": [], "confidence": "COMPLETE"}, "other": {"upstream": []}},
    }

    async def get(_):
        return json.dumps(payload)

    api = FastAPI()
    api.include_router(router)
    api.dependency_overrides[get_repository] = lambda: SimpleNamespace(trino=None)
    api.state.grid_redis = SimpleNamespace(get=get)
    monkeypatch.setenv("DASHBOARD_LIVE_TRIAL_ENABLED", "true")
    monkeypatch.setenv("LIVE_PDIR_REFERENCE_SET_ID", payload["reference_set_id"])
    monkeypatch.setattr("flashflood_data.serving.live.threshold_trial.datetime", Clock)
    result = TestClient(api).get("/api/v1/live/threshold-trial", params={
        "scope_id": reference["scope_id"], "basin_id": BASIN,
    })
    assert result.headers["Cache-Control"] == "no-store"
    assert result.json() == {
        **{field: value for field, value in payload.items() if field not in {"basins", "stream_inputs"}},
        "basin_id": BASIN, "upstream": [], "confidence": "COMPLETE",
    }
