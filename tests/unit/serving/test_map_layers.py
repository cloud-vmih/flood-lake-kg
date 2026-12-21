import json
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("redis")

from flashflood_data.serving.impact.api import facilities_map, moisture_map
from flashflood_data.serving.live.grid import map_window


def sample(source, hour, value, cycle=None):
    return {
        "source": source,
        "status": "SILVER",
        "model_run_time": cycle,
        "basin_version": "v1",
        "windows": [
            {
                "window_start": f"2026-12-15T{hour - 1:02}:00:00Z",
                "window_end": f"2026-12-15T{hour:02}:00:00Z",
                "value_mm": value,
            }
        ],
    }


def test_map_does_not_patch_holes_with_other_times_or_sources():
    readings = {
        "A": {"gsmap_now": sample("gsmap_now", 9, 0)},
        "B": {"pdir_now": sample("pdir_now", 9, 3), "gsmap_now": sample("gsmap_now", 8, 2)},
    }
    result = map_window(readings, "rain", None)
    assert result["source"] == "gsmap_now" and result["values"] == {"A": 0}
    assert map_window(readings, "pdir_now", None)["values"] == {"B": 3}


def test_forecast_map_one_cycle_and_exact_target():
    readings = {
        "A": {"gfs_surface": sample("gfs_surface", 9, 4, "2026-12-15T06:00:00Z")},
        "B": {"gfs_surface": sample("gfs_surface", 9, 3, "2026-12-15T00:00:00Z")},
    }
    target = datetime(2026, 12, 15, 9, tzinfo=UTC)
    assert map_window(readings, "gfs_surface", target)["values"] == {"A": 4}
    assert map_window(readings, "gfs_surface", target.replace(hour=10))["values"] == {}


def test_facility_layer_pins_snapshot_and_includes_unassigned_infrastructure():
    def query(sql, max_rows):
        assert (
            "dim_facility FOR VERSION AS OF 33" in sql
            and "facility_basin FOR VERSION AS OF 44" in sql
        )
        return [
            {
                "name": None,
                "facility_type": "healthcare",
                "facility_id": "id",
                "basins": None,
                "geometry_json": json.dumps({"type": "Point", "coordinates": [104, 21]}),
                "lon": 104,
                "lat": 21,
            }
        ]

    repo = SimpleNamespace(
        get=lambda id: SimpleNamespace(
            snapshot=lambda name: {"silver.dim_facility": 33, "silver.facility_basin": 44}[name]
        ),
        basin_scope=lambda *args: {"basin_version": "v1"},
        trino=SimpleNamespace(query=query),
    )
    result = facilities_map(repo, "scope", "release")
    assert result["features"][0]["properties"]["basins"] == []


def test_replay_moisture_is_exactly_at_the_requested_hour():
    target = datetime(2025, 7, 26, 19, tzinfo=UTC)

    def query(sql, max_rows):
        if "table_snapshot_ref" in sql:
            return [{"iceberg_snapshot_id": 52}]
        assert "valid_time = from_iso8601_timestamp" in sql and target.isoformat() in sql
        assert "layer_1" in sql and "m3/m3" in sql
        return []

    repo = SimpleNamespace(
        trino=SimpleNamespace(query=query),
        basin_scope=lambda *args: {"basin_version": "v1", "rows": [{}]},
    )
    assert moisture_map(repo, "scope", target)["values"] == {}


def test_default_forecast_uses_first_upcoming_window_then_last_elapsed():
    product = sample("gfs_surface", 9, 1)
    product["windows"].extend(sample("gfs_surface", 10, 2)["windows"])
    readings = {"A": {"gfs_surface": product}}
    now = datetime(2026, 12, 15, 8, 30, tzinfo=UTC)
    assert map_window(readings, "gfs_surface", None, now=now)["values"] == {"A": 1}
    assert map_window(readings, "gfs_surface", None, now=now.replace(hour=11))["values"] == {"A": 2}
