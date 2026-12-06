import json
from datetime import UTC, datetime, timedelta

from flashflood_data.pipelines.silver_weather.incremental_runtime import (
    incremental_weather_requests,
)
from flashflood_data.pipelines.silver_weather.pipeline import WEATHER_INPUTS
from flashflood_data.pipelines.weather_ingest.changes import make_bronze_changes
from flashflood_data.shared.spark.models import PinnedSnapshot


def test_incremental_request_carries_only_published_window_and_stable_identity():
    end = datetime(2026, 12, 2, 3, 30, tzinfo=UTC)
    (change,) = make_bronze_changes(
        {"status": "succeeded", "snapshot_id": 100, "pipeline_run_id": "bronze-1", "object_ids": ["a"]},
        [{
            "source_id": "gsmap", "source_product": "gauge_now_v8", "object_id": "a",
            "source_grid_version": "v1", "spatial_scope_id": "sonla", "model_run_time": None,
            "source_cycle_id": "20261202T0230Z", "valid_time": end, "window_end": end,
            "window_start": end - timedelta(hours=1), "variable": "precipitation",
            "vertical_level": "surface", "available_at": end,
        }],
        end,
    )
    snapshots = tuple(PinnedSnapshot(table, 101) for table in WEATHER_INPUTS)
    (request,) = incremental_weather_requests(change, snapshots, "test-config")
    scope = json.loads(request.arguments[-1].split("=", 1)[1])

    assert request == incremental_weather_requests(change, tuple(reversed(snapshots)), "test-config")[0]
    assert request.pipeline == "silver_weather_incremental"
    assert scope["batch_month"] == "2026-12"
    assert len(scope["groups"]) == 1
    assert scope["groups"][0]["valid_time"] == "2026-12-02T03:30:00Z"
