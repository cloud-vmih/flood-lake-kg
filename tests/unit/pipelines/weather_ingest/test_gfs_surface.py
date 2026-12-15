from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from shapely.geometry import box

from flashflood_data.pipelines.silver_weather.incremental import delta_selectors, plan_delta_scopes
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.grids import (
    GridRegistration,
    build_grid_rows,
    grid_definition_for_provider,
)
from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects
from flashflood_data.pipelines.weather_ingest.providers.gfs_surface import GfsSurfaceProvider

CONFIG = load_weather_config(
    Path(__file__).resolve().parents[4] / "config/pipelines/weather/gfs_surface.yaml"
)


def test_gfs_requests_only_ssrun_range_and_preserves_availability(tmp_path):
    cycle = datetime(2026, 12, 13, 18, tzinfo=UTC)
    stream = CONFIG.streams[0]
    item, = plan_expected_objects(
        source_id=CONFIG.source_id, source_version=CONFIG.source_version, spatial_scope_id="sonla",
        stream=stream, start=cycle, end=cycle + timedelta(hours=6),
    )
    message = b"GRIBtest7777"
    ranges = []

    def handler(request):
        assert "gfs.20261213/18/" in request.url.path
        if request.url.path.endswith(".idx"):
            return httpx.Response(
                200, text="1:0:d:APCP:surface:\n2:20:d:SSRUN:surface:\n3:32:d:WATR:surface:\n",
                headers={"Last-Modified": "Sun, 13 Dec 2026 21:36:51 GMT"},
            )
        ranges.append(request.headers["Range"])
        return httpx.Response(206, content=message, headers={"Content-Range": "bytes 20-31/99"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = GfsSurfaceProvider(stream, client=client).fetch(item, tmp_path)

    assert item.model_run_time == cycle
    assert result.path.read_bytes() == message * 12
    assert ranges == ["bytes=20-31"] * 12
    assert result.available_at == result.retrieved_at
    assert result.available_at.utcoffset() == timedelta(0)
    assert len(result.provider_metadata["archive_index_last_modified_by_lead"]) == 12


def test_gaussian_cells_use_latitude_midpoints_and_stable_native_indices():
    pytest.importorskip("eccodes")
    grid = grid_definition_for_provider("gfs_surface", 0.1171875)
    rows = build_grid_rows(grid, box(103.4, 21.2, 103.6, 21.5), "sonla")
    registration = GridRegistration(
        grid.source_grid_version, "sonla",
        {row["source_grid_id"]: row["cell_index"] for row in rows}, grid,
    )
    assert GridRegistration.from_document(registration.to_document()) == registration
    assert len({row["resolution_y"] for row in rows}) > 1
    assert all(row["cell_index"] == row["row_index"] * 3072 + row["column_index"] for row in rows)


def test_incremental_reads_prior_month_predecessor_from_the_same_gfs_cycle():
    group = {
        "source_id": "gfs_surface", "source_product": "noaa_gfs_surface_flux", "source_grid_version": "g",
        "spatial_scope_id": "s", "source_cycle_id": "20261231T1800Z", "model_run_time": "2026-12-31T18:00:00Z",
        "variable": "surface_runoff", "vertical_level": "surface", "window_start": "2026-12-31T18:00:00Z",
        "window_end": "2027-01-01T00:00:00Z", "valid_time": "2027-01-01T00:00:00Z",
    }
    scope = plan_delta_scopes([group])["2027-01"]
    dependency, = [item for item in delta_selectors(scope) if not item["is_output"]]
    assert dependency["valid_time"] == "2026-12-31T23:00:00Z"
    assert dependency["window_start"] == group["window_start"]
    assert dependency["model_run_time"] == group["model_run_time"]
