import gzip
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import numpy as np
import pytest
from shapely.geometry import box

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.grids import (
    GridDefinition,
    GridRegistration,
    build_grid_rows,
    grid_definition_for_provider,
    require_pdir_scope_coverage,
)
from flashflood_data.pipelines.weather_ingest.parsers import parse_weather_object
from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects
from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime
from flashflood_data.pipelines.weather_ingest.subset import scope_fetched_object
from flashflood_data.shared.contracts import SourceObjectRow

ROOT = Path(__file__).resolve().parents[4]
START = datetime(2026, 12, 5, 23, tzinfo=UTC)


def _config():
    return load_weather_config(ROOT / "config/pipelines/weather/pdir_now.yaml")


def _plan(config, start=START):
    return plan_expected_objects(
        source_id=config.source_id,
        source_version=config.source_version,
        spatial_scope_id="sonla-test",
        stream=config.streams[0],
        start=start,
        end=start + timedelta(hours=1),
    )[0]


def test_provider_uses_window_start_for_utc_year_and_hour(tmp_path):
    from flashflood_data.pipelines.weather_ingest.providers.pdir_now import PdirNowProvider

    config = _config()
    start = datetime(2026, 12, 31, 23, tzinfo=UTC)

    def respond(request):
        assert request.url.path.endswith("/2026/pdirnow1h26123123.bin.gz")
        return httpx.Response(200, content=gzip.compress(b"rain"), headers={"ETag": '"abc"'})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = PdirNowProvider(config.streams[0], client=client).fetch(
            _plan(config, start),
            tmp_path,
        )

    assert result.planned.window.end == datetime(2027, 1, 1, tzinfo=UTC)
    assert gzip.decompress(result.path.read_bytes()) == b"rain"
    assert result.provider_metadata["etag"] == '"abc"'


@pytest.mark.parametrize("status", [404, 429, 503])
def test_provider_distinguishes_a_missing_hour_from_retryable_errors(status, tmp_path):
    from flashflood_data.pipelines.weather_ingest.providers.pdir_now import (
        PdirNowNotPublished,
        PdirNowProvider,
    )

    config = _config()
    transport = httpx.MockTransport(lambda request: httpx.Response(status))
    with (
        httpx.Client(transport=transport) as client,
        pytest.raises(httpx.HTTPStatusError) as error,
    ):
        PdirNowProvider(config.streams[0], client=client).fetch(_plan(config), tmp_path)
    assert isinstance(error.value, PdirNowNotPublished) is (status == 404)
    assert not list(tmp_path.iterdir())


def test_global_grid_matches_chrs_binary_alignment():
    definition = grid_definition_for_provider("pdir_now", 0.04)

    assert (definition.height, definition.width) == (3000, 9000)
    assert (definition.north, definition.west) == (60.0, 0.0)


def test_pdir_grid_rejects_a_missing_boundary_cell():
    scope = box(103.005, 21.005, 103.055, 21.035)
    definition = grid_definition_for_provider("pdir_now", 0.04)
    rows = build_grid_rows(definition, scope, "sonla-test")

    require_pdir_scope_coverage(scope, rows)
    with pytest.raises(ValueError, match="uncovered"):
        require_pdir_scope_coverage(scope, rows[:-1])


@pytest.mark.parametrize("truncated", [False, True])
def test_pdir_scope_and_bronze_preserve_hourly_amount_nodata_and_zero(tmp_path, truncated):
    from flashflood_data.pipelines.weather_ingest.models import FetchedWeatherObject

    config = _config()
    definition = GridDefinition.create(
        source_id="pdir_now",
        resolution_x=0.04,
        resolution_y=0.04,
        north=60.0,
        west=0.0,
        width=4,
        height=2,
    )
    grid = GridRegistration(
        source_grid_version=definition.source_grid_version,
        scope_id="sonla-test",
        cell_index_by_grid_id={"row=1,col=1": 5, "row=0,col=0": 0, "row=0,col=2": 2},
        definition=definition,
    )
    path = tmp_path / "provider.bin.gz"
    values = np.array([1234, 900, -9999, 900, 900, 0, 900, 900], dtype="<i2")
    path.write_bytes(gzip.compress(values[:-1].tobytes() if truncated else values.tobytes()))
    fetched = FetchedWeatherObject(
        planned=_plan(config),
        path=path,
        filename=path.name,
        media_type="application/gzip",
        source_uri="https://example.test/rain",
        retrieved_at=START,
        available_at=START,
    )
    if truncated:
        with pytest.raises(ValueError, match="PDIR"):
            scope_fetched_object(fetched, config, grid)
        return

    scoped = scope_fetched_object(fetched, config, grid)
    plan = fetched.planned
    selection = {
        "window_start": plan.window.start.isoformat(),
        "window_end": plan.window.end.isoformat(),
        "source_cycle_id": plan.source_cycle_id,
        "source_grid_version": grid.source_grid_version,
        "spatial_scope_id": grid.scope_id,
        "cell_count": 3,
    }
    row = SourceObjectRow(
        object_id="obj",
        asset_id=plan.asset_id,
        source_id=plan.source_id,
        source_version=plan.source_version,
        source_type="dynamic",
        product=plan.product,
        object_uri="s3://raw/obj",
        manifest_uri="s3://raw/manifest.json",
        media_type=scoped.media_type,
        size_bytes=scoped.scoped_payload_size_bytes,
        checksum=scoped.scoped_payload_checksum,
        source_uri=fetched.source_uri,
        retrieved_at=START,
        first_seen_at=START,
        ingest_run_id="fixture",
        selection_json=json.dumps(selection),
    )
    (slice_,) = parse_weather_object(
        row, scoped.path, run_id="bronze", parser_version=config.parser_version
    )

    assert slice_["cell_indices"] == [0, 2, 5]
    assert slice_["values"][0] == pytest.approx(12.34)
    assert slice_["values"][1:] == [None, 0.0]
    assert (slice_["unit"], slice_["value_kind"]) == ("mm", "interval_sum")
    assert slice_["valid_time"] == START + timedelta(hours=1)


@pytest.mark.parametrize(
    ("mode", "bounds", "inventory_size", "expected_hours"),
    [
        ("catchup", {}, 24, {"2026-12-15T21:00:00Z", "2026-12-15T22:00:00Z"}),
        (
            "backfill",
            {"requested_start": "2025-07-26T17:00:00Z", "requested_end": "2025-07-26T19:00:00Z"},
            2,
            {"2025-07-26T17:00:00Z", "2025-07-26T18:00:00Z"},
        ),
    ],
)
def test_pdir_plan_uses_recent_catchup_or_explicit_archive_hours(
    monkeypatch, tmp_path, mode, bounds, inventory_size, expected_hours,
):
    config = _config()
    inventory_requests = []

    def available_objects(source_id, *, valid_times, products):
        assert products == ("pdir_now_hourly",)
        inventory_requests.extend(valid_times)
        return ()

    runtime = WeatherRuntime(
        root=ROOT,
        config=config,
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(available_objects=available_objects),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
        config_path=ROOT / "config/pipelines/weather/pdir_now.yaml",
    )
    monkeypatch.setattr(
        "flashflood_data.pipelines.weather_ingest.runtime._aoi_bounds",
        lambda *_: box(103, 20, 105, 22).bounds,
    )
    runtime.assert_no_active_repair_campaign()
    plan = runtime.plan_document(
        {},
        {"hourly": "2026-12-15T23:00:00Z"},
        mode=mode,
        spatial_scope_id="sonla-test",
        requested_limit="2",
        **bounds,
    )

    assert len(inventory_requests) == inventory_size
    assert {item["window"]["start"] for item in plan["missing"]} == expected_hours
