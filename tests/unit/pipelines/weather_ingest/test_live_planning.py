import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.live import advance_now_cursor, plan_live_weather
from flashflood_data.pipelines.weather_ingest.models import WeatherWindow

ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture
def gsmap_config():
    config = load_weather_config(ROOT / "config/pipelines/weather/gsmap_now.yaml")
    stream = config.streams[0].model_copy(
        update={"start_at": datetime(2026, 11, 29, tzinfo=UTC)},
    )
    return config.model_copy(update={"streams": (stream,)})


def _grid(source):
    definition = GridDefinition.create(
        source_id=source, resolution_x=0.1, resolution_y=0.1,
        north=90, west=-180, width=3600, height=1800,
    )
    return GridRegistration(
        definition.source_grid_version, "sonla-test", {"row=0,col=1": 1}, definition,
    )


def test_live_now_uses_available_window_without_a_one_hour_delay(gsmap_config):
    now = datetime(2026, 12, 2, 3, 3, tzinfo=UTC)
    asset = SimpleNamespace(
        window=WeatherWindow(start=now.replace(hour=2, minute=0), end=now.replace(minute=0)),
        url="ftp://example.test/now/latest/rain.dat.gz", revision=None,
    )
    plan = plan_live_weather(
        gsmap_config, _grid("gsmap"), now=now, bounds=(103, 20, 105, 22),
        inventory=lambda _: (), available=(asset,),
    )
    assert plan["missing"][0]["window"]["end"] == "2026-12-02T03:00:00Z"
    assert plan["missing"][0]["options"]["provider_asset_url"] == asset.url
    assert plan["mode"] == "live"


def test_ifs_live_plan_limits_forecast_and_separates_target_days():
    config = load_weather_config(ROOT / "config/pipelines/weather/ifs.yaml")
    cycle = datetime(2026, 12, 2, 0, tzinfo=UTC)
    plan = plan_live_weather(
        config, _grid("ifs_openmeteo"), now=datetime(2026, 12, 2, 5, tzinfo=UTC),
        bounds=(103, 20, 105, 22), inventory=lambda _: (), cycle_lookup=lambda _: cycle,
    )
    first = plan["missing"][0]
    assert first["stream_id"] == "hres_live_day"
    assert first["options"]["target_day"] == "2026-12-02"
    assert first["options"]["forecast_hours"] == 18
    assert first["options"]["day_end_utc"] in {
        "2026-12-02T17:00:00Z", "2026-12-02T17:00:00+00:00",
    }


def test_live_now_recovers_one_older_archive_gap_alongside_latest(gsmap_config):
    now = datetime(2026, 12, 2, 3, 3, tzinfo=UTC)
    cursor = datetime(2026, 11, 30, 1, 0, tzinfo=UTC)
    asset = SimpleNamespace(
        window=WeatherWindow(start=now.replace(hour=2, minute=0), end=now.replace(minute=0)),
        url="ftp://example.test/now/latest/rain.dat.gz", revision=None,
    )
    plan = plan_live_weather(
        gsmap_config, _grid("gsmap"), now=now, bounds=(103, 20, 105, 22),
        inventory=lambda _: (), available=(asset,), now_cursor=cursor,
        archive_exists=lambda item: item.window.end.isoformat() == "2026-11-30T01:30:00+00:00",
    )
    assert [item["window"]["end"] for item in plan["missing"]] == [
        "2026-12-02T03:00:00Z", "2026-11-30T01:30:00Z",
    ]


def test_live_now_cursor_does_not_skip_an_unpublished_older_window():
    start = datetime(2026, 12, 2, 2, tzinfo=UTC)
    latest = datetime(2026, 12, 2, 3, tzinfo=UTC)
    progress = {
        "cursor": start.isoformat(),
        "expected_end": latest.isoformat(),
        "objects_by_end": {"2026-12-02T02:30:00Z": "earlier", latest.isoformat(): "latest"},
    }
    assert advance_now_cursor(progress, {"latest"}) == start
    assert advance_now_cursor(progress, {"earlier", "latest"}) == latest


def test_live_now_moves_archive_probe_past_a_missing_file(gsmap_config):
    now = datetime(2026, 12, 2, 3, 3, tzinfo=UTC)
    cursor = datetime(2026, 11, 30, 1, 0, tzinfo=UTC)

    def plan(archive_scan_end=None):
        return plan_live_weather(
            gsmap_config, _grid("gsmap"), now=now, bounds=(103, 20, 105, 22),
            inventory=lambda _: (), now_cursor=cursor, archive_scan_end=archive_scan_end,
            archive_exists=lambda item: item.window.end.isoformat() == "2026-11-30T02:00:00+00:00",
        )

    first = plan()
    assert first["missing"] == []
    second = plan(datetime.fromisoformat(first["now_progress"]["archive_scan_end"]))
    assert second["missing"][0]["window"]["end"] == "2026-11-30T02:00:00Z"
    assert second["now_progress"]["cursor"] == cursor.isoformat()


def test_live_now_skips_a_listing_revision_already_validated_against_same_payload(gsmap_config):
    now = datetime(2026, 12, 2, 3, 3, tzinfo=UTC)
    end = now.replace(minute=0)
    grid = _grid("gsmap")
    asset = SimpleNamespace(
        window=WeatherWindow(start=end.replace(hour=2), end=end),
        url="ftp://example.test/now/latest/rain.dat.gz", revision="new-timestamp-same-payload",
    )
    row = SimpleNamespace(
        source_version=gsmap_config.source_version, product="gauge_now_v8", object_id="accepted",
        retrieved_at=now, provider_metadata_json='{"provider_listing_revision":"old-timestamp"}',
        selection_json=json.dumps({
            "stream_id": "gauge_now", "spatial_scope_id": grid.scope_id,
            "cell_selection_digest": grid.cell_selection_digest, "window_end": end.isoformat(),
        }),
    )
    plan = plan_live_weather(
        gsmap_config, grid, now=now, bounds=(103, 20, 105, 22), inventory=lambda _: (row,),
        available=(asset,), validated_revisions={end.isoformat(): asset.revision},
    )

    assert plan["missing"] == []
