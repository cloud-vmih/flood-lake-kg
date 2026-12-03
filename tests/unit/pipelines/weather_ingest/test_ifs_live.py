import json
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

import httpx
import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherWindow,
)
from flashflood_data.pipelines.weather_ingest.parsers import parse_weather_object
from flashflood_data.pipelines.weather_ingest.providers.ifs_openmeteo import IfsOpenMeteoProvider
from flashflood_data.pipelines.weather_ingest.subset import scope_fetched_object
from flashflood_data.shared.contracts import SourceObjectRow

ROOT = Path(__file__).resolve().parents[4]
METADATA_URL = "https://metadata.example/ifs"
CYCLE = datetime(2026, 12, 2, tzinfo=UTC)
PRIOR = CYCLE - timedelta(hours=6)
VARIABLES = ("precipitation", "soil_moisture_0_to_7cm", "runoff")


def _grid() -> GridRegistration:
    definition = GridDefinition.create(
        source_id="ifs_openmeteo", resolution_x=0.1, resolution_y=0.1,
        north=22.05, west=103.95, width=2, height=2,
    )
    return GridRegistration(
        source_grid_version=definition.source_grid_version,
        scope_id="sonla",
        cell_index_by_grid_id={"row=0,col=0": 0},
        definition=definition,
    )


def _provider(client: httpx.Client) -> IfsOpenMeteoProvider:
    config = load_weather_config(ROOT / "config/pipelines/weather/ifs.yaml")
    return IfsOpenMeteoProvider(
        config, config.streams[0], grid=_grid(), client=client,
        environment={}, sleeper=lambda _: None,
    )


def _plan(cycle: datetime, **options: object) -> PlannedWeatherObject:
    return PlannedWeatherObject(
        source_id="ifs_openmeteo",
        source_version="ifs-hres-single-runs-v2",
        spatial_scope_id="sonla",
        stream_id="hres_live_day",
        product="ecmwf_ifs",
        asset_id="ifs-day",
        window=WeatherWindow(start=cycle, end=cycle + timedelta(hours=6)),
        variables=VARIABLES,
        request_fingerprint="a" * 64,
        source_cycle_id=cycle.strftime("%Y%m%dT%H%MZ"),
        model_run_time=cycle,
        options=options,
    )


def test_day_plan_for_cycle_issued_today_includes_closing_hour():
    from flashflood_data.pipelines.weather_ingest.ifs_live import plan_ifs_day

    day = plan_ifs_day(CYCLE, date(2026, 12, 2))

    assert day == {
        "cycle_time": "2026-12-02T00:00:00Z",
        "target_day": "2026-12-02",
        "day_start_utc": "2026-12-01T17:00:00Z",
        "day_end_utc": "2026-12-02T17:00:00Z",
        "forecast_hours": 18,
    }


def test_prefetch_next_vietnam_day_keeps_cycle_and_caps_horizon():
    from flashflood_data.pipelines.weather_ingest.ifs_live import plan_ifs_day

    near_midnight = datetime(2026, 12, 1, 12, tzinfo=UTC)
    assert plan_ifs_day(near_midnight, date(2026, 12, 2))["forecast_hours"] == 30
    older = near_midnight - timedelta(hours=12)
    assert plan_ifs_day(older, date(2026, 12, 2))["forecast_hours"] == 36
    with pytest.raises(ValueError, match="does not reach"):
        plan_ifs_day(older - timedelta(days=1), date(2026, 12, 2))


def test_discover_confirms_metadata_cycle_via_one_precipitation_point():
    probed = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.host == "metadata.example":
            return httpx.Response(200, json={"last_run_initialisation_time": int(CYCLE.timestamp())})
        probed.append(request.url.params)
        return httpx.Response(
            200,
            json={
                "hourly": {
                    "time": ["2026-12-02T00:00", "2026-12-02T01:00"],
                    "precipitation": [None, 0.0],
                },
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        provider = _provider(client)
        result = provider.discover_cycle(
            CYCLE + timedelta(hours=5), metadata_url=METADATA_URL, known_cycle=PRIOR,
        )

    assert result == CYCLE
    assert len(probed) == 1
    assert probed[0].get("run") == "2026-12-02T00:00"
    assert probed[0].get("latitude") == "22.0"
    assert probed[0].get("hourly") == "precipitation"
    assert probed[0].get("forecast_hours") == "3"


def test_discover_unavailable_cycle_keeps_last_confirmed_without_rescan():
    probed = []

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.host == "metadata.example":
            return httpx.Response(404)
        probed.append(request.url.params["run"])
        return httpx.Response(
            400, json={"reason": "The requested model run is not available"},
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        result = _provider(client).discover_cycle(
            CYCLE + timedelta(hours=5), metadata_url=METADATA_URL, known_cycle=PRIOR,
        )

    assert result == PRIOR
    assert probed == ["2026-12-02T00:00"]


@pytest.mark.parametrize("status", [400, 429])
def test_discover_keeps_validation_and_rate_limit_errors_visible(status: int):
    def respond(_: httpx.Request) -> httpx.Response:
        return httpx.Response(status, json={"reason": "Unexpected provider error"})

    with (
        httpx.Client(transport=httpx.MockTransport(respond)) as client,
        pytest.raises(httpx.HTTPStatusError) as error,
    ):
        _provider(client).discover_cycle(CYCLE + timedelta(hours=5), known_cycle=PRIOR)

    assert error.value.response.status_code == status


def test_fetch_uses_day_plan_horizon_instead_of_stream_default(tmp_path: Path):
    horizons = []

    def respond(request: httpx.Request) -> httpx.Response:
        horizons.append(request.url.params["forecast_hours"])
        return httpx.Response(200, json={"hourly": {}})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        _provider(client).fetch(_plan(CYCLE, forecast_hours=18), tmp_path)

    assert horizons == ["18"]


@pytest.mark.parametrize("truncate", [False, True], ids=["complete", "missing-final-hour"])
def test_scope_and_parse_keep_ifs_day_boundary_flux_and_nulls(tmp_path: Path, truncate: bool):
    cycle = datetime(2026, 12, 1, 12, tzinfo=UTC)
    day_start = "2026-12-01T17:00:00Z"
    day_end = "2026-12-02T17:00:00Z"
    planned = _plan(cycle, day_start_utc=day_start, day_end_utc=day_end, forecast_hours=30)
    times = [
        (datetime(2026, 12, 1, 16, tzinfo=UTC) + timedelta(hours=offset))
        .strftime("%Y-%m-%dT%H:%M")
        for offset in range(27)
    ]
    if truncate:
        times = times[:-2]
    staged = tmp_path / "ifs.json"
    staged.write_text(json.dumps({
        "schema_version": 2,
        "source_cycle_id": "20261201T1200Z",
        "model_run_time": "2026-12-01T12:00:00Z",
        "responses": [{
            "cell_index": 0,
            "requested_latitude": 22.0,
            "requested_longitude": 104.0,
            "hourly": {
                "time": times,
                "precipitation": [1.0] * len(times),
                "soil_moisture_0_to_7cm": [0.3] * len(times),
                "runoff": [None] * len(times),
            },
            "hourly_units": {
                "precipitation": "mm", "soil_moisture_0_to_7cm": "m³/m³", "runoff": "mm",
            },
        }],
    }))
    fetched = FetchedWeatherObject(
        planned=planned,
        path=staged,
        filename=staged.name,
        media_type="application/json",
        source_uri="https://provider.example/ifs",
        retrieved_at=CYCLE,
        available_at=CYCLE,
        provider_metadata={},
    )
    config = load_weather_config(ROOT / "config/pipelines/weather/ifs.yaml")
    if truncate:
        with pytest.raises(ValueError, match="requested forecast hours"):
            scope_fetched_object(fetched, config, _grid())
        return
    scoped = scope_fetched_object(fetched, config, _grid())
    hourly = json.loads(scoped.path.read_text())["responses"][0]["hourly"]

    assert hourly["time"] == times[1:-1]
    assert hourly["precipitation"][0] is None
    assert hourly["soil_moisture_0_to_7cm"][-1] is None
    assert hourly["runoff"] == [None] * 25

    raw = scoped.path.read_bytes()
    row = SourceObjectRow(
        object_id="object-ifs",
        asset_id=planned.asset_id,
        source_id=planned.source_id,
        source_version=planned.source_version,
        source_type="dynamic",
        product=planned.product,
        object_uri="s3://raw/ifs.scoped.json",
        manifest_uri="s3://raw/ifs.manifest.json",
        media_type="application/json",
        size_bytes=len(raw),
        checksum=sha256(raw).hexdigest(),
        source_uri=fetched.source_uri,
        valid_time=cycle.isoformat().replace("+00:00", "Z"),
        model_run_time=cycle.isoformat().replace("+00:00", "Z"),
        available_at="2026-12-02T00:00:00Z",
        retrieved_at=CYCLE,
        first_seen_at=CYCLE,
        ingest_run_id="live",
        selection_json=json.dumps({
            "stream_id": "hres_live_day",
            "window_start": cycle.isoformat(),
            "window_end": (cycle + timedelta(hours=6)).isoformat(),
            "variables": list(VARIABLES),
            "source_cycle_id": planned.source_cycle_id,
            "source_grid_version": scoped.source_grid_version,
            "spatial_scope_id": "sonla",
            "cell_count": 1,
            "options": planned.options,
        }),
    )
    slices = list(parse_weather_object(row, scoped.path, run_id="live", parser_version="v1"))
    boundary = datetime(2026, 12, 2, 17, tzinfo=UTC)
    assert len(slices) == 72
    assert {item["variable"] for item in slices if item["valid_time"] == boundary} == {
        "precipitation", "runoff",
    }
    assert all(item["values"] == [None] for item in slices if item["variable"] == "runoff")
