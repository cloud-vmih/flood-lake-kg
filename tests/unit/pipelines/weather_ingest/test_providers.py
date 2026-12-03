import json
from datetime import timedelta
from pathlib import Path

import httpx
import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.planner import plan_expected_objects
from flashflood_data.pipelines.weather_ingest.providers.era5_land import Era5LandProvider
from flashflood_data.pipelines.weather_ingest.providers.gsmap import GsmapProvider
from flashflood_data.pipelines.weather_ingest.providers.ifs_openmeteo import IfsOpenMeteoProvider

ROOT = Path(__file__).resolve().parents[4]


def _first_plan(config_path: str):
    config = load_weather_config(ROOT / config_path)
    stream = config.streams[0]
    plan = plan_expected_objects(
        source_id=config.source_id,
        source_version=config.source_version,
        spatial_scope_id="sonla-scope-v1",
        stream=stream,
        start=stream.start_at,
        end=stream.start_at + timedelta(minutes=stream.chunk_minutes),
    )[0]
    return config, stream, plan


class FakeHttpResponse:
    def __init__(self, payload: bytes | dict[str, object]) -> None:
        self.content = payload if isinstance(payload, bytes) else json.dumps(payload).encode()

    def raise_for_status(self) -> None:
        return None

    def json(self):
        return json.loads(self.content)


class FakeHttpClient:
    def __init__(self, response: FakeHttpResponse) -> None:
        self.response = response
        self.calls: list[tuple[str, dict[str, object]]] = []

    def get(self, url: str, **kwargs):
        self.calls.append((url, kwargs))
        return self.response


def test_gsmap_resolves_template_and_keeps_credentials_out_of_metadata(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/gsmap_standard.yaml")
    client = FakeHttpClient(FakeHttpResponse(b"compressed-rain"))
    provider = GsmapProvider(
        config,
        stream,
        environment={
            "GSMAP_STANDARD_URL_TEMPLATE": (
                "https://example.test/{year}/{month}/{day}/rain-{hour}{minute}.dat.gz"
            ),
            "GSMAP_USERNAME": "alice",
            "GSMAP_PASSWORD": "secret",
        },
        client=client,
    )

    fetched = provider.fetch(plan, tmp_path)

    assert fetched.path.read_bytes() == b"compressed-rain"
    assert fetched.source_uri == "https://example.test/2020/01/01/rain-0000.dat.gz"
    assert "alice" not in fetched.model_dump_json()
    assert "secret" not in fetched.model_dump_json()
    assert client.calls[0][1]["auth"] == ("alice", "secret")


class FakeFtp:
    def __init__(self, host: str) -> None:
        self.host = host
        self.login_values = None
        self.command = None
        self.commands = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return None

    def login(self, username: str, password: str) -> None:
        self.login_values = (username, password)

    def retrbinary(self, command: str, callback) -> None:
        self.command = command
        self.commands.append(command)
        callback(b"ftp-rain")

    def nlst(self, pattern: str) -> list[str]:
        self.pattern = pattern
        return [pattern.replace("*", "0000.1")]


def test_gsmap_supports_jaxa_ftp_without_embedding_credentials(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/gsmap_standard.yaml")
    clients = []

    def ftp_factory(host: str):
        client = FakeFtp(host)
        clients.append(client)
        return client

    provider = GsmapProvider(
        config,
        stream,
        environment={
            "GSMAP_STANDARD_URL_TEMPLATE": (
                "ftp://archive.test/{year}/{month}/{day}/rain-{hour}{minute}.dat.gz"
            ),
            "GSMAP_USERNAME": "alice",
            "GSMAP_PASSWORD": "secret",
        },
        ftp_factory=ftp_factory,
    )

    fetched = provider.fetch(plan, tmp_path)

    assert fetched.path.read_bytes() == b"ftp-rain"
    assert clients[0].host == "archive.test"
    assert clients[0].login_values == ("alice", "secret")
    assert clients[0].command == "RETR /2020/01/01/rain-0000.dat.gz"
    assert "alice" not in fetched.source_uri and "secret" not in fetched.source_uri


def test_gsmap_batch_reuses_one_ftp_session_for_multiple_hours(tmp_path: Path) -> None:
    config, stream, first = _first_plan("config/pipelines/weather/gsmap_standard.yaml")
    plans = plan_expected_objects(
        source_id=config.source_id,
        source_version=config.source_version,
        spatial_scope_id="sonla-scope-v1",
        stream=stream,
        start=first.window.start,
        end=first.window.start + timedelta(hours=2),
    )
    clients = []

    def ftp_factory(host: str):
        client = FakeFtp(host)
        clients.append(client)
        return client

    provider = GsmapProvider(
        config,
        stream,
        environment={
            "GSMAP_STANDARD_URL_TEMPLATE": (
                "ftp://archive.test/{year}/{month}/{day}/rain-{hour}{minute}.dat.gz"
            ),
            "GSMAP_USERNAME": "alice",
            "GSMAP_PASSWORD": "secret",
        },
        ftp_factory=ftp_factory,
    )

    fetched = list(provider.fetch_many(plans, tmp_path))

    assert len(fetched) == 2
    assert len(clients) == 1
    assert clients[0].commands == [
        "RETR /2020/01/01/rain-0000.dat.gz",
        "RETR /2020/01/01/rain-0100.dat.gz",
    ]


def test_gsmap_ftp_resolves_historical_revision_wildcard(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/gsmap_standard.yaml")
    clients = []

    def ftp_factory(host: str):
        client = FakeFtp(host)
        clients.append(client)
        return client

    provider = GsmapProvider(
        config,
        stream,
        environment={
            "GSMAP_STANDARD_URL_TEMPLATE": (
                "ftp://archive.test/{year}/{month}/{day}/"
                "gsmap_gauge.{year}{month}{day}.{hour}{minute}.v8.*.dat.gz"
            ),
            "GSMAP_USERNAME": "alice",
            "GSMAP_PASSWORD": "secret",
        },
        ftp_factory=ftp_factory,
    )

    fetched = provider.fetch(plan, tmp_path)

    assert clients[0].pattern.endswith("gsmap_gauge.20200101.0000.v8.*.dat.gz")
    assert clients[0].command.endswith("gsmap_gauge.20200101.0000.v8.0000.1.dat.gz")
    assert fetched.source_uri.endswith("gsmap_gauge.20200101.0000.v8.0000.1.dat.gz")


def test_gsmap_ftp_rejects_ambiguous_revision_wildcard(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/gsmap_standard.yaml")

    class AmbiguousFtp(FakeFtp):
        def nlst(self, pattern: str) -> list[str]:
            return [pattern.replace("*", revision) for revision in ("0000.1", "1000.0")]

    provider = GsmapProvider(
        config,
        stream,
        environment={
            "GSMAP_STANDARD_URL_TEMPLATE": "ftp://archive.test/rain.v8.*.dat.gz",
            "GSMAP_USERNAME": "alice",
            "GSMAP_PASSWORD": "secret",
        },
        ftp_factory=AmbiguousFtp,
    )

    import pytest

    with pytest.raises(RuntimeError, match="exactly one file"):
        provider.fetch(plan, tmp_path)


class FakeCdsResult:
    def __init__(self, target: str) -> None:
        self.target = target

    def download(self, target: str) -> None:
        Path(target).write_bytes(b"netcdf-fixture")


class FakeCdsClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, object], str]] = []

    def retrieve(self, dataset: str, request: dict[str, object], target: str):
        self.calls.append((dataset, request, target))
        Path(target).write_bytes(b"netcdf-fixture")
        return FakeCdsResult(target)


def test_era5_expands_request_to_cover_cells_intersecting_the_aoi(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/era5_land.yaml")
    client = FakeCdsClient()
    provider = Era5LandProvider(
        config,
        stream,
        aoi_bounds=(103.0, 20.0, 105.0, 22.0),
        client=client,
    )

    fetched = provider.fetch(plan, tmp_path)

    dataset, request, _ = client.calls[0]
    assert dataset == "reanalysis-era5-land"
    assert request["area"] == [22.05, 102.95, 19.95, 105.05]
    assert request["variable"] == list(stream.variables)
    assert fetched.path.read_bytes() == b"netcdf-fixture"


def test_ifs_requests_explicit_cycle_and_combines_point_batches(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/ifs.yaml")
    pauses: list[float] = []
    client = FakeHttpClient(
        FakeHttpResponse(
            {
                "latitude": 21.0,
                "longitude": 104.0,
                "hourly": {"time": ["2026-01-01T00:00"], "precipitation": [1.5]},
                "hourly_units": {"precipitation": "mm"},
            }
        )
    )
    definition = GridDefinition.create(
        source_id="ifs_openmeteo",
        resolution_x=0.1,
        resolution_y=0.1,
        north=90.0,
        west=-180.0,
        width=3600,
        height=1800,
    )
    grid = GridRegistration(
        source_grid_version=definition.source_grid_version,
        scope_id="sonla-v1",
        cell_index_by_grid_id={
            "row=689,col=2840": 689 * 3600 + 2840,
            "row=689,col=2841": 689 * 3600 + 2841,
        },
        definition=definition,
    )
    provider = IfsOpenMeteoProvider(
        config,
        stream.model_copy(update={"options": {**stream.options, "point_batch_size": 1}}),
        grid=grid,
        environment={},
        client=client,
        sleeper=pauses.append,
    )

    fetched = provider.fetch(plan, tmp_path)
    document = json.loads(fetched.path.read_text())

    assert len(client.calls) == 2
    assert pauses == [8, 8]
    assert all(call[1]["params"]["run"] == "2026-01-01T00:00" for call in client.calls)
    assert all(call[1]["params"]["models"] == "ecmwf_ifs" for call in client.calls)
    assert all("precipitation" in call[1]["params"]["hourly"] for call in client.calls)
    assert client.calls[0][1]["params"]["latitude"] == "21.05"
    assert client.calls[0][1]["params"]["longitude"] == "104.05"
    assert document["source_cycle_id"] == "20260101T0000Z"
    assert document["responses"]


def test_ifs_retry_reuses_completed_points_and_tags_requested_cells(tmp_path: Path) -> None:
    config, stream, plan = _first_plan("config/pipelines/weather/ifs.yaml")
    stream = stream.model_copy(update={"options": {**stream.options, "point_batch_size": 2}})
    definition = GridDefinition.create(
        source_id="ifs_openmeteo", resolution_x=1, resolution_y=1,
        north=2, west=0, width=3, height=2,
    )
    grid = GridRegistration(
        source_grid_version=definition.source_grid_version,
        scope_id="sonla-v1",
        cell_index_by_grid_id={f"row=0,col={i}": i for i in range(3)},
        definition=definition,
    )
    calls = []

    def respond(request: httpx.Request) -> httpx.Response:
        coords = request.url.params["longitude"]
        calls.append(coords)
        if "," in coords:
            return httpx.Response(200, json=[
                {"location_id": 1, "latitude": 1.6, "longitude": 1.6},
                {"latitude": 1.6, "longitude": 0.6},
            ])
        if calls.count(coords) == 1:
            return httpx.Response(429, json={"reason": "Hourly API request limit exceeded"})
        return httpx.Response(200, json={"latitude": 1.6, "longitude": 2.6})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        provider = IfsOpenMeteoProvider(
            config, stream, grid=grid, environment={}, client=client, sleeper=lambda _: None,
        )
        with pytest.raises(httpx.HTTPStatusError, match="429"):
            provider.fetch(plan, tmp_path)
        # Airflow starts a new provider instance for a task attempt.
        resumed = IfsOpenMeteoProvider(
            config, stream, grid=grid, environment={}, client=client, sleeper=lambda _: None,
        )
        fetched = resumed.fetch(plan, tmp_path)

    assert calls == ["0.5,1.5", "2.5", "2.5"]
    doc = json.loads(fetched.path.read_text())
    assert doc["schema_version"] == 2
    assert [(r["cell_index"], r["requested_longitude"], r["longitude"])
            for r in doc["responses"]] == [(0, 0.5, 0.6), (1, 1.5, 1.6), (2, 2.5, 2.6)]
