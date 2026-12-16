import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import xarray as xr

from flashflood_data.catalog import sha256_file
from flashflood_data.pipelines.weather_ingest.models import (
    PlannedWeatherObject,
    ScopedWeatherObject,
    WeatherWindow,
)
from flashflood_data.pipelines.weather_ingest.quality import default_weather_quality_policy
from tools.calibration.offline_weather import _SCHEMA, _aggregate, _local_row, _resume
from tools.calibration.offline_weather_read import OfflineWeather

START = datetime(2024, 5, 31, 6, tzinfo=UTC)
HOUR = timedelta(hours=1)


@pytest.mark.parametrize("kind", ["gfs_surface", "pdir_now"])
def test_local_archive_uses_provider_parser_and_hourly_grid_weights(tmp_path, kind):
    is_gfs = kind == "gfs_surface"
    variable = "surface_runoff" if is_gfs else "precipitation"
    product = "noaa_gfs_surface_flux" if is_gfs else "pdir_now_hourly"
    media = "application/x-netcdf" if is_gfs else "application/x-npz"
    path = tmp_path / ("scope.nc" if is_gfs else "scope.npz")
    if is_gfs:
        values = [[lead, 2 * lead] for lead in range(1, 13)]
        xr.Dataset(
            {variable: (("valid_time", "cell_index"), values, {"units": "kg/m2"})},
            coords={
                "valid_time": np.datetime64("2024-05-31T06:00") + np.arange(1, 13).astype("timedelta64[h]"),
                "cell_index": [4, 6], "forecast_start_hour": ("valid_time", [0] * 12),
            },
        ).to_netcdf(path)
    else:
        np.savez(path, cell_indices=[4, 6], values=[1.0, 2.0])
    plan = PlannedWeatherObject(
        source_id=kind, source_version="provider", spatial_scope_id="aoi", stream_id="stream",
        product=product, asset_id="asset", window=WeatherWindow(start=START, end=START + (6 if is_gfs else 1) * HOUR),
        variables=(variable,), request_fingerprint="fingerprint", source_cycle_id="cycle",
        model_run_time=START if is_gfs else None, options={"forecast_hours": 12},
    )
    checksum = sha256_file(path)
    scoped = ScopedWeatherObject(
        planned=plan, path=path, filename=path.name, media_type=media, source_uri="https://example.org/archive",
        retrieved_at=START + 20 * HOUR, available_at=START + 20 * HOUR,
        spatial_scope_id="aoi", source_grid_version="grid", cell_indices=(4, 6),
        provider_payload_checksum=checksum, provider_payload_size_bytes=path.stat().st_size,
        scoped_payload_checksum=checksum, scoped_payload_size_bytes=path.stat().st_size,
    )
    assert json.loads(_local_row(scoped, "run").selection_json)["variables"] == [variable]
    runtime = SimpleNamespace(scope_fetched=lambda fetched, grid: scoped, config=SimpleNamespace(parser_version="v1"))
    rows = _aggregate(runtime, None, default_weather_quality_policy(), None, "run", "basins",
                      {"123": {4: 0.25, 6: 0.75}}, 0.8)
    assert len(rows) == (12 if is_gfs else 1)
    assert [row["value"] for row in rows] == [1.75] * len(rows)
    assert all(row["window_end"] - row["window_start"] == HOUR for row in rows)
    assert all(row["available_at"] == START + 20 * HOUR for row in rows)
    assert pa.Table.from_pylist(rows, schema=_SCHEMA).num_rows == len(rows)


def test_resume_and_parquet_reader_require_verified_checksum_and_pins(tmp_path):
    path = tmp_path / "gfs_surface" / "2024" / "batch.parquet"
    path.parent.mkdir(parents=True)
    row = {"basin_id": "123", "model_run_time": START, "window_end": START + HOUR, "value": 2.0}
    pq.write_table(pa.Table.from_pylist([row], schema=_SCHEMA), path)
    pins = {"basin_version": "basins", "silver_snapshot": 10}
    receipt = path.with_suffix(".json")
    evidence = {"pins": pins, "status": "incomplete", "sha256": sha256_file(path)}
    receipt.write_text(json.dumps(evidence))
    rows, complete = _resume(path, receipt, pins)
    assert not complete and rows[START, START + HOUR]["123"]["value"] == 2.0

    receipt.write_text(json.dumps({**evidence, "status": "complete"}))
    assert _resume(path, receipt, pins) == ({}, True)
    reader = OfflineWeather(tmp_path, "gfs_surface", "basins", 10)
    assert reader.read(START, START + 2 * HOUR, ["value"]) == [{"value": 2.0}]
    assert reader.read(START, START + HOUR, ["value"]) == []
    with pytest.raises(ValueError, match="pins"):
        OfflineWeather(tmp_path, "gfs_surface", "other", 10)
    path.write_bytes(b"invalid")
    with pytest.raises(ValueError, match="checksum"):
        OfflineWeather(tmp_path, "gfs_surface", "basins", 10)


def test_offline_fetch_reuses_client_and_checkpoints_in_completion_order(tmp_path, monkeypatch):
    from threading import Event

    import httpx

    from flashflood_data.pipelines.weather_ingest.config import load_weather_config
    from tools.calibration import offline_weather as job
    from tools.calibration.backfill_rainy_seasons import Batch

    config = load_weather_config(Path("config/pipelines/weather/pdir_now.yaml"))
    batch = Batch("pdir_now", START, START + 3 * HOUR)
    runtime = SimpleNamespace(
        config=config, root=tmp_path,
        run_staging_dir=lambda run: tmp_path / run, cleanup_run_staging=lambda run: None,
    )
    grid = SimpleNamespace(scope_id="scope", source_grid_version="grid", cell_index_by_grid_id={"a": 1})
    monkeypatch.setattr(job, "_aoi_bounds", lambda *args: (103, 21, 104, 22))
    processed, requests, clients = [], [], []
    ready = Event()

    def respond(request):
        requests.append(request.url.path)
        if request.url.path.endswith("24053106.bin.gz"):
            assert ready.wait(timeout=3), "A slow hour must not block subsequent hours"
        return httpx.Response(200, content=b"rain")

    original = httpx.Client

    def client(**kwargs):
        result = original(transport=httpx.MockTransport(respond), **kwargs)
        clients.append(result)
        return result

    def aggregate(runtime, grid, policy, fetched, *args):
        start = fetched.planned.window.start
        processed.append(start)
        if start > START:
            ready.set()
        return [{"basin_id": "123", "window_end": start + HOUR, "model_run_time": None, "value": 0.0}]

    monkeypatch.setattr(job.httpx, "Client", client)
    monkeypatch.setattr(job, "_aggregate", aggregate)
    parts = tmp_path / "parts"
    pins = {"basin_version": "v1", "weight_snapshot": "weights"}

    def run():
        return job._backfill(
            runtime, grid, batch, set(batch.slots()), None, pins, {"123": {}}, 0.8, 2, parts,
        )

    rows, errors = run()
    assert not errors and len(rows) == 3 and processed[0] > START
    assert len(clients) == 1 and clients[0].is_closed
    assert len(requests) == 3
    # Simulate a restart before the combined batch and its receipt have been published.
    assert len(run()[0]) == 3
    assert len(requests) == 3
    next(parts.glob("*.parquet")).write_bytes(b"damaged")
    assert len(run()[0]) == 3
    assert len(requests) == 4
    pins["weight_snapshot"] = "new"
    assert len(run()[0]) == 3
    assert len(requests) == 7


def test_worker_defaults_only_increase_pdir_concurrency():
    from tools.calibration.offline_weather import _worker_count
    assert _worker_count("pdir_now", None) == 6
    assert _worker_count("gfs_surface", None) == 3
    assert _worker_count("pdir_now", 2) == 2


def test_offline_cycle_resume_retries_only_unfinished_cycle_and_publishes_ordered_rows(tmp_path, monkeypatch):

    from flashflood_data.pipelines.weather_ingest.config import load_weather_config
    from tools.calibration import offline_weather as job
    from tools.calibration.backfill_rainy_seasons import Batch

    config = load_weather_config(Path("config/pipelines/weather/gfs_surface.yaml"))
    batch = Batch("gfs_surface", START, START + 12 * HOUR)
    runtime = SimpleNamespace(config=config, root=tmp_path, cleanup_run_staging=lambda run_id: None)
    args = SimpleNamespace(output=tmp_path, trino="local", fetch_workers=1)
    grid = SimpleNamespace(scope_id="aoi", source_grid_version="grid", cell_index_by_grid_id={"a": 1})
    monkeypatch.setattr(job, "_aoi_bounds", lambda *args: (103, 21, 104, 22))
    monkeypatch.setattr(job, "_silver_rows", lambda *args: ({}, "query"))
    attempts = []
    archive = tmp_path / "cycle.grib2"
    archive.write_bytes(b"test")
    pins = {"basin_version": "v1", "silver_snapshot": 1}

    def fetch(runtime, grid, planned, run_id, *, provider):
        assert provider.client is not None
        attempts.append(planned.model_run_time)
        if len(attempts) == 2:
            return None, [{"error_code": "ReadTimeout", "http_status": None}]
        return SimpleNamespace(path=archive, planned=planned), []

    def aggregate(runtime, grid, policy, fetched, *args):
        cycle = fetched.planned.model_run_time
        return [
            {"basin_id": "A", "model_run_time": cycle, "window_end": cycle + lead * HOUR,
             "origin": "archive", "value": lead}
            for lead in reversed(range(1, 13))
        ]

    monkeypatch.setattr(job, "fetch_archive_item", fetch)
    monkeypatch.setattr(job, "_aggregate", aggregate)

    def run():
        return job._prepare_batch(args, batch, runtime, grid, {"A": {}}, None, pins, 0.8)

    assert run() == (False, True)
    parts = tmp_path / "gfs_surface" / "2024" / ".parts" / batch.key
    assert len(list(parts.glob("*.parquet"))) == 1
    assert run() == (True, True)
    assert not parts.exists()
    assert run() == (True, False)
    assert attempts == [START, START + 6 * HOUR, START + 6 * HOUR]
    reader = OfflineWeather(tmp_path, "gfs_surface", "v1", 1)
    records = reader.read(START, START + 19 * HOUR, ["model_run_time", "window_end"])
    assert [(r["model_run_time"], r["window_end"]) for r in records] == batch.slots()
