import json
from datetime import UTC, datetime, timedelta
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
