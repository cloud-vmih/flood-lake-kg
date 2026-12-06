import gzip
import json
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZipFile

import numpy as np
import pytest
import xarray as xr

from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    PlannedWeatherObject,
    WeatherWindow,
)
from flashflood_data.pipelines.weather_ingest.subset import scope_fetched_object


def _planned(source_id: str, variables: tuple[str, ...]) -> PlannedWeatherObject:
    start = datetime(2026, 9, 27, tzinfo=UTC)
    return PlannedWeatherObject(
        source_id=source_id,
        source_version="v1",
        spatial_scope_id="sonla-scope-v1",
        stream_id="weather",
        product="weather-product",
        asset_id="weather-20260927T0000Z",
        window=WeatherWindow(start=start, end=start.replace(hour=1)),
        variables=variables,
        request_fingerprint="a" * 64,
        source_cycle_id="20260927T0000Z",
    )


def _fetched(path: Path, source_id: str, variables: tuple[str, ...]) -> FetchedWeatherObject:
    now = datetime(2026, 9, 27, 2, tzinfo=UTC)
    return FetchedWeatherObject(
        planned=_planned(source_id, variables),
        path=path,
        filename=path.name,
        media_type="application/octet-stream",
        source_uri="https://provider.example/source",
        retrieved_at=now,
        available_at=now,
        provider_metadata={"provider": "fixture"},
    )


def _registration(definition: GridDefinition, cells: tuple[tuple[int, int], ...]):
    return GridRegistration(
        source_grid_version=definition.source_grid_version,
        scope_id="sonla-scope-v1",
        cell_index_by_grid_id={
            f"row={row},col={column}": row * definition.width + column for row, column in cells
        },
        definition=definition,
    )


def test_gsmap_subset_contains_only_scope_cells_and_original_checksum(
    tmp_path: Path,
) -> None:
    definition = GridDefinition.create(
        source_id="gsmap",
        resolution_x=1.0,
        resolution_y=1.0,
        north=2.0,
        west=0.0,
        width=3,
        height=2,
    )
    source = tmp_path / "global.dat.gz"
    provider_bytes = np.arange(6, dtype=">f4").tobytes()
    with (
        source.open("wb") as destination,
        gzip.GzipFile(fileobj=destination, mode="wb", mtime=0) as stream,
    ):
        stream.write(provider_bytes)
    original_checksum = sha256(source.read_bytes()).hexdigest()
    original_size = source.stat().st_size
    grid = _registration(definition, ((0, 1), (1, 2)))

    scoped = scope_fetched_object(
        _fetched(source, "gsmap", ("precipitation",)),
        SimpleNamespace(
            provider="gsmap",
            streams=(SimpleNamespace(stream_id="weather", options={"dtype": ">f4"}),),
        ),
        grid,
    )

    with np.load(scoped.path) as payload:
        assert payload["cell_indices"].tolist() == [1, 5]
        assert payload["values"].tolist() == [1.0, 5.0]
    assert scoped.provider_payload_checksum == original_checksum
    assert scoped.provider_payload_size_bytes == original_size
    assert scoped.scoped_payload_size_bytes == scoped.path.stat().st_size
    # Batch retries need every provider response until the whole DAG run finishes.
    assert source.exists()


@pytest.mark.parametrize("archived", [False, True], ids=["netcdf", "zip"])
def test_era_subset_masks_cells_outside_polygon(tmp_path: Path, archived: bool) -> None:
    definition = GridDefinition.create(
        source_id="era5_land",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.5,
        west=-0.5,
        width=2,
        height=2,
    )
    source = tmp_path / "era.nc"
    dataset = xr.Dataset(
        data_vars={
            "total_precipitation": (
                ("time", "latitude", "longitude"),
                np.arange(4, dtype="float32").reshape(1, 2, 2),
                {"units": "m"},
            ),
            "surface_runoff": (
                ("time", "latitude", "longitude"),
                np.arange(4, 8, dtype="float32").reshape(1, 2, 2),
                {"units": "m"},
            ),
        },
        coords={
            "time": [np.datetime64("2026-09-27T00:00:00")],
            "latitude": [1.0, 0.0],
            "longitude": [0.0, 1.0],
        },
        attrs={"provider": "Copernicus"},
    )
    if archived:
        with ZipFile(source, "w") as archive:
            for index, (variable, alias) in enumerate(
                (("total_precipitation", "tp"), ("surface_runoff", "sro"))
            ):
                member = tmp_path / f"data_{index}.nc"
                group = dataset[[variable]].rename({variable: alias})
                group.assign_coords(expver=("time", ["0005" if index == 0 else "0001"])).to_netcdf(
                    member
                )
                archive.write(member, member.name)
                member.unlink()
    else:
        dataset.to_netcdf(source)
    checksum = sha256(source.read_bytes()).hexdigest()
    grid = _registration(definition, ((0, 0), (1, 1)))

    scoped = scope_fetched_object(
        _fetched(source, "era5_land", ("total_precipitation", "surface_runoff")),
        SimpleNamespace(provider="era5_land"),
        grid,
    )

    with xr.open_dataset(scoped.path) as subset:
        assert subset.cell_index.values.tolist() == [0, 3]
        assert set(subset.data_vars) == {"total_precipitation", "surface_runoff"}
        assert subset["total_precipitation"].values.tolist() == [[0.0, 3.0]]
        assert subset["surface_runoff"].values.tolist() == [[4.0, 7.0]]
        assert subset["total_precipitation"].attrs["units"] == "m"
        assert subset.attrs["provider"] == "Copernicus"
        if archived:
            assert subset.expver_0.values.tolist() == ["0005"]
            assert subset.expver_0.attrs["source_variables"] == "tp"
            assert subset.expver_1.values.tolist() == ["0001"]
            assert subset.expver_1.attrs["source_variables"] == "sro"
    assert scoped.provider_payload_checksum == checksum
    assert sha256(source.read_bytes()).hexdigest() == checksum
    assert set(tmp_path.iterdir()) == {source, scoped.path}


def test_era_subset_rejects_zip_members_with_different_times(tmp_path: Path) -> None:
    definition = GridDefinition.create(
        source_id="era5_land",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.5,
        west=-0.5,
        width=1,
        height=1,
    )
    grid = _registration(definition, ((0, 0),))
    source = tmp_path / "era.nc"
    with ZipFile(source, "w") as archive:
        for hour, variable in enumerate(("tp", "sro")):
            member = tmp_path / f"data_{hour}.nc"
            xr.Dataset(
                {variable: (("valid_time", "latitude", "longitude"), [[[1.0]]])},
                coords={
                    "valid_time": [np.datetime64(f"2026-09-27T0{hour}:00:00")],
                    "latitude": [1.0],
                    "longitude": [0.0],
                },
            ).to_netcdf(member)
            archive.write(member, member.name)
            member.unlink()

    with pytest.raises(ValueError, match="cannot align"):
        scope_fetched_object(
            _fetched(source, "era5_land", ("total_precipitation", "surface_runoff")),
            SimpleNamespace(provider="era5_land"),
            grid,
        )

    assert set(tmp_path.iterdir()) == {source}


def test_ifs_subset_rejects_response_outside_requested_scope(tmp_path: Path) -> None:
    definition = GridDefinition.create(
        source_id="ifs_openmeteo",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.0,
        west=0.0,
        width=2,
        height=2,
    )
    source = tmp_path / "ifs.json"
    source.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "responses": [
                    {"latitude": 0.5, "longitude": 0.5, "hourly": {}},
                    {"latitude": 5.0, "longitude": 5.0, "hourly": {}},
                ],
            }
        ),
        encoding="utf-8",
    )
    grid = _registration(definition, ((0, 0),))

    with pytest.raises(ValueError, match="outside the registered scope"):
        scope_fetched_object(
            _fetched(source, "ifs_openmeteo", ("precipitation",)),
            SimpleNamespace(provider="ifs_openmeteo"),
            grid,
        )
    assert source.exists()


@pytest.mark.parametrize("version", [1, 2])
def test_ifs_subset_accepts_shifted_model_points_for_requested_cells(tmp_path: Path, version):
    definition = GridDefinition.create(
        source_id="ifs_openmeteo", resolution_x=1, resolution_y=1,
        north=1, west=0, width=2, height=2,
    )
    grid = _registration(definition, ((0, 0), (0, 1)))
    responses = [
        {
            "latitude": 0.6, "longitude": 0.6 + idx,
            "hourly": {"time": ["2026-09-27T00:00"], "precipitation": [float(idx + 1)]},
            "hourly_units": {"precipitation": "mm"},
            **({"location_id": idx} if idx else {}),
        }
        for idx in range(2)
    ]
    if version == 2:
        for idx, response in enumerate(responses):
            response.update(cell_index=idx, requested_latitude=0.5, requested_longitude=0.5+idx)
    source = tmp_path / "ifs.json"
    source.write_text(json.dumps({"schema_version": version, "responses": responses}))

    scoped = scope_fetched_object(
        _fetched(source, "ifs_openmeteo", ("precipitation",)),
        SimpleNamespace(provider="ifs_openmeteo"),
        grid,
    )
    rows = json.loads(scoped.path.read_text())["responses"]
    assert [(r["cell_index"], r["requested_longitude"], r["longitude"]) for r in rows] == [
        (0, 0.5, 0.6), (1, 1.5, 1.6),
    ]


def test_raw_payload_validation_checks_actual_indices_not_metadata(tmp_path):
    from flashflood_data.pipelines.weather_ingest.subset import validate_scoped_payload

    path = tmp_path / "wrong.npz"
    np.savez(path, cell_indices=np.array([1, 3]), values=np.array([2.0, np.nan]))
    with pytest.raises(ValueError, match="cell"):
        validate_scoped_payload(path, "application/x-npz", (1, 2), ("precipitation",))
    # A present nodata pixel remains spatially complete.
    np.savez(path, cell_indices=np.array([2, 1]), values=np.array([np.nan, 2.0]))
    validate_scoped_payload(path, "application/x-npz", (1, 2), ("precipitation",))


def test_raw_payload_validation_rejects_missing_netcdf_variable(tmp_path):
    from flashflood_data.pipelines.weather_ingest.subset import validate_scoped_payload

    path = tmp_path / "missing.nc"
    xr.Dataset(
        {"tp": (("time", "cell_index"), [[1.0, 2.0]])}, coords={"time": [0], "cell_index": [1, 2]}
    ).to_netcdf(path)
    with pytest.raises(ValueError, match="variable"):
        validate_scoped_payload(path, "application/x-netcdf", (1, 2), ("tp", "swvl1"))
