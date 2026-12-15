"""Losslessly subset staged provider weather responses before Raw publication."""

import gzip
import io
import json
import shutil
import zipfile
import zlib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from itertools import pairwise
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import xarray as xr

from flashflood_data.pipelines.weather_ingest.grids import (
    GridRegistration,
    grid_cell_center,
)
from flashflood_data.pipelines.weather_ingest.ifs_live import (
    ifs_day_bounds,
    ifs_day_contains,
    ifs_forecast_hour,
    ifs_requested_day_hours,
    validate_ifs_cycle,
)
from flashflood_data.pipelines.weather_ingest.models import (
    FetchedWeatherObject,
    ScopedWeatherObject,
    WeatherPipelineConfig,
)
from flashflood_data.pipelines.weather_ingest.providers.gfs_surface import (
    NATIVE_UNIT as GFS_RUNOFF_UNIT,
)
from flashflood_data.pipelines.weather_ingest.providers.gfs_surface import (
    forecast_hour_count,
)
from flashflood_data.pipelines.weather_ingest.providers.ifs_openmeteo import (
    ifs_request_points,
    tag_ifs_point_responses,
)
from flashflood_data.shared.spatial_grid import gaussian_latitudes
from flashflood_data.storage.atomic import atomic_target

_ERA5_ALIASES = {
    "total_precipitation": "tp",
    "volumetric_soil_water_layer_1": "swvl1",
    "volumetric_soil_water_layer_2": "swvl2",
    "volumetric_soil_water_layer_3": "swvl3",
    "volumetric_soil_water_layer_4": "swvl4",
    "surface_runoff": "sro",
    "sub_surface_runoff": "ssro",
}


def _checksum(path: Path) -> str:
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _ordered_cells(grid: GridRegistration) -> list[tuple[str, int]]:
    return sorted(grid.cell_index_by_grid_id.items(), key=lambda item: item[1])


def _npy_bytes(values: np.ndarray) -> bytes:
    output = io.BytesIO()
    np.lib.format.write_array(output, values, allow_pickle=False)
    return output.getvalue()


def _write_deterministic_npz(path: Path, *, cell_indices: np.ndarray, values: np.ndarray) -> None:
    with (
        atomic_target(path) as temporary,
        zipfile.ZipFile(
            temporary, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6
        ) as archive,
    ):
        for name, array in (("cell_indices", cell_indices), ("values", values)):
            info = zipfile.ZipInfo(f"{name}.npy", date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o600 << 16
            archive.writestr(info, _npy_bytes(array), compress_type=zipfile.ZIP_DEFLATED)


def _scope_gsmap(
    fetched: FetchedWeatherObject,
    grid: GridRegistration,
    output: Path,
    *,
    dtype: str,
) -> None:
    definition = grid.definition
    with gzip.open(fetched.path, "rb") as stream:
        values = np.frombuffer(stream.read(), dtype=np.dtype(dtype))
    expected = definition.height * definition.width
    if values.size != expected:
        raise ValueError(f"GSMaP binary has {values.size} values; expected {expected}")
    cells = _ordered_cells(grid)
    indices = np.asarray([index for _, index in cells], dtype="int64")
    local_values = np.asarray(values[indices], dtype="float32")
    _write_deterministic_npz(output, cell_indices=indices, values=local_values)
    with np.load(output) as payload:
        if payload["cell_indices"].tolist() != indices.tolist():
            raise ValueError("GSMaP scoped payload failed cell-index validation")
        if payload["values"].shape != indices.shape:
            raise ValueError("GSMaP scoped payload failed value alignment validation")


def _scope_pdir_now(
    fetched: FetchedWeatherObject, grid: GridRegistration, output: Path,
) -> None:
    expected_bytes = grid.definition.height * grid.definition.width * 2
    try:
        with gzip.open(fetched.path, "rb") as stream:
            raw = stream.read(expected_bytes + 1)
    except (EOFError, gzip.BadGzipFile, zlib.error) as error:
        raise ValueError("PDIR-Now gzip is corrupt") from error
    if len(raw) != expected_bytes:
        raise ValueError(f"PDIR-Now binary has {len(raw)} bytes; expected {expected_bytes}")
    indices = np.asarray([index for _, index in _ordered_cells(grid)], dtype="int64")
    packed = np.frombuffer(raw, dtype="<i2")[indices]
    values = np.where(packed == -9999, np.nan, packed.astype("float32") / 100)
    _write_deterministic_npz(output, cell_indices=indices, values=values)


def _coordinate_name(dataset: xr.Dataset, choices: tuple[str, ...]) -> str:
    for name in choices:
        if name in dataset.coords or name in dataset.dims:
            return name
    raise ValueError(f"weather dataset lacks coordinate: {choices}")


@contextmanager
def _open_era5_dataset(path: Path) -> Iterator[xr.Dataset]:
    # CDS may return an archive even when unarchived NetCDF was requested.
    if not zipfile.is_zipfile(path):
        with xr.open_dataset(path) as source:
            yield source
        return

    try:
        with (
            zipfile.ZipFile(path) as archive,
            TemporaryDirectory(prefix="era5-netcdf-", dir=path.parent) as directory,
            ExitStack() as stack,
        ):
            members = [
                member
                for member in archive.infolist()
                if not member.is_dir() and Path(member.filename).suffix.lower() == ".nc"
            ]
            if not members:
                raise ValueError("ERA5 ZIP payload contains no NetCDF files")

            datasets = []
            coordinate_names = None
            for index, member in enumerate(members):
                target = Path(directory) / f"{index}.nc"
                with archive.open(member) as source, target.open("wb") as output:
                    shutil.copyfileobj(source, output)
                dataset = stack.enter_context(xr.open_dataset(target))
                names = (
                    _coordinate_name(dataset, ("valid_time", "time")),
                    _coordinate_name(dataset, ("latitude", "lat")),
                    _coordinate_name(dataset, ("longitude", "lon")),
                )
                if coordinate_names is not None and names != coordinate_names:
                    raise ValueError("ERA5 ZIP members use different coordinate names")
                coordinate_names = names
                if not all(name in dataset.indexes for name in names):
                    raise ValueError("ERA5 ZIP member lacks indexed time or grid coordinates")

                # ERA5 and ERA5-Land-T versions can differ at the same hour by variable group.
                if len(members) > 1 and "expver" in dataset.coords:
                    version_name = f"expver_{index}"
                    dataset = dataset.rename({"expver": version_name})
                    dataset[version_name].attrs["source_variables"] = " ".join(
                        sorted(dataset.data_vars)
                    )
                datasets.append(dataset)

            # Reject mismatched indexes instead of padding missing times or grid cells.
            yield xr.merge(datasets, join="exact", compat="equals")
    except zipfile.BadZipFile as error:
        raise ValueError("ERA5 ZIP payload is corrupt") from error


def _scope_era5(fetched: FetchedWeatherObject, grid: GridRegistration, output: Path) -> None:
    cells = _ordered_cells(grid)
    centers = [grid_cell_center(grid.definition, grid_id) for grid_id, _ in cells]
    indices = np.asarray([index for _, index in cells], dtype="int64")
    with _open_era5_dataset(fetched.path) as source:
        lat_name = _coordinate_name(source, ("latitude", "lat"))
        lon_name = _coordinate_name(source, ("longitude", "lon"))
        latitude = xr.DataArray([item[0] for item in centers], dims="cell_index")
        longitude = xr.DataArray([item[1] for item in centers], dims="cell_index")
        selected = source.sel(
            {lat_name: latitude, lon_name: longitude},
            method="nearest",
            tolerance=min(grid.definition.resolution_x, grid.definition.resolution_y) / 4,
        )
        variables: dict[str, xr.DataArray] = {}
        for variable in fetched.planned.variables:
            stored = variable if variable in selected.data_vars else _ERA5_ALIASES.get(variable)
            if stored not in selected.data_vars:
                raise ValueError(f"ERA5 scoped payload is missing variable: {variable}")
            variables[variable] = selected[stored]
        subset = xr.Dataset(variables, attrs=dict(source.attrs)).assign_coords(
            cell_index=("cell_index", indices)
        )
        with atomic_target(output) as temporary:
            subset.to_netcdf(temporary)
    with xr.open_dataset(output) as verified:
        if verified.cell_index.values.tolist() != indices.tolist():
            raise ValueError("ERA5 scoped payload failed cell-index validation")
        if set(verified.data_vars) != set(fetched.planned.variables):
            raise ValueError("ERA5 scoped payload failed variable validation")


def _scope_ifs_day(
    response: dict,
    variables: tuple[str, ...],
    day_bounds: tuple[datetime, datetime],
    cycle: datetime,
    expected_hours: tuple[datetime, ...],
) -> dict:
    hourly = response.get("hourly", {})
    times = hourly.get("time", ())
    hours = tuple(map(ifs_forecast_hour, times))
    if any(right - left != timedelta(hours=1) for left, right in pairwise(hours)):
        raise ValueError("IFS provider times are not contiguous hourly values")
    first, last = expected_hours[0], expected_hours[-1]
    positions = [i for i, hour in enumerate(hours) if first <= hour <= last]
    if tuple(hours[i] for i in positions) != expected_hours:
        raise ValueError("IFS provider response does not cover requested forecast hours")
    scoped = {"time": [times[i] for i in positions]}
    for variable in variables:
        values = hourly.get(variable)
        if not isinstance(values, list) or len(values) != len(times):
            raise ValueError(f"IFS provider time/variable arrays do not align: {variable}")
        scoped[variable] = [
            values[i] if ifs_day_contains(variable, hours[i], day_bounds, cycle) else None
            for i in positions
        ]
    return {**response, "hourly": scoped}


def _scope_ifs(fetched: FetchedWeatherObject, grid: GridRegistration, output: Path) -> None:
    document = json.loads(fetched.path.read_text(encoding="utf-8"))
    planned = fetched.planned
    day_bounds = ifs_day_bounds(planned.options)
    cycle = planned.model_run_time or planned.window.start
    if planned.stream_id == "hres_live_day" and day_bounds is None:
        raise ValueError("IFS live payload requires target day bounds")
    if day_bounds is not None:
        validate_ifs_cycle(document, planned.source_cycle_id, cycle)
        expected_hours = ifs_requested_day_hours(planned.options, day_bounds, cycle)
    responses = document.get("responses")
    if not isinstance(responses, list) or any(not isinstance(row, dict) for row in responses):
        raise TypeError("Open-Meteo provider payload has no responses list")
    points = ifs_request_points(grid)
    approved = {index: (round(lat, 6), round(lon, 6)) for index, lat, lon in points}
    version = document.get("schema_version", 1)
    if version == 1 and any("location_id" in row for row in responses):
        batch_size = int(fetched.planned.options.get("point_batch_size", 50))
        if batch_size < 1 or len(responses) != len(points):
            raise ValueError("Open-Meteo response does not cover every registered scope cell")
        responses = [
            row
            for offset in range(0, len(points), batch_size)
            for row in tag_ifs_point_responses(
                responses[offset : offset + batch_size], points[offset : offset + batch_size],
            )
        ]
        version = 2
    if version not in {1, 2}:
        raise ValueError("unsupported Open-Meteo provider payload schema")
    legacy_indices = {coordinate: index for index, coordinate in approved.items()}
    seen: set[int] = set()
    scoped: list[dict[str, object]] = []
    for response in responses:
        lat_field, lon_field = (
            ("requested_latitude", "requested_longitude")
            if version == 2 else ("latitude", "longitude")
        )
        coordinate = (
            round(float(response[lat_field]), 6),
            round(float(response[lon_field]), 6),
        )
        index = response.get("cell_index") if version == 2 else legacy_indices.get(coordinate)
        if type(index) is not int or approved.get(index) != coordinate:
            raise ValueError(f"Open-Meteo response is outside the registered scope: {coordinate}")
        if index in seen:
            raise ValueError(f"duplicate Open-Meteo response for cell index: {index}")
        seen.add(index)
        if day_bounds is not None:
            response = _scope_ifs_day(
                response, planned.variables, day_bounds, cycle, expected_hours,
            )
        scoped.append({
            **response, "cell_index": index, "requested_latitude": coordinate[0],
            "requested_longitude": coordinate[1],
        })
    if seen != set(approved):
        raise ValueError("Open-Meteo response does not cover every registered scope cell")
    document["schema_version"] = 2
    document["responses"] = sorted(scoped, key=lambda item: int(item["cell_index"]))
    with atomic_target(output) as temporary:
        temporary.write_text(
            json.dumps(document, sort_keys=True, separators=(",", ":")), encoding="utf-8"
        )


def _scope_gfs(fetched: FetchedWeatherObject, grid: GridRegistration, output: Path) -> None:
    import eccodes

    cycle = fetched.planned.model_run_time
    definition = grid.definition
    order = definition.gaussian_order
    if cycle is None or order is None:
        raise ValueError("GFS scoping requires a forecast cycle and the registered Gaussian grid")
    leads = tuple(range(1, forecast_hour_count(fetched.planned.options) + 1))
    indices = np.asarray(sorted(grid.cell_index_by_grid_id.values()), dtype=np.int32)
    starts, values = [], []
    latitudes = gaussian_latitudes(order)
    with fetched.path.open("rb") as stream:
        for lead in leads:
            message = eccodes.codes_grib_new_from_file(stream)
            if message is None:
                raise ValueError(f"missing GFS forecast hour {lead}")
            try:
                expected = {
                    "gridType": "regular_gg", "Ni": definition.width, "Nj": definition.height, "N": order,
                    "scanningMode": 0, "shortName": "ssrun", "units": "kg m**-2", "stepType": "accum",
                    "dataDate": int(cycle.strftime("%Y%m%d")), "dataTime": cycle.hour * 100,
                    "endStep": lead,
                }
                if any(eccodes.codes_get(message, name) != value for name, value in expected.items()):
                    raise ValueError(f"GFS cycle, field or grid changed at forecast hour {lead}")
                coordinates = {
                    "latitudeOfFirstGridPointInDegrees": latitudes[0],
                    "latitudeOfLastGridPointInDegrees": latitudes[-1],
                    "longitudeOfFirstGridPointInDegrees": 0.0,
                    "iDirectionIncrementInDegrees": definition.resolution_x,
                }
                if any(abs(eccodes.codes_get(message, key) - value) > 2e-6 for key, value in coordinates.items()):
                    raise ValueError("GFS GRIB coordinates do not match the registered Gaussian grid")
                start = int(eccodes.codes_get(message, "startStep"))
                if not 0 <= start < lead:
                    raise ValueError("GFS accumulation has invalid forecast-step bounds")
                starts.append(start)
                selected = eccodes.codes_get_values(message)[indices]
                selected[selected == eccodes.codes_get(message, "missingValue")] = np.nan
                values.append(selected.astype(np.float32))
            finally:
                eccodes.codes_release(message)
        extra = eccodes.codes_grib_new_from_file(stream)
        if extra is not None:
            eccodes.codes_release(extra)
            raise ValueError("GFS object has unexpected extra forecast records")

    times = np.asarray([cycle.replace(tzinfo=None) + timedelta(hours=lead) for lead in leads], dtype="datetime64[ns]")
    dataset = xr.Dataset(
        {"surface_runoff": (("valid_time", "cell_index"), np.stack(values), {"units": GFS_RUNOFF_UNIT})},
        coords={"valid_time": times, "cell_index": indices, "forecast_start_hour": ("valid_time", starts)},
    )
    with atomic_target(output) as temporary:
        dataset.to_netcdf(temporary, engine="netcdf4", format="NETCDF3_64BIT_OFFSET")


def scope_fetched_object(
    fetched: FetchedWeatherObject,
    config: WeatherPipelineConfig,
    grid: GridRegistration,
) -> ScopedWeatherObject:
    """Write and validate the current AOI subset without mutating its input."""
    provider_checksum = _checksum(fetched.path)
    provider_size = fetched.path.stat().st_size
    if config.provider == "gsmap":
        stream = next(
            item for item in config.streams if item.stream_id == fetched.planned.stream_id
        )
        output = fetched.path.with_name(f"{fetched.path.stem}.scoped.npz")
        media_type = "application/x-npz"
        _scope_gsmap(
            fetched,
            grid,
            output,
            dtype=str(stream.options.get("dtype", ">f4")),
        )
    elif config.provider == "pdir_now":
        output = fetched.path.with_name(f"{fetched.path.stem}.scoped.npz")
        media_type = "application/x-npz"
        _scope_pdir_now(fetched, grid, output)
    elif config.provider == "era5_land":
        output = fetched.path.with_name(f"{fetched.path.stem}.scoped.nc")
        media_type = "application/x-netcdf"
        _scope_era5(fetched, grid, output)
    elif config.provider == "gfs_surface":
        output = fetched.path.with_name(f"{fetched.path.stem}.scoped.nc")
        media_type = "application/x-netcdf"
        _scope_gfs(fetched, grid, output)
    elif config.provider == "ifs_openmeteo":
        output = fetched.path.with_name(f"{fetched.path.stem}.scoped.json")
        media_type = "application/json"
        _scope_ifs(fetched, grid, output)
    else:
        raise ValueError(f"unsupported weather subset provider: {config.provider}")
    validate_scoped_payload(
        output, media_type, tuple(grid.cell_index_by_grid_id.values()), fetched.planned.variables
    )
    scoped_checksum = _checksum(output)
    scoped_size = output.stat().st_size
    return ScopedWeatherObject(
        planned=fetched.planned,
        path=output,
        filename=output.name,
        media_type=media_type,
        source_uri=fetched.source_uri,
        retrieved_at=fetched.retrieved_at,
        available_at=fetched.available_at,
        provider_issued_at=fetched.provider_issued_at,
        provider_metadata=fetched.provider_metadata,
        spatial_scope_id=grid.scope_id,
        source_grid_version=grid.source_grid_version,
        cell_selection_digest=grid.cell_selection_digest,
        selection_version=grid.selection_version,
        required_cell_count=grid.required_cell_count,
        cell_indices=tuple(index for _, index in _ordered_cells(grid)),
        provider_payload_checksum=provider_checksum,
        provider_payload_size_bytes=provider_size,
        scoped_payload_checksum=scoped_checksum,
        scoped_payload_size_bytes=scoped_size,
    )


def scoped_payload_evidence(path: Path, media_type: str, variables: tuple[str, ...]) -> dict:
    """Read cell coordinates and array headers, without scanning raster values."""
    if media_type == "application/x-npz":
        with np.load(path, allow_pickle=False) as payload:
            indices = payload["cell_indices"].tolist()
        with zipfile.ZipFile(path) as archive, archive.open("values.npy") as stream:
            version = np.lib.format.read_magic(stream)
            if version == (1, 0):
                shape, _, _ = np.lib.format.read_array_header_1_0(stream)
            elif version == (2, 0):
                shape, _, _ = np.lib.format.read_array_header_2_0(stream)
            else:
                raise ValueError("unsupported weather array header version")
        if len(variables) != 1 or tuple(shape) != (len(indices),):
            raise ValueError("weather payload variable/value arrays do not align with cells")
        present = variables
    elif media_type == "application/x-netcdf":
        with xr.open_dataset(path) as payload:
            indices = payload.cell_index.values.tolist()
            present = tuple(payload.data_vars)
            if any("cell_index" not in value.dims for value in payload.data_vars.values()):
                raise ValueError("weather variable lacks cell_index dimension")
    elif media_type == "application/json":
        payload = json.loads(path.read_bytes())
        responses = payload.get("responses", ())
        indices = [item["cell_index"] for item in responses]
        for item in responses:
            hourly = item.get("hourly", {})
            times = hourly.get("time", ())
            if any(
                variable not in hourly or len(hourly[variable]) != len(times)
                for variable in variables
            ):
                raise ValueError("weather payload variable/time arrays do not align")
        present = variables
    else:
        raise ValueError(f"unsupported scoped weather payload: {media_type}")
    if not indices or any(
        not isinstance(index, int) or isinstance(index, bool) or index < 0 for index in indices
    ):
        raise ValueError("weather payload cell indices must be nonempty nonnegative integers")
    if len(indices) != len(set(indices)):
        raise ValueError("weather payload cell indices must be unique")
    if not set(variables) <= set(present):
        raise ValueError("weather payload is missing required variable")
    return {"cell_indices": tuple(indices), "variables": tuple(variables)}


def validate_scoped_payload(
    path: Path, media_type: str, cell_indices: tuple[int, ...], variables: tuple[str, ...]
) -> None:
    """Verify actual cell arrays and field dimensions before immutable publication."""
    evidence = scoped_payload_evidence(path, media_type, variables)
    if set(evidence["cell_indices"]) != set(cell_indices):
        raise ValueError("weather payload does not cover required cell indices")
