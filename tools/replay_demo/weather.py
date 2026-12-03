"""Bounded ERA5-Land extraction for the retrospective replay."""

from datetime import datetime, timedelta
from math import isfinite

_HOUR = timedelta(hours=1)
VARIABLES = {
    "total_precipitation": "rain_mm",
    "surface_runoff": "runoff_mm",
    "volumetric_soil_water_layer_1": "soil_moisture",
}


def normalize_slice(hour, values, unit, previous):
    """Use the same UTC reset, tolerance and units as Silver Weather."""
    if unit in {"m3/m3", "m**3 m**-3"}:
        return [
            value if isinstance(value, (float, int)) and 0 <= value <= 1 else None
            for value in values
        ]
    if unit != "m":
        raise ValueError(f"Unsupported ERA5 unit: {unit}")
    if hour.hour != 1 and previous is None:
        return [None] * len(values)
    old_values = [0.0] * len(values) if hour.hour == 1 else previous
    result = []
    for value, old in zip(values, old_values, strict=True):
        delta = (
            value - old
            if (isinstance(value, (float, int)) and isinstance(old, (float, int)))
            else None
        )
        result.append(
            max(0.0, delta * 1000)
            if delta is not None and isfinite(delta) and delta >= -1e-9
            else None
        )
    return result


def weighted_value(cells, weights, minimum=0.8):
    covered = weighted = 0.0
    for index, weight in weights:
        value = cells.get(index)
        if value is not None:
            covered += weight
            weighted += weight * value
    return (weighted / covered if covered >= minimum else None), min(1.0, covered)


def basin_hours(slices, weights_by_grid, times, basin_ids):
    """Use a single selected slice per hour and variable with honest missing values."""
    cells_by_time = {}
    indexed = {}
    for row in slices:
        hour = datetime.fromisoformat(row["hour"])
        key = (hour, row["variable"])
        if key in indexed:
            raise ValueError(f"Ambiguous selected ERA5 slice: {key}")
        if len(row["indices"]) != len(row["values"]) or len(set(row["indices"])) != len(
            row["indices"]
        ):
            raise ValueError(f"Invalid cell index alignment: {row['slice_id']}")
        indexed[key] = row

    for (hour, variable), row in indexed.items():
        prev = indexed.get((hour - _HOUR, variable))
        previous_values = None
        if prev is not None:
            compatible = (
                row["grid"] == prev["grid"]
                and row["scope"] == prev["scope"]
                and row["indices"] == prev["indices"]
                and (
                    (row["cycle"] == prev["cycle"] and row["revision"] == prev["revision"])
                    or (row["cycle"] != prev["cycle"] and hour.day == 1 and hour.hour == 0)
                )
            )
            if compatible:
                previous_values = prev["values"]
        values = normalize_slice(hour, row["values"], row["unit"], previous_values)
        cells_by_time[(hour, variable)] = (
            row["grid"],
            dict(zip(row["indices"], values, strict=True)),
        )

    series = {basin_id: [] for basin_id in basin_ids}
    for hour in times:
        for basin_id, records in series.items():
            record = {"basin_id": basin_id, "time": hour.isoformat()}
            for variable, name in VARIABLES.items():
                grid, cells = cells_by_time.get((hour, variable), (None, {}))
                weights = weights_by_grid.get((grid, basin_id), [])
                coverage_name = name.split("_")[0] + "_coverage"
                record[name], record[coverage_name] = weighted_value(cells, weights)
            record["coverage"] = min(record["rain_coverage"], record["runoff_coverage"])
            records.append(record)
    return series
