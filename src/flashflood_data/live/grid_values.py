"""Canonical hourly amounts and area-weighted basin values for the fast path."""

from datetime import timedelta
from math import isfinite

_HOUR = timedelta(hours=1)


def _amount(value):
    return value if value is not None and isfinite(value) and value >= 0 else None


def _difference(value, previous):
    if _amount(value) is None or _amount(previous) is None or value - previous < -0.000001:
        return None
    return max(0, value - previous)


def hourly_cells(slices):
    """Apply the Silver unit and same-cycle GFS predecessor rules to one object."""
    previous = {}
    result = []
    for row in sorted(slices, key=lambda item: item["valid_time"]):
        end = row["valid_time"]
        start = row["window_start"]
        indices = row["cell_indices"]
        values = row["values"]
        if not indices or len(indices) != len(values) or len(set(indices)) != len(indices):
            raise ValueError("invalid weather cell arrays")
        semantics = (row["source_id"], row["source_product"], row["variable"],
                     row["unit"], row["value_kind"])
        if semantics == ("gfs_surface", "noaa_gfs_surface_flux", "surface_runoff",
                         "kg/m2", "forecast_accumulation"):
            if row["model_run_time"] is None or end - start < _HOUR:
                raise ValueError("invalid GFS cycle or accumulation window")
            group = (row["model_run_time"], start)
            earlier = previous.get((group, end - _HOUR))
            previous[group, end] = row
            if end - start == _HOUR:
                hourly = [_amount(value) for value in values]
            elif earlier and earlier["cell_indices"] == indices:
                hourly = [_difference(value, prior)
                          for value, prior in zip(values, earlier["values"], strict=True)]
            else:
                hourly = [None] * len(indices)
            result.append({**row, "window_start": end - _HOUR, "window_end": end, "values": hourly})
        elif semantics in {
            ("gsmap", "gauge_now_v8", "precipitation", "mm/h", "rate"),
            ("pdir_now", "pdir_now_hourly", "precipitation", "mm", "interval_sum"),
        } and row["window_end"] == end and end - start == _HOUR:
            result.append({**row, "values": [_amount(value) for value in values]})
        else:
            raise ValueError("unsupported Live grid weather semantics")
    return result


def basin_values(row, weights_by_basin, minimum_coverage):
    values = dict(zip(row["cell_indices"], row["values"], strict=True))
    basins = {}
    for basin, weights in weights_by_basin.items():
        coverage = 0.0
        weighted_sum = 0.0
        for cell, weight in weights.items():
            value = values.get(cell)
            if value is not None:
                coverage += weight
                weighted_sum += value * weight
        basins[basin] = {
            "value_mm": weighted_sum / coverage if coverage and coverage >= minimum_coverage else None,
            "coverage": min(1.0, coverage),
        }
    return basins
