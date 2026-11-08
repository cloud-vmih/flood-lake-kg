"""Lazy kernel exports: Spark publication must not import Python raster workers."""

from importlib import import_module
from typing import Any

_PUBLIC = {
    "aggregate_population_by_basin": "population",
    "depth_weighted_soil": "soil",
    "derive_hydrology_features": "hydrology",
    "derive_landcover_fractions": "landcover",
    "derive_terrain_features": "terrain",
}
__all__ = list(_PUBLIC)


def __getattr__(name: str) -> Any:
    module = _PUBLIC.get(name)
    if module is None:
        raise AttributeError(name)
    value = getattr(import_module(f"{__name__}.{module}"), name)
    globals()[name] = value
    return value
