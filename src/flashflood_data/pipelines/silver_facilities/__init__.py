"""Silver facilities domain; Spark dependencies are loaded lazily by runtime modules."""

from importlib import import_module
from typing import Any

_PUBLIC = {
    "FacilitiesConfig": ("config", "FacilitiesConfig"),
    "FacilityBasinRow": ("models", "FacilityBasinRow"),
    "FacilityRow": ("models", "FacilityRow"),
    "load_facilities_config": ("config", "load_facilities_config"),
}

__all__ = tuple(sorted(_PUBLIC))


def __getattr__(name: str) -> Any:
    target = _PUBLIC.get(name)
    if target is None:
        raise AttributeError(name)
    module_name, attribute = target
    value = getattr(import_module(f"{__name__}.{module_name}"), attribute)
    globals()[name] = value
    return value
