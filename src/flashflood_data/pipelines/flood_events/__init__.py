"""Flood domain package; legacy geospatial dependencies are loaded only on demand."""

__all__ = ["read_historical_events", "resolve_event_administration"]


def __getattr__(name):
    if name in __all__:
        from flashflood_data.pipelines.flood_events import legacy_input

        return getattr(legacy_input, name)
    raise AttributeError(name)
