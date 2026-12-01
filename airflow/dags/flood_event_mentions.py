"""DAG entrypoint for versioned flood evidence extraction."""

from flashflood_data.pipelines.flood_events.airflow import flood_event_mentions

__all__ = ["flood_event_mentions"]
