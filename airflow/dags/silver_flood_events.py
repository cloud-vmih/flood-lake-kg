"""DAG entrypoint for observed flood event consolidation and L12 basin links."""

from flashflood_data.pipelines.flood_events.airflow import silver_flood_events

__all__ = ["silver_flood_events"]
