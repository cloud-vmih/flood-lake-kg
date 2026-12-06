"""Airflow DAG entrypoint for Gold road-disruption and accessibility scenarios."""

from flashflood_data.pipelines.gold_road_accessibility.airflow import gold_road_accessibility

__all__ = ["gold_road_accessibility"]
