"""Airflow DAG entrypoint for Gold Impact and release publication."""

from flashflood_data.pipelines.gold_impact.airflow import gold_impact_and_publish

__all__ = ["gold_impact_and_publish"]
