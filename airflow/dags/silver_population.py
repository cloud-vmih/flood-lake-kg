"""Airflow DAG entrypoint for WorldPop Silver cells."""

from flashflood_data.pipelines.silver_population.airflow import silver_population

__all__ = ["silver_population"]
