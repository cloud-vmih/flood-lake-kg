"""Airflow DAG entrypoint for the Silver River Network pipeline."""
from flashflood_data.pipelines.silver_river.airflow import silver_river_network

__all__ = ['silver_river_network']
