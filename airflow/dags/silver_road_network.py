"""Airflow DAG entrypoint for the Silver Road Network pipeline."""

from flashflood_data.pipelines.silver_road.airflow import silver_road_network

__all__ = ["silver_road_network"]
