"""Airflow DAG entrypoint for the Silver River Crossings pipeline."""

from flashflood_data.pipelines.silver_crossings.airflow import silver_river_crossings

__all__ = ["silver_river_crossings"]
