"""Airflow DAG entrypoint for production basin static features."""

from flashflood_data.pipelines.silver_static_features.airflow import silver_basin_static_features

__all__ = ["silver_basin_static_features"]
