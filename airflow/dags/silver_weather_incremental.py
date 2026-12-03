"""Airflow DAG entrypoint for incremental Silver weather aggregation."""

from flashflood_data.pipelines.silver_weather.incremental_airflow import silver_weather_incremental

__all__ = ["silver_weather_incremental"]
