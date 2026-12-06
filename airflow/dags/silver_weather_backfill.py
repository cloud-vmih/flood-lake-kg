"""Airflow DAG entrypoint for bounded Silver weather backfill."""

from flashflood_data.pipelines.silver_weather.backfill_airflow import silver_weather_backfill

__all__ = ["silver_weather_backfill"]
