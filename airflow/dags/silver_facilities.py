"""Airflow DAG entrypoint for the Silver facilities pipeline."""

from flashflood_data.pipelines.silver_facilities.airflow import silver_facilities

__all__ = ["silver_facilities"]
