"""Airflow DAG entrypoint for the canonical settlement catalog."""

from flashflood_data.pipelines.silver_settlements.airflow import silver_settlements

__all__ = ["silver_settlements"]
