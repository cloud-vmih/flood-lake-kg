"""Airflow DAG entrypoint for operational road-status ingestion."""

from flashflood_data.pipelines.road_status_ingest.airflow import road_status_ingest

__all__ = ["road_status_ingest"]
