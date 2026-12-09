"""Airflow entrypoint for the CHRS PDIR-Now hourly backup source."""

from flashflood_data.pipelines.weather_ingest.airflow import build_project_weather_dag

pdir_now_ingest = build_project_weather_dag("pdir_now_ingest", "pdir_now.yaml")
