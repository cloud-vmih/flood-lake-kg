"""Ingest NOAA GFS surface runoff through the shared weather DAG."""

from flashflood_data.pipelines.weather_ingest.airflow import build_project_weather_dag

gfs_surface_ingest = build_project_weather_dag("gfs_surface_ingest", "gfs_surface.yaml")
