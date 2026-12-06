"""Airflow DAG entrypoint for the road access-point pipeline."""

from flashflood_data.pipelines.silver_road_access_points.airflow import silver_road_access_points

__all__ = ["silver_road_access_points"]
