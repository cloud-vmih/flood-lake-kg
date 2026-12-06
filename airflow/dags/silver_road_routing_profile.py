"""Airflow DAG entrypoint for Silver road routing profiles."""

from flashflood_data.pipelines.silver_road_routing_profile.airflow import (
    silver_road_routing_profile,
)

__all__ = ["silver_road_routing_profile"]
