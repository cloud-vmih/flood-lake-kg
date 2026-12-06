"""Airflow DAG entrypoint for retrospective basin flood assessment."""

from flashflood_data.pipelines.gold_basin_flood_assessment.airflow import (
    gold_basin_flood_assessment,
)

__all__ = ["gold_basin_flood_assessment"]
