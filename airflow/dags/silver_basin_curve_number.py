"""Airflow DAG entrypoint for basin Curve Number."""

from flashflood_data.pipelines.silver_curve_number.airflow import silver_basin_curve_number

__all__ = ["silver_basin_curve_number"]
