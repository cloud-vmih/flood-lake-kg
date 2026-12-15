"""Airflow DAG entrypoint for publishing immutable replay timelines."""

from flashflood_data.pipelines.gold_flood_replay.airflow import gold_flood_replay  # noqa: F401
