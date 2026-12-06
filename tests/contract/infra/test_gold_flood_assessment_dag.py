"""Check Gold assessment task and discovery contracts in Airflow."""

from pathlib import Path

import pytest


def test_gold_assessment_is_discovered_as_manual_dag():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.utils.file import might_contain_dag

    entrypoint = Path(__file__).parents[3] / "airflow/dags/gold_basin_flood_assessment.py"
    assert might_contain_dag(str(entrypoint), safe_mode=True)
    bag = DagBag(dag_folder=entrypoint, safe_mode=True)
    assert not bag.import_errors
    dag = bag.dags["gold_basin_flood_assessment"]
    assert dag.is_paused_upon_creation
    assert dag.max_active_runs == 1
    assert dag.schedule is None
    assert {task.task_id: task.upstream_task_ids for task in dag.tasks} == {
        "plan_assessment": set(),
        "stage_weather_windows": {"plan_assessment"},
        "compute_assessment": {"plan_assessment", "stage_weather_windows"},
        "publish_assessment": {"plan_assessment", "stage_weather_windows", "compute_assessment"},
    }
    assert dag.get_task("publish_assessment").pool == "gold_writer"
