from pathlib import Path

import pytest


def test_routing_entrypoints_pass_airflow_discovery_filter():
    pytest.importorskip("airflow.sdk")
    from airflow.utils.file import might_contain_dag

    folder = Path(__file__).parents[3] / "airflow/dags"
    for name in (
        "silver_road_routing_profile",
        "silver_road_access_points",
        "road_status_ingest",
        "gold_road_accessibility",
    ):
        assert might_contain_dag(str(folder / f"{name}.py"), safe_mode=True), name


def test_routing_profiles_use_restartable_terrain_travel_and_publish_tasks():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag

    root = Path(__file__).parents[3]
    path = root / "airflow/dags/silver_road_routing_profile.py"
    bag = DagBag(dag_folder=str(path))
    assert not bag.import_errors
    dag = bag.dags["silver_road_routing_profile"]
    assert dag.is_paused_upon_creation
    assert dag.max_active_runs == 1
    dependencies = {
        "plan_routing_profile": set(),
        "build_edge_terrain": {"plan_routing_profile"},
        "build_travel_profile": {"plan_routing_profile", "build_edge_terrain"},
        "publish_routing_profile": {
            "plan_routing_profile",
            "build_edge_terrain",
            "build_travel_profile",
        },
    }
    assert {task.task_id: task.upstream_task_ids for task in dag.tasks} == dependencies
