"""Run the real Airflow DAG parser when Airflow is installed (container runtime)."""

from pathlib import Path

import pytest


def test_river_manual_dag_serializes_independent_enrichment_after_core():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.serialization.serialized_objects import DagSerialization

    root = Path(__file__).parents[3]
    bag = DagBag(dag_folder=str(root / "airflow/dags/silver_river_network.py"))
    assert not bag.import_errors
    dag = bag.get_dag("silver_river_network")
    assert dag is not None
    assert dag.schedule is None
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation
    assert set(dag.task_ids) == {
        "plan_river_network",
        "build_river_network",
        "enrich_river_osm",
        "refresh_river_hydraulics",
    }
    assert dag.get_task("build_river_network").upstream_task_ids == {"plan_river_network"}
    for name in ("enrich_river_osm", "refresh_river_hydraulics"):
        writer = dag.get_task(name)
        assert writer.pool == "silver_writer"
        assert writer.upstream_task_ids == {"plan_river_network", "build_river_network"}
    DagSerialization.to_dict(dag)
