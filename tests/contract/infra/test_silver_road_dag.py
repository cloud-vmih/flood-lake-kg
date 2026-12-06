"""Check task wiring with the Airflow runtime parser."""

from pathlib import Path

import pytest


def test_road_dag_parses_independent_stages():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.serialization.serialized_objects import DagSerialization

    root = Path(__file__).parents[3]
    bag = DagBag(dag_folder=str(root / "airflow/dags/silver_road_network.py"))
    assert not bag.import_errors
    dag = bag.dags["silver_road_network"]
    assert dag.schedule is None
    assert dag.max_active_runs == 1
    assert dag.is_paused_upon_creation
    upstream = {
        "plan_road_network": set(),
        "normalize_road_ways": {"plan_road_network"},
        "build_road_graph": {"plan_road_network", "normalize_road_ways"},
        "publish_road_network": {"plan_road_network", "normalize_road_ways", "build_road_graph"},
    }
    assert set(dag.task_ids) == set(upstream)
    for name, dependencies in upstream.items():
        current = dag.get_task(name)
        assert current.upstream_task_ids == dependencies
        if dependencies:
            assert current.pool == "silver_writer"
    publisher = dag.get_task("publish_road_network")
    assert publisher.determine_kwargs({"run_id": "manual__road_contract_test"}) == {}
    DagSerialization.to_dict(dag)
