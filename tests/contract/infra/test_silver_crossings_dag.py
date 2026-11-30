"""Prove that context binding happens before the publish callable can execute."""

from pathlib import Path
from unittest.mock import Mock, patch

import pytest


def test_crossing_dag_binds_reserved_run_id_through_context():
    pytest.importorskip("airflow.sdk")
    from airflow.dag_processing.dagbag import DagBag
    from airflow.serialization.serialized_objects import DagSerialization

    path = Path(__file__).parents[3] / "airflow/dags/silver_river_crossings.py"
    bag = DagBag(dag_folder=str(path))
    assert not bag.import_errors
    dag = bag.dags["silver_river_crossings"]
    names = (
        "plan_river_crossings",
        "detect_crossing_candidates",
        "validate_crossings",
        "publish_crossings",
    )
    assert set(dag.task_ids) == set(names)
    assert dag.schedule is None and dag.max_active_runs == 1
    assert dag.is_paused_upon_creation
    for name, upstream in zip(names[1:], (names[:1], names[:2], (names[0], names[2])), strict=True):
        task = dag.get_task(name)
        assert task.upstream_task_ids == set(upstream)
        assert task.pool == "silver_writer"
        assert task.retries == 1
        assert task.determine_kwargs({"run_id": "manual__crossing_contract_test"}) == {}

    task = dag.get_task("publish_crossings")
    runtime = Mock()
    context = {"run_id": "manual__crossing_contract_test"}
    with patch.dict(
        task.python_callable.__globals__,
        {
            "build_crossings_runtime": lambda: runtime,
            "get_current_context": lambda: context,
            "CrossingsBuildPlan": Mock(from_document=lambda value: value),
        },
    ):
        task.python_callable("plan", "validation")
    runtime.execute.assert_called_once_with(
        "plan", "publish", ("validation",), orchestrator_run_id=context["run_id"]
    )
    DagSerialization.to_dict(dag)
