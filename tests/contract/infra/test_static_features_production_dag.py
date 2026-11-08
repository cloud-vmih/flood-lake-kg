"""Production static DAG uses shared publication through the domain runtime."""

import ast
from pathlib import Path

ROOT = Path(__file__).parents[3]


def test_production_dag_is_manual_with_a_serialized_writer():
    source = (ROOT / "src/flashflood_data/pipelines/silver_static_features/airflow.py").read_text()
    ast.parse(source)
    assert 'dag_id="silver_basin_static_features"' in source
    assert 'pool="silver_writer"' in source
    assert "execute_static_build(plan_static_build())" in source
    assert "schedule=None" in source
    entry = (ROOT / "airflow/dags/silver_basin_static_features.py").read_text()
    ast.parse(entry)
    assert "silver_basin_static_features" in entry
