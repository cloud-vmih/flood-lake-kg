"""DAG wrappers and process boundary, runnable without an Airflow installation."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]


def test_flood_wrappers_only_export_domain_dags():
    for pipeline in ("flood_event_mentions", "silver_flood_events"):
        tree = ast.parse((ROOT / "airflow/dags" / f"{pipeline}.py").read_text())
        imports = [node for node in tree.body if isinstance(node, ast.ImportFrom)]
        assert len(imports) == 1
        assert imports[0].module == "flashflood_data.pipelines.flood_events.airflow"
        assert imports[0].names[0].name == pipeline


def test_orchestration_is_manual_serial_and_submits_spark():
    text = (ROOT / "src/flashflood_data/pipelines/flood_events/airflow.py").read_text()
    tree = ast.parse(text)
    dag_call = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "dag"
    )
    values = {
        kw.arg: ast.literal_eval(kw.value)
        for kw in dag_call.keywords
        if kw.arg in {"schedule", "max_active_runs", "catchup"}
    }
    assert values == {"schedule": None, "max_active_runs": 1, "catchup": False}
    assert 'pool="silver_writer"' in text or "pool='silver_writer'" in text
    assert ".execute(plan," in text
